#!/usr/bin/env bash
# ---------------------------------------------------------------------------- #
#                |   █████╗ ██╗   ██╗██████╗  █████╗ ███████╗ |                #
#                |  ██╔══██╗██║   ██║██╔══██╗██╔══██╗██╔════╝ |                #
#                |  ███████║██║   ██║██████╔╝███████║█████╗   |                #
#                |  ██╔══██║██║   ██║██╔══██╗██╔══██║██╔══╝   |                #
#                |  ██║  ██║╚██████╔╝██║  ██║██║  ██║███████╗ |                #
#                |  ╚═╝  ╚═╝ ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝╚══════╝ |                #
#                +--------------------------------------------+                #
#                                                                              #
#                         Distributed Systems Runtime                          #
# ---------------------------------------------------------------------------- #
# Copyright 2022 - 2024, the aurae contributors                                #
# SPDX-License-Identifier: Apache-2.0                                          #
# ---------------------------------------------------------------------------- #
#
# Run the official CRI validation suite (critest from
# kubernetes-sigs/cri-tools) against auraed.
#
# Starts auraed with the dedicated (TLS-free) CRI unix socket, smoke-tests
# it with crictl, runs critest, and writes a JUnit report.
#
# Requirements:
#   - root (auraed manages cgroups and OCI containers)
#   - an auraed binary (pass AURAED_BIN, or `make auraed-build` first)
#   - crictl + critest on PATH, version-matched to the vendored CRI proto
#     (see cri_version in the Makefile):
#       VERSION="v1.36.0"
#       ARCH="$(uname -m | sed 's/aarch64/arm64/;s/x86_64/amd64/')"
#       curl -sSL "https://github.com/kubernetes-sigs/cri-tools/releases/download/${VERSION}/critest-${VERSION}-linux-${ARCH}.tar.gz" | tar -C /usr/local/bin -xz
#       curl -sSL "https://github.com/kubernetes-sigs/cri-tools/releases/download/${VERSION}/crictl-${VERSION}-linux-${ARCH}.tar.gz"  | tar -C /usr/local/bin -xz
#
# Environment overrides:
#   AURAED_BIN    path to the auraed binary        (default: target/<arch>-unknown-linux-musl/debug/auraed)
#   CRI_SOCKET    unix socket path for CRI         (default: /var/run/aurae/cri.sock)
#   REPORT_DIR    critest report output directory  (default: target/critest)
#   GINKGO_FOCUS  regex to focus critest specs     (default: run everything)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ARCH="$(uname -m)"
AURAED_BIN="${AURAED_BIN:-${REPO_ROOT}/target/${ARCH}-unknown-linux-musl/debug/auraed}"
CRI_SOCKET="${CRI_SOCKET:-/var/run/aurae/cri.sock}"
CRI_ENDPOINT="unix://${CRI_SOCKET}"
REPORT_DIR="${REPORT_DIR:-${REPO_ROOT}/target/critest}"
GINKGO_FOCUS="${GINKGO_FOCUS:-}"

if [ "$(id -u)" -ne 0 ]; then
    echo "error: must run as root (auraed manages cgroups and OCI containers)" >&2
    exit 1
fi

for tool in crictl critest; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
        echo "error: ${tool} not found on PATH; see the install snippet in this script's header" >&2
        exit 1
    fi
done

if [ ! -x "${AURAED_BIN}" ]; then
    echo "error: auraed binary not found at ${AURAED_BIN} (run 'make auraed-build' or set AURAED_BIN)" >&2
    exit 1
fi

AURAED_PID=""
cleanup() {
    if [ -n "${AURAED_PID}" ] && kill -0 "${AURAED_PID}" 2>/dev/null; then
        echo "Stopping auraed (pid ${AURAED_PID})"
        kill "${AURAED_PID}" 2>/dev/null || true
        # Give auraed a moment to unwind its cgroups/mounts, then force-kill
        # so a hung daemon can never wedge the run (and, under kubectl exec,
        # never keep the exec stream open past this point).
        for _ in $(seq 1 25); do
            kill -0 "${AURAED_PID}" 2>/dev/null || break
            sleep 0.2
        done
        kill -9 "${AURAED_PID}" 2>/dev/null || true
        wait "${AURAED_PID}" 2>/dev/null || true
    fi
}
trap cleanup EXIT

echo "Starting auraed with CRI socket ${CRI_SOCKET}"
# Redirect auraed's stdout/stderr to a log file and detach it from the
# script's inherited FDs. Otherwise auraed (a long-lived daemon) keeps the
# parent's stdout/stderr open — and when this script is invoked via
# `kubectl exec` (no TTY), the exec stream never sees EOF, so the caller
# (hack/cri-conformance-cluster.sh's `| tee`) hangs forever *after* critest
# has already finished. auraed's own logs are still captured in AURAED_LOG.
AURAED_LOG="${REPORT_DIR:-.}/auraed.log"
mkdir -p "$(dirname "${AURAED_LOG}")"
"${AURAED_BIN}" --cri-socket "${CRI_SOCKET}" >"${AURAED_LOG}" 2>&1 </dev/null &
AURAED_PID=$!

# Wait for the CRI socket to accept connections
for _ in $(seq 1 50); do
    if crictl --runtime-endpoint "${CRI_ENDPOINT}" --timeout 2s version >/dev/null 2>&1; then
        break
    fi
    if ! kill -0 "${AURAED_PID}" 2>/dev/null; then
        echo "error: auraed exited before the CRI socket came up" >&2
        exit 1
    fi
    sleep 0.2
done

echo "--- crictl smoke test ---"
crictl --runtime-endpoint "${CRI_ENDPOINT}" version
crictl --runtime-endpoint "${CRI_ENDPOINT}" info || true

echo "--- critest ---"
mkdir -p "${REPORT_DIR}"
# --report-dir alone stopped producing reports after the cri-tools ginkgo v2
# migration; the JUnit file must be requested explicitly via the ginkgo flag.
CRITEST_ARGS=(
    --runtime-endpoint "${CRI_ENDPOINT}"
    --image-endpoint "${CRI_ENDPOINT}"
    --report-dir "${REPORT_DIR}"
    --ginkgo.junit-report "${REPORT_DIR}/junit_01.xml"
)
if [ -n "${GINKGO_FOCUS}" ]; then
    CRITEST_ARGS+=(--ginkgo.focus "${GINKGO_FOCUS}")
fi

# critest is expected to report failures while the CRI implementation is
# incomplete; the report in ${REPORT_DIR} is the tracked artifact.
critest "${CRITEST_ARGS[@]}" || true

echo "critest report written to ${REPORT_DIR}"
