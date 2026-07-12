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
# Run the CRI validation suite (hack/cri-conformance.sh) inside a privileged
# pod on a Kubernetes cluster, for hosts that have kubectl but no local root.
#
# The script is idempotent and self-contained:
#   1. (re)creates a privileged pod pinned to a node matching the auraed
#      binary's architecture
#   2. streams the auraed binary, hack/cri-conformance.sh, PKI material, and
#      version-matched cri-tools (critest + crictl) into the pod
#   3. runs hack/cri-conformance.sh inside the pod
#   4. streams the critest JUnit report and run log back to REPORT_DIR
#   5. deletes the pod (unless KEEP_POD=true)
#
# Requirements:
#   - kubectl with pod create/exec/delete rights in NAMESPACE
#   - NAMESPACE must allow privileged pods (PodSecurity "privileged")
#   - an auraed binary built for the target node's architecture
#     (pass AURAED_BIN, or `make auraed-build` first)
#   - PKI material in <repo>/pki (`make pki`): auraed refuses to start
#     without its mTLS certificates even when only the CRI socket is used
#
# Environment overrides:
#   POD_NAME           pod name                        (default: aurae-cri-conformance)
#   NAMESPACE          namespace for the pod           (default: agent-sandbox-system)
#   NODE_NAME          node to pin the pod to          (default: bb-k8s-rk1b-01)
#   POD_IMAGE          image for the test container    (default: ubuntu:24.04)
#   AURAED_BIN         path to the auraed binary       (default: target/<node arch>-unknown-linux-musl/debug/auraed)
#   CRI_TOOLS_VERSION  cri-tools release to use        (default: v1.36.0; keep in lockstep with cri_version in the Makefile)
#   REPORT_DIR         host directory for the results  (default: target/critest)
#   GINKGO_FOCUS       regex to focus critest specs    (default: run everything)
#   KEEP_POD           "true" to leave the pod running (default: false)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
POD_NAME="${POD_NAME:-aurae-cri-conformance}"
NAMESPACE="${NAMESPACE:-agent-sandbox-system}"
NODE_NAME="${NODE_NAME:-bb-k8s-rk1b-01}"
POD_IMAGE="${POD_IMAGE:-ubuntu:24.04}"
CRI_TOOLS_VERSION="${CRI_TOOLS_VERSION:-v1.36.0}"
REPORT_DIR="${REPORT_DIR:-${REPO_ROOT}/target/critest}"
GINKGO_FOCUS="${GINKGO_FOCUS:-}"
KEEP_POD="${KEEP_POD:-false}"

kexec() { kubectl -n "${NAMESPACE}" exec "${POD_NAME}" -- "$@"; }
kexec_in() { kubectl -n "${NAMESPACE}" exec -i "${POD_NAME}" -- "$@"; }

if ! command -v kubectl >/dev/null 2>&1; then
    echo "error: kubectl not found on PATH" >&2
    exit 1
fi

# The node's architecture decides both the auraed target triple and the
# cri-tools tarball flavor (aarch64 -> arm64, x86_64 -> amd64).
NODE_ARCH="$(kubectl get node "${NODE_NAME}" -o jsonpath='{.status.nodeInfo.architecture}')"
case "${NODE_ARCH}" in
    arm64) RUST_ARCH="aarch64" ;;
    amd64) RUST_ARCH="x86_64" ;;
    *)
        echo "error: unsupported node architecture '${NODE_ARCH}' on ${NODE_NAME}" >&2
        exit 1
        ;;
esac
AURAED_BIN="${AURAED_BIN:-${REPO_ROOT}/target/${RUST_ARCH}-unknown-linux-musl/debug/auraed}"

if [ ! -x "${AURAED_BIN}" ]; then
    echo "error: auraed binary not found at ${AURAED_BIN} (run 'make auraed-build' for ${RUST_ARCH}, or set AURAED_BIN)" >&2
    exit 1
fi

for pki_file in ca.crt _signed.server.crt server.key; do
    if [ ! -f "${REPO_ROOT}/pki/${pki_file}" ]; then
        echo "error: pki/${pki_file} not found (run 'make pki')" >&2
        exit 1
    fi
done

# Fetch (and cache) the cri-tools release tarballs on the host; the pod image
# has no curl and streaming over `kubectl exec` avoids relying on pod egress.
CRI_TOOLS_CACHE="${REPO_ROOT}/target/cri-tools/${CRI_TOOLS_VERSION}-${NODE_ARCH}"
mkdir -p "${CRI_TOOLS_CACHE}"
for tool in critest crictl; do
    tarball="${CRI_TOOLS_CACHE}/${tool}.tar.gz"
    if [ ! -s "${tarball}" ]; then
        echo "Downloading ${tool} ${CRI_TOOLS_VERSION} (${NODE_ARCH})"
        curl -sSfL -o "${tarball}" \
            "https://github.com/kubernetes-sigs/cri-tools/releases/download/${CRI_TOOLS_VERSION}/${tool}-${CRI_TOOLS_VERSION}-linux-${NODE_ARCH}.tar.gz"
    fi
done

cleanup() {
    if [ "${KEEP_POD}" = "true" ]; then
        echo "KEEP_POD=true — leaving pod ${NAMESPACE}/${POD_NAME} running"
        return
    fi
    echo "Deleting pod ${NAMESPACE}/${POD_NAME}"
    kubectl -n "${NAMESPACE}" delete pod "${POD_NAME}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Idempotency: remove any leftover pod from a previous (possibly aborted) run.
kubectl -n "${NAMESPACE}" delete pod "${POD_NAME}" --ignore-not-found --wait=true

echo "Creating privileged pod ${NAMESPACE}/${POD_NAME} on ${NODE_NAME}"
kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${POD_NAME}
  namespace: ${NAMESPACE}
  labels:
    app.kubernetes.io/name: aurae-cri-conformance
spec:
  nodeName: ${NODE_NAME}
  restartPolicy: Never
  containers:
    - name: run
      image: ${POD_IMAGE}
      command: ["sleep", "infinity"]
      securityContext:
        privileged: true
      resources:
        requests: { cpu: "1", memory: 4Gi }
        limits: { memory: 8Gi }
EOF
kubectl -n "${NAMESPACE}" wait --for=condition=Ready "pod/${POD_NAME}" --timeout=180s

echo "Copying test artifacts into the pod"
kexec mkdir -p /etc/aurae/pki /usr/local/bin
# The repo may live on a namespace-scoped RWO volume that the pod cannot
# mount, so everything is streamed over `kubectl exec` stdin instead.
gzip -c "${AURAED_BIN}" | kexec_in sh -c 'gunzip > /usr/local/bin/auraed && chmod +x /usr/local/bin/auraed'
kexec_in sh -c 'cat > /root/cri-conformance.sh && chmod +x /root/cri-conformance.sh' \
    < "${REPO_ROOT}/hack/cri-conformance.sh"
# --no-same-owner: the sandbox init container reads the PKI as root
# without the host uids that own these files in the repo checkout.
tar -cz -C "${REPO_ROOT}/pki" ca.crt _signed.server.crt server.key \
    | kexec_in tar -xz --no-same-owner -C /etc/aurae/pki
for tool in critest crictl; do
    kexec_in tar -xz -C /usr/local/bin < "${CRI_TOOLS_CACHE}/${tool}.tar.gz"
done

echo "Running CRI conformance inside the pod"
mkdir -p "${REPORT_DIR}"
RUN_LOG="${REPORT_DIR}/critest-cluster-run.log"
CONFORMANCE_RC=0
kexec env \
    AURAED_BIN=/usr/local/bin/auraed \
    REPORT_DIR=/root/critest \
    GINKGO_FOCUS="${GINKGO_FOCUS}" \
    bash /root/cri-conformance.sh 2>&1 | tee "${RUN_LOG}" || CONFORMANCE_RC=$?

echo "Copying critest results back to ${REPORT_DIR}"
if kexec test -d /root/critest; then
    kexec tar -cz -C /root/critest . | tar -xz -C "${REPORT_DIR}"
else
    echo "warning: no report directory produced inside the pod" >&2
fi

if [ "${CONFORMANCE_RC}" -ne 0 ]; then
    echo "error: cri-conformance.sh failed inside the pod (exit ${CONFORMANCE_RC}); see ${RUN_LOG}" >&2
    exit "${CONFORMANCE_RC}"
fi

echo "CRI conformance run complete; report and log in ${REPORT_DIR}"
