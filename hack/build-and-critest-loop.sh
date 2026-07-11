#!/usr/bin/env bash
# ---------------------------------------------------------------------------- #
# build-and-critest-loop.sh                                                    #
#                                                                              #
# Builds auraed (with correct LIBCLANG_PATH) then runs CRI conformance in a     #
# privileged cluster pod, repeating N times. Each iteration produces its own   #
# JUnit report + log under target/critest/run-<N>/.                            #
#                                                                              #
# Usage:                                                                       #
#   ./hack/build-and-critest-loop.sh [COUNT]                                   #
#   COUNT=10 ./hack/build-and-critest-loop.sh                                  #
#                                                                              #
# Environment:                                                                 #
#   COUNT              number of conformance runs (default: 10)                #
#   LIBCLANG_PATH      auto-set if not exported (llvm-19 bundled in home)      #
#   KEEP_POD           "true" to keep the last pod alive (default: false)      #
#   GINKGO_FOCUS       passed through to critest (default: run all)           #
#   SKIP_BUILD         "true" to skip the cargo build step                     #
# ---------------------------------------------------------------------------- #
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COUNT="${COUNT:-10}"
export LIBCLANG_PATH="${LIBCLANG_PATH:-$HOME/.local/libclang/usr/lib/llvm-19/lib}"
export TARGET=aarch64-unknown-linux-musl
export AURAED_BIN="${REPO_ROOT}/target/${TARGET}/debug/auraed"

mkdir -p "${REPO_ROOT}/target/critest"

# ── Colours ──────────────────────────────────────────────────────────────── #
R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; C='\033[0;36m'; N='\033[0m'
info()  { printf "${C}[INFO]${N}  %s\n" "$*"; }
pass()  { printf "${G}[PASS]${N}  %s\n" "$*"; }
warn()  { printf "${Y}[WARN]${N}  %s\n" "$*"; }
fail()  { printf "${R}[FAIL]${N}  %s\n" "$*"; }

# ── Build ───────────────────────────────────────────────────────────────── #
if [[ "${SKIP_BUILD:-false}" == "true" ]]; then
    warn "SKIP_BUILD=true — skipping cargo build"
else
    info "Building auraed (target=${TARGET}, LIBCLANG_PATH=${LIBCLANG_PATH})"
    cd "${REPO_ROOT}"
    cargo build --target "${TARGET}" -p auraed 2>&1 | tail -3
    pass "Build complete: $(stat -c '%s bytes' "${AURAED_BIN}")"
fi

# ── Conformance loop ───────────────────────────────────────────────────── #
SUMMARY_FILE="${REPO_ROOT}/target/critest/loop-summary.txt"
: > "${SUMMARY_FILE}"
printf "%-6s %-10s %-10s %-10s %-10s  %s\n" \
    "Run" "Passed" "Failed" "Skipped" "Time(s)" "Report" > "${SUMMARY_FILE}"

for (( i=1; i<=COUNT; i++ )); do
    RUN_DIR="${REPO_ROOT}/target/critest/run-${i}"
    mkdir -p "${RUN_DIR}"
    REPORT_DIR="${RUN_DIR}"

    # Last run may keep the pod alive for debugging
    if (( i == COUNT )); then
        export KEEP_POD="${KEEP_POD:-false}"
    else
        export KEEP_POD="false"
    fi

    START=$(date +%s)
    info "────────── Run ${i}/${COUNT} ──────────"

    if bash "${REPO_ROOT}/hack/cri-conformance-cluster.sh" 2>&1 \
            | tee "${RUN_DIR}/raw.log" >/dev/null; then
        rc=0
    else
        rc=$?
    fi
    END=$(date +%s)
    ELAPSED=$(( END - START ))

    # Parse the JUnit report
    JUNIT="${RUN_DIR}/junit_01.xml"
    if [[ -f "${JUNIT}" ]]; then
        read -r PASS FAIL SKIP < <(python3 -c "
import xml.etree.ElementTree as ET, sys
tree = ET.parse('${JUNIT}')
p=f=s=0
for ts in tree.findall('.//testsuite'):
    p += int(ts.get('tests',0)) - int(ts.get('failures',0)) - int(ts.get('errors',0)) - int(ts.get('skipped',0))
    f += int(ts.get('failures',0))
    s += int(ts.get('skipped',0))
print(p, f, s)
")
        pass "Run ${i}: ${PASS} passed / ${FAIL} failed / ${SKIP} skipped (${ELAPSED}s)"
    else
        PASS="?" ; FAIL="?" ; SKIP="?"
        warn "Run ${i}: no JUnit report found (${ELAPSED}s, rc=${rc})"
    fi

    printf "%-6d %-10s %-10s %-10s %-10s  %s\n" \
        "${i}" "${PASS}" "${FAIL}" "${SKIP}" "${ELAPSED}" "${JUNIT}" \
        >> "${SUMMARY_FILE}"
done

echo
info "════════════════════════════════════════════════════════"
cat "${SUMMARY_FILE}"
info "════════════════════════════════════════════════════════"
pass "Summary: ${SUMMARY_FILE}"
