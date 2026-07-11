#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export LIBCLANG_PATH="${LIBCLANG_PATH:-$HOME/.local/libclang/usr/lib/llvm-19/lib}"
export PATH="${HOME}/.local/bin:${HOME}/.npm-global/bin:${PATH}"
export TARGET=aarch64-unknown-linux-musl
export AURAED_BIN="${REPO_ROOT}/target/${TARGET}/debug/auraed"
export REPORT_DIR="${REPO_ROOT}/target/critest"

mkdir -p "${REPORT_DIR}"

echo "=== Building auraed ==="
cd "${REPO_ROOT}"
cargo build --target "${TARGET}" -p auraed

echo ""
echo "=== Running CRI conformance ==="
bash "${REPO_ROOT}/hack/cri-conformance-cluster.sh"

echo ""
echo "=== Results ==="
JUNIT="${REPORT_DIR}/junit_01.xml"
if [[ -f "${JUNIT}" ]]; then
    python3 -c "
import xml.etree.ElementTree as ET
tree = ET.parse('${JUNIT}')
p=f=s=0
for ts in tree.findall('.//testsuite'):
    p += int(ts.get('tests',0)) - int(ts.get('failures',0)) - int(ts.get('errors',0)) - int(ts.get('skipped',0))
    f += int(ts.get('failures',0))
    s += int(ts.get('skipped',0))
print(f'Passed:  {p}')
print(f'Failed:  {f}')
print(f'Skipped: {s}')
"
else
    echo "No JUnit report found"
fi
