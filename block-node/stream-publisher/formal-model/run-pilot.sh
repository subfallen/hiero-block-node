#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Clean-checkout runner for the publishBlockStream Quint model pilot (#4156).
# Uses the pinned Quint version from quint-version.txt (0.33.0), runs typecheck,
# Quint unit tests, clean invariant checks, fresh ITF trace generation, and Java replay.
#
# Usage:
#   ./block-node/stream-publisher/formal-model/run-pilot.sh
#   ./block-node/stream-publisher/formal-model/run-pilot.sh --fuzz
#   ./block-node/stream-publisher/formal-model/run-pilot.sh --skip-gradle

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
MODEL_FILE="${SCRIPT_DIR}/PublishAckRetryModel.qnt"
PINNED_VERSION="$(tr -d '[:space:]' < "${SCRIPT_DIR}/quint-version.txt")"

FUZZ_MODE=false
SKIP_GRADLE=false
for arg in "$@"; do
  case "${arg}" in
    --fuzz) FUZZ_MODE=true ;;
    --skip-gradle) SKIP_GRADLE=true ;;
    *)
      echo "Unknown option: ${arg}" >&2
      echo "Usage: $0 [--fuzz] [--skip-gradle]" >&2
      exit 2
      ;;
  esac
done

resolve_quint() {
  if command -v quint >/dev/null 2>&1; then
    local installed
    installed="$(quint --version 2>/dev/null | tr -d '[:space:]')"
    if [[ "${installed}" == "${PINNED_VERSION}" ]]; then
      echo "quint"
      return 0
    fi
    echo "NOTE: local quint is ${installed}, expected pinned ${PINNED_VERSION}; using npx." >&2
  fi
  echo "npx --yes @informalsystems/quint@${PINNED_VERSION}"
}

QUINT_CMD="$(resolve_quint)"
MODEL_SHA="$(shasum -a 256 "${MODEL_FILE}" | awk '{print substr($1, 1, 12)}')"

echo "=== Publish Block Stream Quint Pilot (#4156) ==="
echo "Quint version:  ${PINNED_VERSION} (command: ${QUINT_CMD})"
echo "Model file:     ${MODEL_FILE}"
echo "Model revision: ${MODEL_SHA}"
echo

echo "--- 1. Typecheck ---"
${QUINT_CMD} typecheck "${MODEL_FILE}"
echo "OK"
echo

echo "--- 2. Deterministic Quint scenario tests ---"
${QUINT_CMD} test --main=tests "${MODEL_FILE}"
${QUINT_CMD} test --main=tests_unsettled_skip "${MODEL_FILE}"
echo

echo "--- 3. Clean-instance invariant checks (0 faults, in-order storage) ---"
${QUINT_CMD} run --main=est_clean_1pub --invariant=AllContractInvariants --max-samples=2000 --max-steps=40 --seed=0x4156c001 "${MODEL_FILE}"
${QUINT_CMD} run --main=est_clean_2pub --invariant=AllContractInvariants --max-samples=3000 --max-steps=45 --seed=0x4156c002 "${MODEL_FILE}"
echo

TMP_TRACE_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_TRACE_DIR}"' EXIT

if [[ "${FUZZ_MODE}" == "true" ]]; then
  SEED_BASE="$(printf '0x%x' "$(date +%s)")"
  SEED_1="${SEED_BASE}1"
  SEED_2="${SEED_BASE}2"
  SEED_3="${SEED_BASE}3"
  echo "--- 4. Generating fresh randomized ITF traces (base seed ${SEED_BASE}) ---"
else
  SEED_1="0x41560001"
  SEED_2="0x41560002"
  SEED_3="0x41560003"
  echo "--- 4. Generating deterministic ITF traces ---"
fi

# Witnesses are negated invariants, so exit code 1 ("Invariant violated") means witness found.
${QUINT_CMD} run --mbt --main=est_clean_1pub --invariant=NotCleanDone --max-samples=2000 --max-steps=40 --seed="${SEED_1}" \
  --out-itf="${TMP_TRACE_DIR}/clean_1pub.itf.json" "${MODEL_FILE}" >/dev/null || true
${QUINT_CMD} run --mbt --main=est_clean_2pub --invariant=NotSkipAndSettled --max-samples=5000 --max-steps=45 --seed="${SEED_2}" \
  --out-itf="${TMP_TRACE_DIR}/clean_2pub_skip_settle.itf.json" "${MODEL_FILE}" >/dev/null || true
${QUINT_CMD} run --mbt --main=est_clean_2pub --invariant=NotSplitSuppliersSettled --max-samples=5000 --max-steps=45 --seed="${SEED_3}" \
  --out-itf="${TMP_TRACE_DIR}/clean_2pub_split_suppliers.itf.json" "${MODEL_FILE}" >/dev/null || true

for f in clean_1pub.itf.json clean_2pub_skip_settle.itf.json clean_2pub_split_suppliers.itf.json; do
  if [[ ! -s "${TMP_TRACE_DIR}/${f}" ]]; then
    echo "ERROR: Failed to generate witness trace ${f}" >&2
    exit 1
  fi
  echo "  generated ${f}"
done
echo

if [[ "${SKIP_GRADLE}" == "false" ]]; then
  echo "--- 5. Replaying committed + freshly generated traces against Java LiveStreamPublisherManager ---"
  (
    cd "${REPO_ROOT}"
    ./gradlew :stream-publisher:test --rerun \
      --tests "org.hiero.block.node.stream.publisher.PublishModelReplayTest" \
      -DpublishModel.traceDir="${TMP_TRACE_DIR}" \
      -DpublishModel.modelRevision="${MODEL_SHA}" \
      -DpublishModel.quintVersion="${PINNED_VERSION}" \
      -DpublishModel.seed="${SEED_1}"
  )
fi

echo
echo "=== Pilot run complete ==="
