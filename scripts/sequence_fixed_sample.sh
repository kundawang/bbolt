#!/usr/bin/env bash
#
# sequence_fixed_sample.sh — repeat the sequence/record consistency fixed sample
# as independent Go test processes and report a locatable verdict.
#
# The fixed sample itself lives in sequence_fixed_sample_test.go
# (TestSequenceConsistencyFixedSample) and runs six isolated rounds per process
# (success increment, direct-entry compatibility, rollback/retry, concurrent
# allocation, close/reopen/read-only reopen, repeated-read stability), each
# reconciled against an independent in-process ledger.
#
# Usage:
#   scripts/sequence_fixed_sample.sh [runs]
#
#   runs   number of separate `go test` invocations (default: 10)
#   RACE=1 prefix each run with -race
#
# Exit status:
#   0  every run passed and printed FIXED_SAMPLE_STATUS=COMPLETE
#   1  a run failed, missed the completion marker, or a pre-check failed
#   130 the run was interrupted (STOPPED)
#
# The script never relies on test caching: every invocation uses -count=1 and a
# fresh temporary database directory inside the test.

set -u
set -o pipefail

RUNS="${1:-10}"
if ! [[ "${RUNS}" =~ ^[0-9]+$ ]] || [ "${RUNS}" -lt 1 ]; then
	echo "sequence-fixed-sample: invalid runs argument: ${RUNS!r}" >&2
	exit 2
fi

# The Go toolchain is installed under ~/.local/bin in the feedback WSL image.
if ! command -v go >/dev/null 2>&1 && [ -x "${HOME}/.local/bin/go" ]; then
	export PATH="${HOME}/.local/bin:${PATH}"
fi
if ! command -v go >/dev/null 2>&1; then
	echo "SEQUENCE_FIXED_SAMPLE_VERDICT=FAILED reason=go-not-found"
	exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}" || { echo "SEQUENCE_FIXED_SAMPLE_VERDICT=FAILED reason=cd-repo"; exit 1; }

LOG_DIR="$(mktemp -d "${TMPDIR:-/tmp}/sequence-fixed-sample.XXXXXX")"
SUMMARY_LOG="${LOG_DIR}/summary.log"
echo "sequence-fixed-sample: repo=${REPO_ROOT}"
echo "sequence-fixed-sample: go=$(go version 2>/dev/null || echo unknown)"
echo "sequence-fixed-sample: runs=${RUNS} race=${RACE:-0} log_dir=${LOG_DIR}"

VERDICT="COMPLETE"
FAIL_RUN=0
PASSED=0

stop_handler() {
	echo "SEQUENCE_FIXED_SAMPLE_VERDICT=STOPPED runs_started=${PASSED}+${FAIL_RUN} passed=${PASSED} at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
	exit 130
}
trap stop_handler INT TERM

echo "== pre-check: go build ./... =="
if ! go build ./... 2>&1 | tee "${LOG_DIR}/build.log"; then
	echo "SEQUENCE_FIXED_SAMPLE_VERDICT=FAILED reason=build log=${LOG_DIR}/build.log"
	exit 1
fi

echo "== pre-check: existing Bucket.Sequence / NextSequence compatibility tests =="
if ! go test -run 'TestBucket_(Sequence|NextSequence)' -count=1 . 2>&1 | tee "${LOG_DIR}/compat.log"; then
	echo "SEQUENCE_FIXED_SAMPLE_VERDICT=FAILED reason=compat-tests log=${LOG_DIR}/compat.log"
	exit 1
fi

RACE_FLAGS=()
if [ "${RACE:-0}" = "1" ]; then
	RACE_FLAGS=(-race)
fi

for i in $(seq 1 "${RUNS}"); do
	LOG="${LOG_DIR}/run-${i}.log"
	echo "== fixed sample run ${i}/${RUNS} start $(date -u +%H:%M:%S) =="
	# 240s per process is far above the observed few-second runtime but bounds
	# a stuck lock or deadlock so the verdict is locatable instead of hanging.
	if timeout 240s go test "${RACE_FLAGS[@]}" \
		-run '^TestSequenceConsistencyFixedSample$' \
		-count=1 -v -timeout 200s . >"${LOG}" 2>&1; then
		if grep -q 'FIXED_SAMPLE_STATUS=COMPLETE' "${LOG}" \
			&& grep -q 'ROUND_STATUS=COMPLETE' "${LOG}"; then
			ROUNDS="$(grep -c 'ROUND_STATUS=COMPLETE' "${LOG}" || true)"
			echo "RUN ${i}/${RUNS} STATUS=PASS rounds=${ROUNDS} log=${LOG}"
			PASSED=$((PASSED + 1))
		else
			echo "RUN ${i}/${RUNS} STATUS=FAILED reason=missing-completion-marker log=${LOG}"
			FAIL_RUN="${i}"
			VERDICT="FAILED"
			tail -n 60 "${LOG}" >&2 || true
			break
		fi
	else
		CODE=$?
		if [ "${CODE}" = "124" ]; then
			echo "RUN ${i}/${RUNS} STATUS=STOPPED reason=per-run-timeout log=${LOG}"
			VERDICT="STOPPED"
		else
			echo "RUN ${i}/${RUNS} STATUS=FAILED reason=go-test-exit-${CODE} log=${LOG}"
			VERDICT="FAILED"
		fi
		tail -n 80 "${LOG}" >&2 || true
		FAIL_RUN="${i}"
		break
	fi
done

{
	echo "verdict=${VERDICT}"
	echo "runs=${RUNS}"
	echo "passed=${PASSED}"
	echo "failed_run=${FAIL_RUN}"
	echo "finished_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
} | tee "${SUMMARY_LOG}"

echo "SEQUENCE_FIXED_SAMPLE_VERDICT=${VERDICT} runs=${RUNS} passed=${PASSED} failed_run=${FAIL_RUN} log_dir=${LOG_DIR}"

if [ "${VERDICT}" = "COMPLETE" ] && [ "${PASSED}" -eq "${RUNS}" ]; then
	exit 0
fi
if [ "${VERDICT}" = "STOPPED" ]; then
	exit 130
fi
exit 1
