#!/usr/bin/env bash
#
# run_cursor_position_verify.sh - repeated fixed-sample verification for the
# cursor position-semantics fix (uid52).
#
# Every invocation runs the SAME fixed sample test binary against a fresh
# database per round. The Go test itself replays the interleaved script 20
# times in-process (TestCursorPosition_FixedSampleRepeated); this wrapper then
# repeats the whole test binary RUNS times in separate processes so that no
# cache, package state, call order or previous-request residue can matter.
#
# Status contract (also emitted by the Go test):
#   CURSOR_POSITION_FIXED_SAMPLE_VERDICT=COMPLETE rounds=<n>
#   RUN <i>/<runs> STATUS=PASS|FAIL log=<path>
#   CURSOR_POSITION_VERDICT=COMPLETE runs=<r> passed=<p> failed=<f> log_dir=<dir>
#
# Exit codes: 0 all runs passed (COMPLETE); 3 an acceptance run failed
# (FAILED); 2 the runner was interrupted (STOPPED).
set -u

RUNS="${1:-20}"
case "${RUNS}" in
	''|*[!0-9]*) echo "usage: $0 [runs>=1]" >&2; exit 64 ;;
esac
if [ "${RUNS}" -lt 1 ]; then
	echo "usage: $0 [runs>=1]" >&2
	exit 64
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${ROOT}" || { echo "cannot cd to ${ROOT}" >&2; exit 64; }

LOG_DIR="$(mktemp -d /tmp/cursor-position-verify.XXXXXX)"
STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

echo "cursor-position-verify: repo=${ROOT}"
echo "cursor-position-verify: go=$(go version 2>/dev/null || echo unknown)"
echo "cursor-position-verify: runs=${RUNS} started_at=${STARTED_AT} log_dir=${LOG_DIR}"

stopped=0
on_signal() {
	stopped=1
	echo "CURSOR_POSITION_VERDICT=STOPPED runs=${RUNS} log_dir=${LOG_DIR}" >&2
	exit 2
}
trap on_signal INT TERM

echo "== pre-check: go build ./... =="
if ! go build ./... >"${LOG_DIR}/build.log" 2>&1; then
	echo "CURSOR_POSITION_VERDICT=FAILED stage=build log=${LOG_DIR}/build.log"
	exit 3
fi

passed=0
failed=0
for i in $(seq 1 "${RUNS}"); do
	log="${LOG_DIR}/run-${i}.log"
	start="$(date -u +%H:%M:%S)"
	if go test -count=1 -v -run 'TestCursorPosition' . >"${log}" 2>&1; then
		if grep -q 'CURSOR_POSITION_FIXED_SAMPLE_VERDICT=COMPLETE' "${log}"; then
			passed=$((passed + 1))
			echo "RUN ${i}/${RUNS} STATUS=PASS started=${start} log=${log}"
		else
			failed=$((failed + 1))
			echo "RUN ${i}/${RUNS} STATUS=FAIL reason=missing-verdict-marker log=${log}"
		fi
	else
		failed=$((failed + 1))
		echo "RUN ${i}/${RUNS} STATUS=FAIL started=${start} log=${log}"
	fi
done

finished_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
if [ "${stopped}" -ne 0 ]; then
	echo "CURSOR_POSITION_VERDICT=STOPPED runs=${RUNS} passed=${passed} failed=${failed} log_dir=${LOG_DIR}"
	exit 2
fi
if [ "${failed}" -ne 0 ]; then
	echo "CURSOR_POSITION_VERDICT=FAILED runs=${RUNS} passed=${passed} failed=${failed} finished_at=${finished_at} log_dir=${LOG_DIR}"
	exit 3
fi

echo "CURSOR_POSITION_VERDICT=COMPLETE runs=${RUNS} passed=${passed} failed=${failed} finished_at=${finished_at} log_dir=${LOG_DIR}"
exit 0
