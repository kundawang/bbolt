#!/usr/bin/env bash
#
# verify_uid51_snapshot.sh — repeatable fixed-sample verification for the
# uid51 long-read snapshot page-lifecycle fix.
#
# It runs the deterministic acceptance sequence
# (TestSnapshotReadLifecycleFixedSample: two overlapping read cursors at
# independent start snapshots, update/delete/churn, pre-commit rollback and
# the meta-write-failure rollback window, close/reopen, both freelist
# backends and NoFreelistSync variants) repeatedly, plus the minimal
# regression TestTx_Commit_MetaWriteError_KeepsReaderSnapshot.
#
# Each Go test run prints locatable stage markers and one terminal marker per
# backend repetition:
#
#	[uid51] STAGE rep=.. backend=.. <stage id> <description>
#	[uid51] STATUS=COMPLETE test=... backend=<array|hashmap|...> repeats=3
#
# The wrapper prints its own overall status and exits non-zero if any run
# fails, so the result is a locatable COMPLETE/FAIL state that does not depend
# on cache, call order or leftovers from a previous request (every sequence
# uses a fresh t.TempDir() database).
#
# Usage:
#   ./scripts/verify_uid51_snapshot.sh                # 10 repeated counts
#   COUNT=30 ./scripts/verify_uid51_snapshot.sh      # more repetitions
#   RACE=1  ./scripts/verify_uid51_snapshot.sh        # add -race
#   LOGDIR=/path/to/logs ./scripts/verify_uid51_snapshot.sh
set -u

cd "$(dirname "$0")/.." || { echo "[uid51] VERIFY_STATUS=FAIL reason=cannot-change-to-repo-root"; exit 2; }

COUNT="${COUNT:-10}"
LOGDIR="${LOGDIR:-/tmp/uid51-verify-logs}"
mkdir -p "$LOGDIR"

RACE_FLAG=()
if [ "${RACE:-0}" = "1" ]; then
	RACE_FLAG=(-race)
fi

STAMP="$(date +%Y%m%d-%H%M%S)"
MAIN_LOG="$LOGDIR/snapshot-fixed-count${COUNT}-${STAMP}.log"
FOCUS_LOG="$LOGDIR/meta-rollback-regression-${STAMP}.log"

echo "[uid51] VERIFY start repo=$(pwd) count=$COUNT race=${RACE:-0} logdir=$LOGDIR"

# shellcheck disable=SC2086
go test "${RACE_FLAG[@]}" -count="$COUNT" -run 'TestSnapshotReadLifecycleFixedSample' -v -timeout 1800s . \
	2>&1 | tee "$MAIN_LOG"
MAIN_RC=${PIPESTATUS[0]}

go test "${RACE_FLAG[@]}" -count=1 -run 'TestTx_Commit_MetaWriteError_KeepsReaderSnapshot' -v -timeout 300s . \
	2>&1 | tee "$FOCUS_LOG"
FOCUS_RC=${PIPESTATUS[0]}

COMPLETE_MARKERS="$(grep -c '\[uid51\] STATUS=COMPLETE' "$MAIN_LOG" || true)"
echo "[uid51] COMPLETE_MARKERS=$COMPLETE_MARKERS (expect $((COUNT * 4)): COUNT=$COUNT x 4 backend cases)"

if [ "$MAIN_RC" -ne 0 ] || [ "$FOCUS_RC" -ne 0 ]; then
	echo "[uid51] VERIFY_STATUS=FAIL main_rc=$MAIN_RC focus_rc=$FOCUS_RC main_log=$MAIN_LOG focus_log=$FOCUS_LOG"
	exit 1
fi

if [ "$COMPLETE_MARKERS" -ne "$((COUNT * 4))" ]; then
	echo "[uid51] VERIFY_STATUS=FAIL reason=missing-complete-markers got=$COMPLETE_MARKERS want=$((COUNT * 4)) main_log=$MAIN_LOG"
	exit 1
fi

echo "[uid51] VERIFY_STATUS=COMPLETE count=$COUNT backends=4 markers=$COMPLETE_MARKERS main_log=$MAIN_LOG focus_log=$FOCUS_LOG"
