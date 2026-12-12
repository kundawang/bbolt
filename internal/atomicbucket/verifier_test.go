package atomicbucket_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"go.etcd.io/bbolt/internal/atomicbucket"
)

// runFixedSample executes the verifier on a brand-new database and returns the
// parsed lifecycle events. It is intentionally called many times: every call
// rebuilds the same fixed sample from scratch, proving the result does not
// depend on caches, call ordering, or leftovers from a previous request.
func runFixedSample(t *testing.T, repeat int) (atomicbucket.Report, []atomicbucket.Event) {
	t.Helper()

	var buf bytes.Buffer
	verifier := atomicbucket.New(atomicbucket.Config{
		RunID:            t.Name() + "-" + strings.ReplaceAll(t.TempDir(), "/", "_"),
		Repeat:           repeat,
		ReaderIterations: 100,
	}, &buf)

	report, err := verifier.Run(context.Background())
	require.NoError(t, err, "fixed-sample verifier must satisfy every acceptance invariant")

	var events []atomicbucket.Event
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		require.NotEmpty(t, line)
		var event atomicbucket.Event
		require.NoError(t, json.Unmarshal([]byte(line), &event))
		events = append(events, event)
	}
	require.NotEmpty(t, events)
	return *report, events
}

// TestFixedSample_RepeatedRuns replays the identical fixed sample multiple
// times. Each replay uses its own fresh database file, so cross-replay state is
// impossible; the same acceptance invariants must hold on every replay.
func TestFixedSample_RepeatedRuns(t *testing.T) {
	const replays = 3
	report, events := runFixedSample(t, replays)

	require.Equal(t, replays, report.Replays)
	for i := 0; i < replays; i++ {
		base := "replay" + strconv.Itoa(i)
		require.True(t, hasPhaseStatus(events, base, atomicbucket.StatusCompleted),
			"replay %d missing completed event: %+v", i, events)
	}

	// Exactly one verifier-level completed line terminates the run.
	var completed int
	for _, event := range events {
		if event.Phase == "verifier" && event.Status == atomicbucket.StatusCompleted {
			completed++
		}
	}
	require.Equal(t, 1, completed)
	require.False(t, hasAnyStatus(events, atomicbucket.StatusFailed))
	require.False(t, hasAnyStatus(events, atomicbucket.StatusStopped))
}

// TestFixedSample_AllAcceptancePhases ensures every required fixed-sample
// scenario is present and locatable through its lifecycle status.
func TestFixedSample_AllAcceptancePhases(t *testing.T) {
	_, events := runFixedSample(t, 1)

	requiredPhases := []string{
		"replay0/naive-leak",
		"replay0/duplicate-name",
		"replay0/key-conflict",
		"replay0/injected-failure",
		"replay0/retry-success",
		"replay0/concurrent-readers",
		"replay0/compatibility",
		"replay0/persistence",
	}
	for _, phase := range requiredPhases {
		require.True(t, hasPhaseStatus(events, phase, atomicbucket.StatusCompleted),
			"phase %q did not complete: %+v", phase, events)
	}

	// Every phase must have emitted a running event before completing: this is
	// the locatable completion/stopped/failed lifecycle contract.
	for _, phase := range requiredPhases {
		require.True(t, hasPhaseStatus(events, phase, atomicbucket.StatusRunning),
			"phase %q missing running event", phase)
	}
}

// TestFixedSample_Stopped verifies that cancellation produces a locatable
// stopped status instead of a half-published tree or a silent exit.
func TestFixedSample_Stopped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled before start

	var buf bytes.Buffer
	verifier := atomicbucket.New(atomicbucket.Config{RunID: t.Name(), Repeat: 2}, &buf)
	_, err := verifier.Run(ctx)
	require.ErrorIs(t, err, context.Canceled)

	var events []atomicbucket.Event
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var event atomicbucket.Event
		require.NoError(t, json.Unmarshal([]byte(line), &event))
		events = append(events, event)
	}
	require.True(t, hasAnyStatus(events, atomicbucket.StatusStopped),
		"cancelled run must emit a stopped event: %+v", events)
}

func hasPhaseStatus(events []atomicbucket.Event, phase, status string) bool {
	for _, event := range events {
		if event.Phase == phase && event.Status == status {
			return true
		}
	}
	return false
}

func hasAnyStatus(events []atomicbucket.Event, status string) bool {
	for _, event := range events {
		if event.Status == status {
			return true
		}
	}
	return false
}
