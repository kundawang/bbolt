// Command atomicbucket-verify runs the fixed-sample verifier for atomic nested
// bucket creation.
//
// Every invocation is independent: it opens a fresh database file, replays the
// same fixed sample -repeat times, and emits one JSON status line per phase.
// Nothing is cached between invocations and no state from a previous run is
// read, so repeated runs exercise identical preconditions.
//
// Exit codes:
//
//	0 - all acceptance invariants hold (final status: completed)
//	2 - the run was stopped before completion (final status: stopped)
//	3 - an acceptance invariant failed (final status: failed)
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"go.etcd.io/bbolt/internal/atomicbucket"
)

func main() {
	var (
		path   = flag.String("db", "", "database file path (default: fresh temp file per replay)")
		repeat = flag.Int("repeat", 1, "number of full fixed-sample replays, each on a fresh database")
		reads  = flag.Int("reader-iterations", 200, "minimum concurrent reader observations per replay")
		runID  = flag.String("run-id", "", "explicit run identifier embedded in every status line")
		silent = flag.Bool("silent", false, "suppress JSON status lines on stdout")
	)
	flag.Parse()

	var out *os.File
	if *silent {
		out = nil
	} else {
		out = os.Stdout
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	verifier := atomicbucket.New(atomicbucket.Config{
		RunID:            *runID,
		Path:             *path,
		Repeat:           *repeat,
		ReaderIterations: *reads,
	}, out)

	report, err := verifier.Run(ctx)
	switch {
	case err == nil:
		fmt.Fprintf(os.Stderr, "atomicbucket-verify: COMPLETED run_id=%s replays=%d db=%s\n",
			report.RunID, report.Replays, report.DatabasePath)
		os.Exit(0)
	case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		fmt.Fprintf(os.Stderr, "atomicbucket-verify: STOPPED run_id=%s: %v\n", report.RunID, err)
		os.Exit(2)
	default:
		fmt.Fprintf(os.Stderr, "atomicbucket-verify: FAILED run_id=%s: %v\n", report.RunID, err)
		os.Exit(3)
	}
}
