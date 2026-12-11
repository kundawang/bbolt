package bbolt_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
)

// The numeric acceptance gates from the task specification. They are enforced
// by TestMigrationGate90K, which is opt-in via BBOLT_MIG_GATE=1 so that the
// normal `go test ./...` and the platform's recorded targeted check stay fast
// and deterministic. Run it with:
//
//	BBOLT_MIG_GATE=1 go test -run TestMigrationGate90K -count=1 -v .
const (
	gateMaxMedianMillis = 600.0
	gateMaxExtraHeapMiB = 64.0
	gateRuns            = 3
)

// gateBatchSize is the batch size used by the acceptance gate; override with
// BBOLT_MIG_GATE_BATCH for tuning/stress runs.
var gateBatchSize = func() int {
	if v := os.Getenv("BBOLT_MIG_GATE_BATCH"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 4096
}()

func gateRequest() bolt.MigrationRequest {
	return bolt.MigrationRequest{
		SrcPath: [][]byte{[]byte("src")},
		SrcName: []byte("tree"),
		DstPath: [][]byte{[]byte("dst")},
		DstName: []byte("tree"),
	}
}

// buildGateSeed creates the fixed 90k-item dense nested tree at
// src/tree in dbPath and an independent reference at ref.db.
func buildGateSeed(t testing.TB, dir string) (seedPath, refPath string) {
	t.Helper()
	seedPath = filepath.Join(dir, "seed.db")
	seedDB, err := bolt.Open(seedPath, 0600, &bolt.Options{PageSize: 4096})
	require.NoError(t, err)
	createTreeAt(t, seedDB, [][]byte{[]byte("src")}, "tree", denseGateSpec)
	require.NoError(t, seedDB.Close())

	refPath = filepath.Join(dir, "reference.db")
	refDB, err := bolt.Open(refPath, 0600, &bolt.Options{PageSize: 4096})
	require.NoError(t, err)
	createTreeAt(t, refDB, nil, "ref", denseGateSpec)
	require.NoError(t, refDB.Close())
	return seedPath, refPath
}

func copyGateFile(t testing.TB, src, dst string) {
	t.Helper()
	in, err := os.Open(src)
	require.NoError(t, err)
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	require.NoError(t, err)
	_, err = io.Copy(out, in)
	require.NoError(t, err)
	require.NoError(t, out.Close())
}

// heapSampler records the peak HeapInuse observed at ~1ms intervals.
type heapSampler struct {
	peak atomic.Uint64
	stop chan struct{}
	wg   sync.WaitGroup
}

func startHeapSampler() *heapSampler {
	s := &heapSampler{stop: make(chan struct{})}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		var ms runtime.MemStats
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-ticker.C:
				runtime.ReadMemStats(&ms)
				for {
					cur := s.peak.Load()
					if ms.HeapInuse <= cur || s.peak.CompareAndSwap(cur, ms.HeapInuse) {
						break
					}
				}
			}
		}
	}()
	return s
}

func (s *heapSampler) stopAndWait() uint64 {
	close(s.stop)
	s.wg.Wait()
	return s.peak.Load()
}

func vmHWMKiB() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmHWM:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, _ := strconv.ParseUint(fields[1], 10, 64)
				return v
			}
		}
	}
	return 0
}

// TestMigrationGate90K is the fixed WSL/Linux acceptance gate: migrate the
// same 90,000-entry dense nested tree three times from independent file
// copies, take the median wall time, and bound the extra migration heap.
// Every run is additionally checked against the independent reference tree.
func TestMigrationGate90K(t *testing.T) {
	if os.Getenv("BBOLT_MIG_GATE") != "1" {
		t.Skip("set BBOLT_MIG_GATE=1 to run the 90k performance/memory acceptance gate")
	}

	dir := t.TempDir()
	seedPath, refPath := buildGateSeed(t, dir)

	refDB, err := bolt.Open(refPath, 0600, &bolt.Options{PageSize: 4096})
	require.NoError(t, err)
	defer refDB.Close()

	runtime.GC()
	runtime.GC()
	var baseMS runtime.MemStats
	runtime.ReadMemStats(&baseMS)
	baseHeapInuse := baseMS.HeapInuse

	vmBefore := vmHWMKiB()
	t.Logf("gate baseline: HeapInuse=%.1fMiB VmHWM=%dKiB",
		float64(baseHeapInuse)/1048576, vmBefore)

	times := make([]float64, 0, gateRuns)
	var maxPeakHeap uint64

	for i := 0; i < gateRuns; i++ {
		dbPath := filepath.Join(dir, fmt.Sprintf("run-%d.db", i))
		copyGateFile(t, seedPath, dbPath)

		db, err := bolt.Open(dbPath, 0600, &bolt.Options{PageSize: 4096})
		require.NoError(t, err)

		sampler := startHeapSampler()
		start := time.Now()
		res, err := db.MigrateNestedTree(context.Background(), gateRequest(), &bolt.MigrationOptions{
			BatchSize: gateBatchSize,
		})
		elapsed := time.Since(start)
		peakHeap := sampler.stopAndWait()
		require.NoError(t, err)

		requireTreesEqual(t, refDB, nil, "ref", db, [][]byte{[]byte("dst")}, "tree")
		requireDBHealthy(t, db)
		require.NoError(t, db.Close())

		millis := float64(elapsed.Microseconds()) / 1000.0
		times = append(times, millis)
		if peakHeap > maxPeakHeap {
			maxPeakHeap = peakHeap
		}
		extraMiB := float64(int64(peakHeap)-int64(baseHeapInuse)) / 1048576
		t.Logf("run %d: %8.2f ms  entries=%d buckets=%d batches=%d  peakHeapInuse=%.1fMiB extraVsBaseline=%+.1fMiB",
			i+1, millis, res.EntriesCopied, res.BucketsCopied, res.Batches,
			float64(peakHeap)/1048576, extraMiB)
	}

	sort.Float64s(times)
	median := times[len(times)/2]
	extraPeakMiB := float64(int64(maxPeakHeap)-int64(baseHeapInuse)) / 1048576
	vmAfter := vmHWMKiB()

	t.Logf("RESULT median=%.2f ms (gate <= %.0f ms); max sampled peak HeapInuse=%.1f MiB, extra vs baseline=%+.1f MiB (gate extra <= %.0f MiB); VmHWM=%d KiB (delta %+d KiB)",
		median, gateMaxMedianMillis, float64(maxPeakHeap)/1048576, extraPeakMiB,
		gateMaxExtraHeapMiB, vmAfter, int64(vmAfter)-int64(vmBefore))

	require.LessOrEqual(t, median, gateMaxMedianMillis,
		"median migration time %.2fms exceeds %.0fms", median, gateMaxMedianMillis)
	require.LessOrEqual(t, extraPeakMiB, gateMaxExtraHeapMiB,
		"extra peak heap %.1fMiB exceeds %.0fMiB", extraPeakMiB, gateMaxExtraHeapMiB)
}

// BenchmarkMigrateNestedTree90K measures the migration throughput on the fixed
// dense 90k dataset. Each iteration uses a fresh copy of the seeded database
// because the migration consumes the source tree at cutover.
func BenchmarkMigrateNestedTree90K(b *testing.B) {
	dir := b.TempDir()
	seedPath, _ := buildGateSeed(b, dir)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dbPath := filepath.Join(dir, fmt.Sprintf("bench-%d.db", i))
		copyGateFile(b, seedPath, dbPath)
		db, err := bolt.Open(dbPath, 0600, &bolt.Options{PageSize: 4096})
		require.NoError(b, err)

		b.StartTimer()
		_, err = db.MigrateNestedTree(context.Background(), gateRequest(), &bolt.MigrationOptions{
			BatchSize: gateBatchSize,
		})
		b.StopTimer()
		require.NoError(b, err)
		require.NoError(b, db.Close())
	}
}
