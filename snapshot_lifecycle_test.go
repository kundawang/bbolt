package bbolt

import (
	"bytes"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// This file contains the deterministic, repeatable fixed-sample acceptance
// sequence for the long-read snapshot page lifecycle (task uid51).
//
// The fixed sequence exercises, in one isolated database per repetition:
//
//  1. a fixed, page-spanning sample (many keys, fixed-width values so the
//     tree spans multiple leaf/branch pages, plus a nested bucket and a
//     second top-level bucket);
//  2. two overlapping read-only cursors, each opened at its own independent
//     start snapshot whose complete key/value list is materialized first and
//     used as the oracle; both cursors are partially advanced before the
//     mutations and fully consumed again afterwards;
//  3. committed update and delete rounds plus heavy churn that creates and
//     frees many pages while both snapshots stay open;
//  4. rollback safety: a managed update that returns an error after
//     mutating/deleting, and a Commit that fails *after its meta page reached
//     the file* (the window in which Tx.rollback used to drop the pending
//     pages of the failed transaction and reload the freelist from the new
//     meta, publishing pages still reachable by an open snapshot);
//  5. a follow-up committed transaction that reuses pages, after which every
//     long cursor must still return exactly its start snapshot;
//  6. closing all snapshots (OpenTxN returns to zero), a Tx.Check consistency
//     pass, then Close + reopen and verification of the persisted state with
//     two fresh overlapping cursors and ordinary View/Bucket/Cursor reads.
//
// The whole sequence is repeated for both freelist backends and several times
// per backend with a fresh temporary directory each run, so the result does
// not depend on cache state, call order or residue from a previous run.
//
// Run it with:
//
//	go test -run TestSnapshotReadLifecycleFixedSample -count=1 -v .
//	go test -run TestSnapshotReadLifecycleFixedSample -count=20 -v .
//	TEST_FREELIST_TYPE=hashmap go test -run 'TestFreelist' -count=1 .
func TestSnapshotReadLifecycleFixedSample(t *testing.T) {
	cases := []struct {
		name           string
		ft             FreelistType
		noFreelistSync bool
	}{
		{name: "array", ft: FreelistArrayType},
		{name: "hashmap", ft: FreelistMapType},
		{name: "array-nofreelistsync", ft: FreelistArrayType, noFreelistSync: true},
		{name: "hashmap-nofreelistsync", ft: FreelistMapType, noFreelistSync: true},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			const repeats = 3
			for rep := 1; rep <= repeats; rep++ {
				t.Logf("[uid51] RUN backend=%s repeat=%d/%d", tc.name, rep, repeats)
				runSnapshotFixedSample(t, tc.ft, tc.noFreelistSync, rep)
				t.Logf("[uid51] CHECK run ok backend=%s repeat=%d", tc.name, rep)
			}
			t.Logf("[uid51] STATUS=COMPLETE test=TestSnapshotReadLifecycleFixedSample backend=%s repeats=%d", tc.name, repeats)
		})
	}
}

const (
	snapBucket  = "snap"
	nestBucket  = "nb"
	otherBucket = "other"

	ssMainN   = 600 // k000000..k000599
	ssNewN    = 80  // k000600..k000679 added by the update round
	ssValueLn = 200 // fixed value width keeps page occupancy stable
	ssNestN   = 40
	ssOtherN  = 24

	ssAdvA = 97 // entries advanced on cursor A before the mutation rounds
	ssAdvB = 43 // entries advanced on cursor B after the update round
	ssAdvC = 31 // entries advanced on the rollback-witness cursor C
)

type ssKV struct {
	k, v []byte
}

type ssModel struct {
	main   map[string][]byte
	nested map[string][]byte
	other  map[string][]byte
}

func newSSModel() *ssModel {
	return &ssModel{
		main:   make(map[string][]byte),
		nested: make(map[string][]byte),
		other:  make(map[string][]byte),
	}
}

func (m *ssModel) delMain(i int) { delete(m.main, string(ssMainKey(i))) }

func ssMainKey(i int) []byte  { return []byte(fmt.Sprintf("k%06d", i)) }
func ssNestKey(i int) []byte  { return []byte(fmt.Sprintf("n%04d", i)) }
func ssOtherKey(i int) []byte { return []byte(fmt.Sprintf("o%04d", i)) }

// ssValue is a deterministic, fixed-width value tagged with a version.
func ssValue(ver, i int) []byte {
	v := make([]byte, ssValueLn)
	prefix := []byte(fmt.Sprintf("v%d-%06d-", ver, i))
	copy(v, prefix)
	for j := len(prefix); j < ssValueLn; j++ {
		v[j] = byte(0x41 + (i+j)%26)
	}
	return v
}

func ssNestValue(ver, i int) []byte {
	v := make([]byte, 64)
	prefix := []byte(fmt.Sprintf("n%d-%04d-", ver, i))
	copy(v, prefix)
	for j := len(prefix); j < len(v); j++ {
		v[j] = byte(0x61 + (i+j)%26)
	}
	return v
}

func ssOtherValue(ver, i int) []byte {
	v := make([]byte, 48)
	prefix := []byte(fmt.Sprintf("o%d-%04d-", ver, i))
	copy(v, prefix)
	for j := len(prefix); j < len(v); j++ {
		v[j] = byte(0x30 + (i+j)%10)
	}
	return v
}

// ssDump returns the full ordered contents of a bucket through an independent
// read transaction. Entries encoding a nested bucket come back with nil value.
func ssDump(t *testing.T, db *DB, bucket string) []ssKV {
	t.Helper()
	var out []ssKV
	require.NoError(t, db.View(func(tx *Tx) error {
		b := tx.Bucket([]byte(bucket))
		if b == nil {
			return fmt.Errorf("bucket %q missing", bucket)
		}
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			out = append(out, ssKV{k: append([]byte(nil), k...), v: append([]byte(nil), v...)})
		}
		return nil
	}))
	return out
}

// ssDumpData is ssDump without nested-bucket marker entries (the fixed sample
// never stores nil data values).
func ssDumpData(t *testing.T, db *DB, bucket string) []ssKV {
	all := ssDump(t, db, bucket)
	out := make([]ssKV, 0, len(all))
	for _, e := range all {
		if e.v != nil {
			out = append(out, e)
		}
	}
	return out
}

func ssExpected(data map[string][]byte, buckets ...string) []ssKV {
	keys := make([]string, 0, len(data)+len(buckets))
	for k := range data {
		keys = append(keys, k)
	}
	keys = append(keys, buckets...)
	sortStrings(keys)
	out := make([]ssKV, 0, len(keys))
	for _, k := range keys {
		if v, ok := data[k]; ok {
			out = append(out, ssKV{k: []byte(k), v: v})
		} else {
			out = append(out, ssKV{k: []byte(k), v: nil})
		}
	}
	return out
}

func ssRequireList(t *testing.T, stage string, got, want []ssKV) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("[uid51] STAGE %s: length mismatch got=%d want=%d", stage, len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i].k, want[i].k) || !bytes.Equal(got[i].v, want[i].v) {
			t.Fatalf("[uid51] STAGE %s: item %d mismatch: got k=%q vlen=%d head=%q want k=%q vlen=%d head=%q",
				stage, i, got[i].k, len(got[i].v), ssHead(got[i].v), want[i].k, len(want[i].v), ssHead(want[i].v))
		}
	}
	for i := 1; i < len(got); i++ {
		if bytes.Compare(got[i-1].k, got[i].k) >= 0 {
			t.Fatalf("[uid51] STAGE %s: cursor order violation at %d", stage, i)
		}
	}
}

func ssRequireSnapshot(t *testing.T, stage string, got []ssKV, m *ssModel, bucketMarkers ...string) {
	t.Helper()
	ssRequireList(t, stage, got, ssExpected(m.main, bucketMarkers...))
}

func ssHead(b []byte) string {
	if len(b) > 48 {
		return string(b[:48])
	}
	return string(b)
}

// ssAdvance moves a cursor forward n steps from its current position and
// checks every emitted item against want[index].
func ssAdvance(t *testing.T, stage string, c *Cursor, want []ssKV, from, n int) int {
	t.Helper()
	idx := from
	for i := 0; i < n; i++ {
		k, v := c.Next()
		if k == nil {
			t.Fatalf("[uid51] STAGE %s: cursor ended early at %d", stage, idx)
		}
		if idx >= len(want) || !bytes.Equal(k, want[idx].k) || !bytes.Equal(v, want[idx].v) {
			t.Fatalf("[uid51] STAGE %s: partial advance mismatch at index %d: got k=%q head=%q want %q/%q",
				stage, idx, k, ssHead(v), want[idx].k, ssHead(want[idx].v))
		}
		idx++
	}
	return idx
}

// ssFullWalk restarts a cursor at First and materializes the whole bucket.
func ssFullWalk(c *Cursor) []ssKV {
	var out []ssKV
	for k, v := c.First(); k != nil; k, v = c.Next() {
		out = append(out, ssKV{k: append([]byte(nil), k...), v: append([]byte(nil), v...)})
	}
	return out
}

func runSnapshotFixedSample(t *testing.T, ft FreelistType, noFreelistSync bool, rep int) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "db")

	opts := &Options{
		FreelistType:    ft,
		NoFreelistSync:  noFreelistSync,
		InitialMmapSize: 64 << 20, // keep remapping out of the snapshot window
	}
	db, err := Open(path, 0o600, opts)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	m := newSSModel()
	stage := func(id string) {
		t.Logf("[uid51] STAGE rep=%d backend=%s %s", rep, optsBackend(ft, noFreelistSync), id)
	}

	// ---- Stage 1: fixed sample setup -------------------------------------
	stage("1 setup fixed sample")
	require.NoError(t, db.Update(func(tx *Tx) error {
		snap, err := tx.CreateBucket([]byte(snapBucket))
		if err != nil {
			return err
		}
		nb, err := snap.CreateBucket([]byte(nestBucket))
		if err != nil {
			return err
		}
		other, err := tx.CreateBucket([]byte(otherBucket))
		if err != nil {
			return err
		}
		for i := 0; i < ssMainN; i++ {
			m.main[string(ssMainKey(i))] = ssValue(0, i)
			if err := snap.Put(ssMainKey(i), m.main[string(ssMainKey(i))]); err != nil {
				return err
			}
		}
		for i := 0; i < ssNestN; i++ {
			m.nested[string(ssNestKey(i))] = ssNestValue(0, i)
			if err := nb.Put(ssNestKey(i), m.nested[string(ssNestKey(i))]); err != nil {
				return err
			}
		}
		for i := 0; i < ssOtherN; i++ {
			m.other[string(ssOtherKey(i))] = ssOtherValue(0, i)
			if err := other.Put(ssOtherKey(i), m.other[string(ssOtherKey(i))]); err != nil {
				return err
			}
		}
		return nil
	}))

	// ---- Stage 2: independent start snapshot E0 for cursor A -------------
	stage("2 materialize independent E0")
	e0 := ssDump(t, db, snapBucket)
	ssRequireSnapshot(t, "E0", e0, m, nestBucket)
	e0n := ssDumpNested(t, db)
	ssRequireList(t, "E0n", e0n, ssMapList(m.nested))

	// ---- Stage 3: overlapping cursor A at snapshot E0 ---------------------
	stage("3 open cursor A at E0 and advance partially")
	txA, err := db.Begin(false)
	require.NoError(t, err)
	defer func() { _ = txA.Rollback() }()
	curA := txA.Bucket([]byte(snapBucket)).Cursor()
	k, v := curA.First()
	require.True(t, bytes.Equal(k, e0[0].k) && bytes.Equal(v, e0[0].v), "cursor A first item")
	// First() positioned at index 0; advance ssAdvA more items to index ssAdvA.
	ssAdvance(t, "A-partial", curA, e0, 1, ssAdvA)
	curAn := txA.Bucket([]byte(snapBucket)).Bucket([]byte(nestBucket)).Cursor()
	kn, _ := curAn.First()
	require.True(t, bytes.Equal(kn, e0n[0].k), "nested cursor A first key")
	t.Logf("[uid51] cursor A txid=%d positioned at %d/%d", txA.ID(), ssAdvA, len(e0))

	// ---- Stage 4: committed UPDATE round U1 while A is open --------------
	stage("4 committed update U1")
	require.NoError(t, db.Update(func(tx *Tx) error {
		snap := tx.Bucket([]byte(snapBucket))
		for i := 0; i < ssMainN && i < 480; i += 3 {
			m.main[string(ssMainKey(i))] = ssValue(1, i)
			if err := snap.Put(ssMainKey(i), m.main[string(ssMainKey(i))]); err != nil {
				return err
			}
		}
		for j := 0; j < ssNewN; j++ {
			i := ssMainN + j
			m.main[string(ssMainKey(i))] = ssValue(1, i)
			if err := snap.Put(ssMainKey(i), m.main[string(ssMainKey(i))]); err != nil {
				return err
			}
		}
		other := tx.Bucket([]byte(otherBucket))
		for i := 0; i < ssOtherN; i += 2 {
			if err := other.Put(ssOtherKey(i), m.other[string(ssOtherKey(i))]); err != nil {
				return err
			}
		}
		return nil
	}))

	// ---- Stage 5: independent E1 + overlapping cursor B ------------------
	stage("5 materialize E1 and open overlapping cursor B")
	e1 := ssDump(t, db, snapBucket)
	ssRequireSnapshot(t, "E1", e1, m, nestBucket)
	txB, err := db.Begin(false)
	require.NoError(t, err)
	defer func() { _ = txB.Rollback() }()
	curB := txB.Bucket([]byte(snapBucket)).Cursor()
	k, v = curB.First()
	require.True(t, bytes.Equal(k, e1[0].k) && bytes.Equal(v, e1[0].v), "cursor B first item")
	ssAdvance(t, "B-partial", curB, e1, 1, ssAdvB)
	require.NoError(t, db.View(func(tx *Tx) error {
		if tx.Bucket([]byte(snapBucket)) == nil {
			return fmt.Errorf("fresh reader cannot open while snapshots live")
		}
		return nil
	}))
	t.Logf("[uid51] cursor B txid=%d positioned at %d/%d; A txid=%d still open", txB.ID(), ssAdvB, len(e1), txA.ID())

	// ---- Stage 6: committed DELETE round D2 -------------------------------
	stage("6 committed delete D2")
	require.NoError(t, db.Update(func(tx *Tx) error {
		snap := tx.Bucket([]byte(snapBucket))
		for i := 200; i < ssMainN; i++ {
			m.delMain(i)
			if err := snap.Delete(ssMainKey(i)); err != nil {
				return err
			}
		}
		nb := snap.Bucket([]byte(nestBucket))
		for i := 0; i < ssNestN; i += 2 {
			delete(m.nested, string(ssNestKey(i)))
			if err := nb.Delete(ssNestKey(i)); err != nil {
				return err
			}
		}
		return nil
	}))

	// ---- Stage 7: heavy churn rounds while A and B stay idle --------------
	stage("7 four churn rounds")
	for r := 0; r < 4; r++ {
		ver := 2 + r
		require.NoError(t, db.Update(func(tx *Tx) error {
			snap := tx.Bucket([]byte(snapBucket))
			base := (r * 137) % ssMainN
			for q := 0; q < 260; q++ {
				i := (base + q*7) % (ssMainN + ssNewN)
				m.main[string(ssMainKey(i))] = ssValue(ver, i)
				if err := snap.Put(ssMainKey(i), m.main[string(ssMainKey(i))]); err != nil {
					return err
				}
			}
			for q := 0; q < 120; q++ {
				i := (r*211 + q) % ssMainN
				key := ssMainKey(i)
				m.delMain(i)
				if err := snap.Delete(key); err != nil {
					return err
				}
				m.main[string(key)] = ssValue(ver, i)
				if err := snap.Put(key, m.main[string(key)]); err != nil {
					return err
				}
			}
			other := tx.Bucket([]byte(otherBucket))
			for i := 0; i < ssOtherN; i++ {
				m.other[string(ssOtherKey(i))] = ssOtherValue(ver, i)
				if err := other.Put(ssOtherKey(i), m.other[string(ssOtherKey(i))]); err != nil {
					return err
				}
			}
			return nil
		}))
		got := ssDumpData(t, db, snapBucket)
		ssRequireList(t, fmt.Sprintf("churn-r%d", r+1), got, ssMapList(m.main))
	}

	// ---- Stage 8a: a managed update that fails BEFORE commit --------------
	stage("8a failed managed update rolls back without reclaiming")
	before := len(m.main)
	rollbackErr := db.Update(func(tx *Tx) error {
		snap := tx.Bucket([]byte(snapBucket))
		for i := 0; i < 50; i++ {
			if err := snap.Delete(ssMainKey(i)); err != nil {
				return err
			}
		}
		return fmt.Errorf("uid51 fixed-sample injected rollback")
	})
	require.Error(t, rollbackErr)
	require.True(t, strings.Contains(rollbackErr.Error(), "injected rollback"), "unexpected rollback error: %v", rollbackErr)
	require.Equal(t, before, len(m.main), "failed transaction mutated the committed model")
	got := ssDumpData(t, db, snapBucket)
	ssRequireList(t, "after-precommit-rollback", got, ssMapList(m.main))

	// ---- Stage 8b: witness snapshot C immediately before the meta-failure -
	stage("8b open witness cursor C at current snapshot E7")
	e7 := ssDump(t, db, snapBucket)
	ssRequireSnapshot(t, "E7", e7, m, nestBucket)
	txC, err := db.Begin(false)
	require.NoError(t, err)
	defer func() { _ = txC.Rollback() }()
	curC := txC.Bucket([]byte(snapBucket)).Cursor()
	k, v = curC.First()
	require.True(t, bytes.Equal(k, e7[0].k) && bytes.Equal(v, e7[0].v), "cursor C first item")
	ssAdvance(t, "C-partial", curC, e7, 1, ssAdvC)

	// ---- Stage 8c: Commit fails AFTER its meta page reached the file ------
	// The transaction deletes the whole snap bucket, so the pages of snapshot C
	// are recorded as pending under the failing transaction id. On the
	// unpatched code Tx.rollback drops that pending group and reloads the
	// freelist from the meta the failed commit wrote, publishing C's pages as
	// allocatable.
	stage("8c inject meta-write failure after meta reached file")
	writeAt := db.ops.writeAt
	db.ops.writeAt = func(b []byte, off int64) (int, error) {
		n, werr := writeAt(b, off)
		if werr == nil && off < int64(2*db.pageSize) {
			werr = fmt.Errorf("uid51 injected meta write failure after write")
		}
		return n, werr
	}
	faultErr := db.Update(func(tx *Tx) error {
		return tx.DeleteBucket([]byte(snapBucket))
	})
	db.ops.writeAt = writeAt
	require.Error(t, faultErr)
	require.True(t, strings.Contains(faultErr.Error(), "meta write failure"), "unexpected fault error: %v", faultErr)
	// The failed commit's meta is current in-process and its deletion is the
	// de-facto latest committed state; reflect that in the reference model.
	m.main = make(map[string][]byte)
	m.nested = make(map[string][]byte)

	// ---- Stage 8d: follow-up committed transaction reuses free pages ------
	// This is the "new transaction content" that would overwrite C's snapshot
	// pages if the rollback had published them early.
	stage("8d follow-up committed rewrite (page reuse pressure)")
	const postN = 240
	post := make(map[string][]byte, postN)
	require.NoError(t, db.Update(func(tx *Tx) error {
		snap, err := tx.CreateBucket([]byte(snapBucket))
		if err != nil {
			return err
		}
		pnb, err := snap.CreateBucket([]byte(nestBucket))
		if err != nil {
			return err
		}
		for i := 0; i < postN; i++ {
			key := []byte(fmt.Sprintf("p%04d", i))
			val := ssValue(9, i)
			post[string(key)] = val
			m.main[string(key)] = val
			if err := snap.Put(key, val); err != nil {
				return err
			}
		}
		for i := 0; i < 20; i++ {
			key := ssNestKey(i)
			val := ssNestValue(9, i)
			m.nested[string(key)] = val
			if err := pnb.Put(key, val); err != nil {
				return err
			}
		}
		return nil
	}))

	// ---- Stage 9: every long cursor matches its OWN start snapshot --------
	stage("9 verify cursor A against E0 after all mutations")
	fullA := ssFullWalk(curA)
	ssRequireList(t, "cursor-A-full", fullA, e0)
	fullAn := ssFullWalk(curAn)
	ssRequireList(t, "cursor-An-full", fullAn, e0n)
	for _, i := range []int{0, 1, 200, 399, 400, 599} {
		got := txA.Bucket([]byte(snapBucket)).Get(ssMainKey(i))
		want := ssValue(0, i)
		if !bytes.Equal(got, want) {
			t.Fatalf("[uid51] STAGE 9: snapshot A Get(k%06d) drifted: got len=%d head=%q want len=%d", i, len(got), ssHead(got), len(want))
		}
	}
	if got := txA.Bucket([]byte(snapBucket)).Get(ssMainKey(ssMainN)); got != nil {
		t.Fatalf("[uid51] STAGE 9: snapshot A sees post-E0 key: %q", ssHead(got))
	}

	stage("9 verify cursor B against E1 after delete/churn/fault")
	fullB := ssFullWalk(curB)
	ssRequireList(t, "cursor-B-full", fullB, e1)
	if got := txB.Bucket([]byte(snapBucket)).Get(ssMainKey(500)); !bytes.Equal(got, ssListValue(e1, ssMainKey(500))) {
		t.Fatalf("[uid51] STAGE 9: snapshot B Get(k000500) drifted: %q", ssHead(got))
	}

	stage("9 verify rollback-witness cursor C against E7 (the core lifecycle gate)")
	fullC := ssFullWalk(curC)
	ssRequireList(t, "cursor-C-full", fullC, e7)
	// Continue C from its partially advanced position is no longer possible
	// after the full restart above; the full walk already covers every page.
	t.Logf("[uid51] STAGE 9 all three snapshots matched their independent start snapshots")

	// ---- Stage 10: close snapshots; resources settle once -----------------
	stage("10 close all snapshot transactions")
	require.NoError(t, txA.Rollback())
	require.NoError(t, txB.Rollback())
	require.NoError(t, txC.Rollback())
	stats := db.Stats()
	require.Equal(t, 0, stats.OpenTxN, "OpenTxN after closing all snapshots")

	// ---- Stage 11: consistency check on the live database -----------------
	stage("11 Tx.Check consistency pass")
	require.NoError(t, db.View(func(tx *Tx) error {
		ch := tx.Check()
		var errs []string
		for e := range ch {
			errs = append(errs, e.Error())
		}
		if len(errs) > 0 {
			return fmt.Errorf("Tx.Check reported %d errors: %s", len(errs), strings.Join(errs, "; "))
		}
		return nil
	}))

	// ---- Stage 12: Close + reopen and verify persisted state --------------
	stage("12 close and reopen")
	require.NoError(t, db.Close())
	db2, err := Open(path, 0o600, opts)
	require.NoError(t, err)
	defer func() { _ = db2.Close() }()

	finalSnap := ssDump(t, db2, snapBucket)
	ssRequireSnapshot(t, "reopen-snap", finalSnap, m, nestBucket)
	finalN := ssDumpNested(t, db2)
	ssRequireList(t, "reopen-nb", finalN, ssMapList(m.nested))
	ssRequireList(t, "reopen-other", ssDumpData(t, db2, otherBucket), ssMapList(m.other))

	// Two fresh overlapping cursors on the reopened DB agree with the same
	// independent final snapshot.
	txD, err := db2.Begin(false)
	require.NoError(t, err)
	txE, err := db2.Begin(false)
	require.NoError(t, err)
	curD := txD.Bucket([]byte(snapBucket)).Cursor()
	curE := txE.Bucket([]byte(snapBucket)).Cursor()
	fd := ssFullWalk(curD)
	fe := ssFullWalk(curE)
	ssRequireList(t, "reopen-cursor-D", fd, finalSnap)
	ssRequireList(t, "reopen-cursor-E", fe, finalSnap)
	require.NoError(t, txD.Rollback())
	require.NoError(t, txE.Rollback())

	// Ordinary managed View / Bucket / Cursor behavior stays compatible.
	require.NoError(t, db2.View(func(tx *Tx) error {
		b := tx.Bucket([]byte(snapBucket))
		if b == nil {
			return fmt.Errorf("reopen: snap bucket missing")
		}
		c := b.Cursor()
		n := 0
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			n++
		}
		if n != len(m.main)+1 { // +1 nested-bucket marker
			return fmt.Errorf("reopen cursor count=%d want=%d", n, len(m.main)+1)
		}
		if tx.Bucket([]byte(snapBucket)).Bucket([]byte(nestBucket)) == nil {
			return fmt.Errorf("reopen: nested bucket missing")
		}
		return nil
	}))
	require.NoError(t, db2.Close())

	// ---- Stage 13: one more independent reopen to prove no residue --------
	stage("13 second reopen smoke")
	db3, err := Open(path, 0o600, &Options{FreelistType: ft, NoFreelistSync: noFreelistSync})
	require.NoError(t, err)
	require.NoError(t, db3.View(func(tx *Tx) error {
		if tx.Bucket([]byte(otherBucket)) == nil {
			return fmt.Errorf("second reopen: other bucket missing")
		}
		return nil
	}))
	require.NoError(t, db3.Close())
	t.Logf("[uid51] STAGE 13 rep=%d backend=%s complete", rep, optsBackend(ft, noFreelistSync))
}

func optsBackend(ft FreelistType, noFreelistSync bool) string {
	if noFreelistSync {
		return string(ft) + "-nofreelistsync"
	}
	return string(ft)
}

// ssDumpNested materializes the nested "nb" bucket inside "snap".
func ssDumpNested(t *testing.T, db *DB) []ssKV {
	t.Helper()
	var out []ssKV
	require.NoError(t, db.View(func(tx *Tx) error {
		root := tx.Bucket([]byte(snapBucket))
		if root == nil {
			return fmt.Errorf("snap bucket missing")
		}
		b := root.Bucket([]byte(nestBucket))
		if b == nil {
			return fmt.Errorf("nested bucket missing")
		}
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			out = append(out, ssKV{k: append([]byte(nil), k...), v: append([]byte(nil), v...)})
		}
		return nil
	}))
	return out
}

func ssMapList(m map[string][]byte) []ssKV {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sortStrings(keys)
	out := make([]ssKV, 0, len(keys))
	for _, k := range keys {
		out = append(out, ssKV{k: []byte(k), v: m[k]})
	}
	return out
}

func ssListValue(list []ssKV, key []byte) []byte {
	for _, e := range list {
		if bytes.Equal(e.k, key) {
			return e.v
		}
	}
	return nil
}

// sortStrings is a tiny insertion sort so the reference ordering is explicit
// and the test does not depend on the sort package's implementation details.
func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j], s[j-1]
		}
	}
}
