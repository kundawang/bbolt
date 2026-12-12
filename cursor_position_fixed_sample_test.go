package bbolt

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	berrors "go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/common"
)

// This file is the fixed-sample verification for the cursor position
// semantics fix (uid52).
//
// The SAME fixed sample and the SAME deterministic script are replayed on a
// fresh database in every round (see TestCursorPosition_FixedSampleRepeated
// and scripts/run_cursor_position_verify.sh). There is no package-level
// cursor state, no cache and no dependence on call order or a previous
// request: every round opens a new file and rebuilds the sample.
//
// The sample deliberately contains the ingredients called out by the task:
//   - duplicate keys ("b" exists twice with distinct values; bbolt's public
//     Put API overwrites, so the second inode is injected white-box into the
//     materialized leaf node exactly as a structurally present same-name key),
//   - empty values ("a" and "d" carry zero-length values),
//   - the lexicographic first key ("\x00") and last key ("~"),
//   - a nested bucket in the error/reposition case.

// cpEntry is one entry of the independent ordered reference list.
type cpEntry struct {
	key   string
	value string
}

// cpFixedSample is the canonical ordered list. The third and fourth entries
// share the key "b".
var cpFixedSample = []cpEntry{
	{key: "\x00", value: "first-nul"},
	{key: "a", value: ""},
	{key: "b", value: "b-orig"},
	{key: "b", value: "b-dup"},
	{key: "c", value: "c-val"},
	{key: "d", value: ""},
	{key: "e", value: "e-val"},
	{key: "~", value: "last-tilde"},
}

// cpUniqueSample are the entries installed through the public Put API; the
// duplicate "b=b-dup" inode is injected afterwards.
var cpUniqueSample = []cpEntry{
	{key: "\x00", value: "first-nul"},
	{key: "a", value: ""},
	{key: "b", value: "b-orig"},
	{key: "c", value: "c-val"},
	{key: "d", value: ""},
	{key: "e", value: "e-val"},
	{key: "~", value: "last-tilde"},
}

const cpRepeatRounds = 20

// cpNewDB opens a fresh database in a private temp directory. Each call gets
// a unique directory so repeated rounds never reuse a previous database file
// (and therefore never depend on prior-round residue).
func cpNewDB(t *testing.T) *DB {
	t.Helper()
	dir, err := os.MkdirTemp("", "bbolt-cursor-position-*")
	if err != nil {
		t.Fatalf("create temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "cursor-position.db")
	db, err := Open(path, 0o666, &Options{PageSize: 4096})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	return db
}

// cpLoadFixedSample creates the "fixed" bucket, installs the unique entries
// through the public API and injects the duplicate same-name inode at its
// sorted position. It must be called inside a writable transaction.
func cpLoadFixedSample(t *testing.T, tx *Tx) *Bucket {
	t.Helper()
	b, err := tx.CreateBucket([]byte("fixed"))
	if err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	for _, e := range cpUniqueSample {
		if err := b.Put([]byte(e.key), []byte(e.value)); err != nil {
			t.Fatalf("put %q: %v", e.key, err)
		}
	}
	cpInjectDuplicateB(t, b)
	return b
}

// cpInjectDuplicateB inserts a second "b" inode (value "b-dup") immediately
// after the existing "b=b-orig" in the materialized single leaf node.
func cpInjectDuplicateB(t *testing.T, b *Bucket) {
	t.Helper()
	leaf := b.rootNode
	if leaf == nil || !leaf.isLeaf {
		t.Fatalf("expected materialized leaf root, got rootNode=%+v", leaf)
	}
	idx := -1
	for i, in := range leaf.inodes {
		if string(in.Key()) == "b" && string(in.Value()) == "b-orig" {
			idx = i + 1
			break
		}
	}
	if idx < 0 {
		t.Fatalf("anchor b=b-orig not found in %d inodes", len(leaf.inodes))
	}
	var dup common.Inode
	dup.SetKey([]byte("b"))
	dup.SetValue([]byte("b-dup"))
	leaf.inodes = append(leaf.inodes, common.Inode{})
	copy(leaf.inodes[idx+1:], leaf.inodes[idx:])
	leaf.inodes[idx] = dup
}

// cpLabel renders a cursor result as an independent comparable token. A nil
// key (end/boundary) is the sentinel "<nil>"; otherwise the token is
// "key=value" (an empty value renders as a trailing "=").
func cpLabel(key, value []byte) string {
	if key == nil {
		return "<nil>"
	}
	return string(key) + "=" + string(value)
}

// cpInterleavedGolden is the pinned access sequence for the fixed script.
// It is the independent ordered-list expectation: every movement result is
// listed in call order, including the duplicate "b" entries, the empty
// values, the first/last items and the nil boundary results.
var cpInterleavedGolden = []string{
	"\x00=first-nul", // 1  First -> first item
	"a=",             // 2  Next -> empty value
	"b=b-orig",       // 3  Next -> first same-name key
	"b=b-dup",        // 4  Next -> second same-name key (duplicate)
	"c=c-val",        // 5  Next after Delete(b-dup): shifted successor, no skip
	"b=b-orig",       // 6  Prev -> predecessor of c
	"a=",             // 7  Prev after Delete(b-orig): slot backward -> empty value
	"\x00=first-nul", // 8  Prev -> first item
	"<nil>",          // 9  Prev at beginning -> boundary nil, cursor re-anchored
	"a=",             // 10 Next from the anchored first
	"d=",             // 11 Seek("d") -> empty value
	"e=e-val",        // 12 Next after Delete(d): shifted successor
	"~=last-tilde",   // 13 Next -> last item
	"<nil>",          // 14 Next at end
	"e=e-val",        // 15 Prev -> predecessor
	"d=d-restored",   // 16 Seek after undo Put("d") -> deterministic restored key
	"e=e-val",        // 17 Next
	"d=d-restored",   // 18 Prev
	"\x00=first-nul", // 19 Seek first key
	"a=",             // 20 Next
	"c=c-val",        // 21 Next (both duplicate b entries gone)
	"d=d-restored",   // 22 Next (undo restored d)
	"e=e-val",        // 23 Next
	"~=last-tilde",   // 24 Next -> last item
	"<nil>",          // 25 Next at end
}

// cpInterleavedScript executes the fixed interleaved script against c and
// the bucket (Delete via the cursor, undo via Bucket.Put, reverse moves and
// repositioning via Seek). It returns every movement result in call order.
func cpInterleavedScript(t *testing.T, b *Bucket) []string {
	t.Helper()
	c := b.Cursor()
	got := make([]string, 0, len(cpInterleavedGolden))
	rec := func(k, v []byte) { got = append(got, cpLabel(k, v)) }

	rec(c.First())                     // 1
	rec(c.Next())                      // 2
	rec(c.Next())                      // 3
	rec(c.Next())                      // 4: second duplicate b
	if err := c.Delete(); err != nil { // delete exactly b=b-dup
		t.Fatalf("delete duplicate b: %v", err)
	}
	rec(c.Next())                      // 5
	rec(c.Prev())                      // 6
	if err := c.Delete(); err != nil { // delete b=b-orig
		t.Fatalf("delete b-orig: %v", err)
	}
	rec(c.Prev())                      // 7
	rec(c.Prev())                      // 8
	rec(c.Prev())                      // 9 boundary
	rec(c.Next())                      // 10
	rec(c.Seek([]byte("d")))           // 11
	if err := c.Delete(); err != nil { // delete original empty d
		t.Fatalf("delete d: %v", err)
	}
	rec(c.Next()) // 12
	rec(c.Next()) // 13
	rec(c.Next()) // 14 end
	rec(c.Prev()) // 15
	// Undo the d deletion with a fresh write through the bucket. The cursor
	// is repositioned explicitly afterwards, exactly as the task requires.
	if err := b.Put([]byte("d"), []byte("d-restored")); err != nil {
		t.Fatalf("undo put d: %v", err)
	}
	rec(c.Seek([]byte("d")))  // 16 reposition from deterministic key
	rec(c.Next())             // 17
	rec(c.Prev())             // 18
	rec(c.Seek([]byte{0x00})) // 19
	rec(c.Next())             // 20
	rec(c.Next())             // 21
	rec(c.Next())             // 22
	rec(c.Next())             // 23
	rec(c.Next())             // 24
	rec(c.Next())             // 25 end

	if !reflect.DeepEqual(got, cpInterleavedGolden) {
		for i := range cpInterleavedGolden {
			actual := "<missing>"
			if i < len(got) {
				actual = got[i]
			}
			if actual != cpInterleavedGolden[i] {
				t.Fatalf("interleaved sequence mismatch at step %d:\n  want[%d]=%q\n  got [%d]=%q\nfull got: %v",
					i+1, i, cpInterleavedGolden[i], i, actual, got)
			}
		}
		t.Fatalf("interleaved sequence length mismatch: got %d want %d: %v", len(got), len(cpInterleavedGolden), got)
	}
	return got
}

// cpFinalInterleavedList is the independent expected state after the script
// commits: both same-name b entries and the original empty d are gone, and
// d was restored with a new value.
var cpFinalInterleavedList = []cpEntry{
	{key: "\x00", value: "first-nul"},
	{key: "a", value: ""},
	{key: "c", value: "c-val"},
	{key: "d", value: "d-restored"},
	{key: "e", value: "e-val"},
	{key: "~", value: "last-tilde"},
}

// cpAssertCommittedList scans the bucket in a fresh read transaction and
// compares the full ordered key/value list with the reference list.
func cpAssertCommittedList(t *testing.T, db *DB, bucketName string, want []cpEntry) {
	t.Helper()
	if err := db.View(func(tx *Tx) error {
		b := tx.Bucket([]byte(bucketName))
		if b == nil {
			return fmt.Errorf("bucket %q missing after commit", bucketName)
		}
		c := b.Cursor()
		var got []cpEntry
		for k, v := c.First(); k != nil; k, v = c.Next() {
			got = append(got, cpEntry{key: string(k), value: string(v)})
		}
		if !reflect.DeepEqual(got, want) {
			return fmt.Errorf("committed list mismatch\n want: %#v\n got:  %#v", want, got)
		}
		if n := b.Stats().KeyN; n != len(want) {
			return fmt.Errorf("Stats.KeyN=%d want %d", n, len(want))
		}
		return nil
	}); err != nil {
		t.Fatalf("verify committed list: %v", err)
	}
}

// TestCursorPosition_FixedSampleInterleaved is the primary acceptance test:
// one fixed sample, interleaved delete / undo / reverse moves, and the full
// access sequence pinned to the independent ordered list.
func TestCursorPosition_FixedSampleInterleaved(t *testing.T) {
	db := cpNewDB(t)
	dbPath := db.Path()

	if err := db.Update(func(tx *Tx) error {
		b := cpLoadFixedSample(t, tx)
		cpInterleavedScript(t, b)
		return nil
	}); err != nil {
		db.Close()
		t.Fatalf("scenario update: %v", err)
	}
	cpAssertCommittedList(t, db, "fixed", cpFinalInterleavedList)
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	// Reopen the database and verify the same final list from persisted pages,
	// proving the result does not depend on in-memory cursor residue. The
	// previous handle must be closed first because bbolt takes an exclusive
	// file lock.
	reopened, err := Open(dbPath, 0o666, &Options{PageSize: 4096})
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer reopened.Close()
	cpAssertCommittedList(t, reopened, "fixed", cpFinalInterleavedList)
}

// TestCursorPosition_FixedSampleSweeps verifies exhaustive delete sweeps in
// both directions: the emitted sequence must equal the original independent
// ordered list (forward) or its reverse, including both duplicate "b"
// entries and the empty-value boundary items; the bucket ends empty.
func TestCursorPosition_FixedSampleSweeps(t *testing.T) {
	wantForward := make([]string, len(cpFixedSample))
	wantReverse := make([]string, len(cpFixedSample))
	for i, e := range cpFixedSample {
		wantForward[i] = cpLabel([]byte(e.key), []byte(e.value))
		wantReverse[len(cpFixedSample)-1-i] = cpLabel([]byte(e.key), []byte(e.value))
	}

	for _, reverse := range []bool{false, true} {
		name := "forward"
		if reverse {
			name = "reverse"
		}
		t.Run(name, func(t *testing.T) {
			db := cpNewDB(t)
			defer db.Close()

			if err := db.Update(func(tx *Tx) error {
				b := cpLoadFixedSample(t, tx)
				c := b.Cursor()
				var got []string
				if reverse {
					for k, v := c.Last(); k != nil; k, v = c.Prev() {
						got = append(got, cpLabel(k, v))
						if err := c.Delete(); err != nil {
							return err
						}
					}
				} else {
					for k, v := c.First(); k != nil; k, v = c.Next() {
						got = append(got, cpLabel(k, v))
						if err := c.Delete(); err != nil {
							return err
						}
					}
				}
				want := wantForward
				if reverse {
					want = wantReverse
				}
				if !reflect.DeepEqual(got, want) {
					return fmt.Errorf("%s sweep sequence mismatch\n want: %v\n got:  %v", name, want, got)
				}
				return nil
			}); err != nil {
				t.Fatalf("sweep update: %v", err)
			}

			if err := db.View(func(tx *Tx) error {
				b := tx.Bucket([]byte("fixed"))
				if n := b.Stats().KeyN; n != 0 {
					return fmt.Errorf("after %s sweep KeyN=%d want 0", name, n)
				}
				c := b.Cursor()
				if k, _ := c.First(); k != nil {
					return fmt.Errorf("after %s sweep first key=%q want nil", name, k)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// cpLargeKey builds the deterministic key used by the multi-page sample.
func cpLargeKey(i int) []byte {
	return []byte(fmt.Sprintf("k%06d", i))
}

// TestCursorPosition_MultiPageStructuralMoves exercises the stack walk across
// many leaf pages (the sample is committed first so the tree is paged):
// deleting a middle range while moving forward/backward must visit every
// targeted key exactly once and leave the complementary prefix/suffix.
func TestCursorPosition_MultiPageStructuralMoves(t *testing.T) {
	const n = 600
	value := bytes.Repeat([]byte("v"), 80)

	load := func(db *DB) {
		t.Helper()
		if err := db.Update(func(tx *Tx) error {
			b, err := tx.CreateBucket([]byte("w"))
			if err != nil {
				return err
			}
			for i := 0; i < n; i++ {
				if err := b.Put(cpLargeKey(i), value); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("load multi-page sample: %v", err)
		}
	}

	// Forward: Seek(k000050), then delete each current and Next. The emitted
	// sequence must be exactly k50..k599; k0..k49 survive.
	t.Run("forward-middle-sweep", func(t *testing.T) {
		db := cpNewDB(t)
		defer db.Close()
		load(db)

		if err := db.Update(func(tx *Tx) error {
			b := tx.Bucket([]byte("w"))
			c := b.Cursor()
			if k, _ := c.Seek(cpLargeKey(50)); !bytes.Equal(k, cpLargeKey(50)) {
				return fmt.Errorf("seek k50 got %q", k)
			}
			var emitted []string
			for k, _ := c.Seek(cpLargeKey(50)); k != nil; k, _ = c.Next() {
				emitted = append(emitted, string(k))
				if err := c.Delete(); err != nil {
					return err
				}
			}
			if len(emitted) != n-50 {
				return fmt.Errorf("emitted %d keys want %d", len(emitted), n-50)
			}
			for i, k := range emitted {
				if want := string(cpLargeKey(50 + i)); k != want {
					return fmt.Errorf("forward sequence[%d]=%q want %q", i, k, want)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("forward sweep: %v", err)
		}

		cpAssertKeyRange(t, db, "w", 0, 49)
	})

	// Reverse: Seek(k000050), then delete each current and Prev. The emitted
	// sequence must be exactly k50,k49,...,k0; k51..k599 survive.
	t.Run("reverse-middle-sweep", func(t *testing.T) {
		db := cpNewDB(t)
		defer db.Close()
		load(db)

		if err := db.Update(func(tx *Tx) error {
			b := tx.Bucket([]byte("w"))
			c := b.Cursor()
			var emitted []string
			for k, _ := c.Seek(cpLargeKey(50)); k != nil; k, _ = c.Prev() {
				emitted = append(emitted, string(k))
				if err := c.Delete(); err != nil {
					return err
				}
			}
			if len(emitted) != 51 {
				return fmt.Errorf("emitted %d keys want 51", len(emitted))
			}
			for i, k := range emitted {
				if want := string(cpLargeKey(50 - i)); k != want {
					return fmt.Errorf("reverse sequence[%d]=%q want %q", i, k, want)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("reverse sweep: %v", err)
		}

		cpAssertKeyRange(t, db, "w", 51, n-1)
	})
}

// cpAssertKeyRange verifies that the bucket contains exactly the inclusive
// range [lo, hi] of the deterministic large keys, in order.
func cpAssertKeyRange(t *testing.T, db *DB, bucket string, lo, hi int) {
	t.Helper()
	if err := db.View(func(tx *Tx) error {
		c := tx.Bucket([]byte(bucket)).Cursor()
		i := lo
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			if i > hi || !bytes.Equal(k, cpLargeKey(i)) {
				return fmt.Errorf("remaining key %q at range index %d (want %q)", k, i, cpLargeKey(i))
			}
			i++
		}
		if i != hi+1 {
			return fmt.Errorf("remaining range ended at %d want %d", i, hi+1)
		}
		return nil
	}); err != nil {
		t.Fatalf("assert key range [%d,%d]: %v", lo, hi, err)
	}
}

// TestCursorPosition_ErrorPositionReposition verifies that a failed Delete on
// a nested bucket publishes nothing and leaves the position usable, and that
// repositioning with Seek continues from a deterministic key. It also checks
// the read-only transaction error path.
func TestCursorPosition_ErrorPositionReposition(t *testing.T) {
	db := cpNewDB(t)
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("fixed"))
		if err != nil {
			return err
		}
		entries := []cpEntry{
			{key: "\x00", value: "first"},
			{key: "a", value: ""},
			{key: "c", value: "c"},
		}
		for _, e := range entries {
			if err := b.Put([]byte(e.key), []byte(e.value)); err != nil {
				return err
			}
		}
		if _, err := b.CreateBucket([]byte("sub")); err != nil {
			return err
		}
		if err := b.Put([]byte("~"), []byte("last")); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("setup: %v", err)
	}

	if err := db.Update(func(tx *Tx) error {
		b := tx.Bucket([]byte("fixed"))
		c := b.Cursor()

		// Position on the nested bucket entry and attempt to delete it.
		k, v := c.Seek([]byte("sub"))
		if !bytes.Equal(k, []byte("sub")) || v != nil {
			return fmt.Errorf("seek sub: k=%q v=%v", k, v)
		}
		if err := c.Delete(); !errors.Is(err, berrors.ErrIncompatibleValue) {
			return fmt.Errorf("Delete bucket error=%v want ErrIncompatibleValue", err)
		}

		// The failed delete must not move or remove anything: the next forward
		// result is the regular last key "~" (the successor of "sub").
		k, v = c.Next()
		if !bytes.Equal(k, []byte("~")) || string(v) != "last" {
			return fmt.Errorf("after failed Delete Next = %q=%q want ~=last", k, v)
		}

		// Reposition from the deterministic first key and scan every entry,
		// including the nested bucket flagged entry.
		k, _ = c.Seek([]byte{0x00})
		if string(k) != "\x00" {
			return fmt.Errorf("reposition seek NUL got %q", k)
		}
		var scan []string
		ck := b.Cursor()
		for k, v, flags := ck.first(); k != nil; k, v, flags = ck.next() {
			if flags&uint32(common.BucketLeafFlag) != 0 {
				scan = append(scan, string(k)+"=<bucket>")
			} else {
				scan = append(scan, cpLabel(k, v))
			}
		}
		want := []string{
			"\x00=first",
			"a=",
			"c=c",
			"sub=<bucket>",
			"~=last",
		}
		if !reflect.DeepEqual(scan, want) {
			return fmt.Errorf("post-error scan mismatch\n want: %v\n got:  %v", want, scan)
		}
		return nil
	}); err != nil {
		t.Fatalf("error/reposition scenario: %v", err)
	}

	// A cursor in a read-only transaction cannot delete.
	if err := db.View(func(tx *Tx) error {
		b := tx.Bucket([]byte("fixed"))
		c := b.Cursor()
		c.First()
		err := c.Delete()
		if !errors.Is(err, berrors.ErrTxNotWritable) {
			return fmt.Errorf("readonly Delete error=%v want ErrTxNotWritable", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("readonly delete check: %v", err)
	}
}

// TestCursorPosition_FixedSampleRepeated replays the complete fixed sample
// scenario cpRepeatRounds times on independent fresh databases in one test
// process. The shell runner additionally repeats the whole test binary.
func TestCursorPosition_FixedSampleRepeated(t *testing.T) {
	for round := 1; round <= cpRepeatRounds; round++ {
		db := cpNewDB(t)
		dbPath := db.Path()
		err := db.Update(func(tx *Tx) error {
			b := cpLoadFixedSample(t, tx)
			cpInterleavedScript(t, b)
			return nil
		})
		if err != nil {
			db.Close()
			t.Fatalf("round %d/%d scenario failed: %v", round, cpRepeatRounds, err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("round %d close: %v", round, err)
		}

		// Verify the committed reference state from a brand new connection,
		// so each round is fully independent.
		reopened, err := Open(dbPath, 0o666, &Options{PageSize: 4096})
		if err != nil {
			t.Fatalf("round %d reopen: %v", round, err)
		}
		if err := reopened.View(func(tx *Tx) error {
			b := tx.Bucket([]byte("fixed"))
			c := b.Cursor()
			var got []cpEntry
			for k, v := c.First(); k != nil; k, v = c.Next() {
				got = append(got, cpEntry{key: string(k), value: string(v)})
			}
			if !reflect.DeepEqual(got, cpFinalInterleavedList) {
				return fmt.Errorf("round %d list mismatch\n want: %#v\n got: %#v", round, cpFinalInterleavedList, got)
			}
			return nil
		}); err != nil {
			reopened.Close()
			t.Fatalf("round %d verify: %v", round, err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("round %d reopen close: %v", round, err)
		}
		t.Logf("round %d/%d STATUS=PASS", round, cpRepeatRounds)
	}
	t.Logf("CURSOR_POSITION_FIXED_SAMPLE status=COMPLETE rounds=%d", cpRepeatRounds)
	fmt.Printf("CURSOR_POSITION_FIXED_SAMPLE_VERDICT=COMPLETE rounds=%d\n", cpRepeatRounds)
}
