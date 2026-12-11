package bbolt_test

// TestSequenceConsistencyFixedSample is the fixed acceptance sample for the
// sequence-number / business-record consistency fix.
//
// The same deterministic scenario matrix is executed sequenceFixedSampleRounds
// times, each round against a freshly opened database file in a fresh temporary
// directory, so the result cannot depend on a cache, on call ordering across
// rounds, or on residue from a previous run. Every round exercises:
//
//	S1 SUCCESS_INCREMENT   : sequential ledger allocations, record <-> seq one-to-one
//	S2 DIRECT_ENTRY_COMPAT : raw Bucket.Sequence / NextSequence / Put behavior and rollback
//	S3 LEDGER_ROLLBACK     : deliberate business failure after the next seq is read;
//	                          the number is not consumed and retry resumes the old generation
//	S4 CONCURRENT_ALLOCATION: parallel ledger and raw-entry allocations; no holes/duplicates
//	S5 CLOSE_REOPEN        : close, reopen (twice) and a read-only open; continue from the
//	                          persisted complete generation
//	S6 REPEATED_READ_STABILITY: repeated Sequence/Snapshot/Get reads are identical
//
// An independent in-process ledger (its own counter and map) is the reference
// used for every reconciliation; the bbolt sequence value alone is never the
// oracle. Successful steps emit lines prefixed with
// "[SEQ-FIXED-SAMPLE]" and "STEP <id> STATUS=PASS"; a mismatch aborts that
// round with "FIXED_SAMPLE_STATUS=FAILED round=.. STEP=..". Each round is a
// separate subtest named round-NN so -v output locates the exact round and the
// aggregate top-level verdict is FIXED_SAMPLE_STATUS=COMPLETE only when every
// round passed.
//
// Run it exactly as the acceptance script does:
//
//	go test -run '^TestSequenceConsistencyFixedSample$' -count=1 -v .
//
// Repeat the whole binary invocation with scripts/sequence_fixed_sample.sh.

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
)

const (
	sequenceFixedSampleRounds = 6

	sampleAuditBucket   = "audit"
	samplePlainBucket   = "plain_sequence"
	sampleRoBucketCheck = "audit"

	sampleConcurrentWriters      = 16
	sampleConcurrentPerWriter    = 20
	samplePlainConcurrentWriters = 8
	samplePlainConcurrentPer     = 10

	sampleRepeatedReads = 50
)

// errSampleDeliberate is the injected business failure. It is compared with
// errors.Is so the sample also proves the original error survives the rollback
// path instead of being replaced by a storage error.
var errSampleDeliberate = errors.New("fixed sample: deliberate business failure after reading next sequence")

// samplePayload is the deterministic business payload bound to a sequence.
// The same function feeds the ledger writes and the independent reference, so
// payload identity is checked together with number identity.
func samplePayload(seq uint64) []byte {
	return []byte(fmt.Sprintf("AUDIT-RECORD|seq=%020d|generation=committed", seq))
}

func samplePlainPayload(seq uint64) []byte {
	return []byte(fmt.Sprintf("PLAIN-RECORD|seq=%020d", seq))
}

// independentLedger is the sample's own book of record. Its keys are the
// committed sequence numbers; the model is only correct when those keys form
// the contiguous range 1..len(records), which the sample asserts after every
// phase (ordered phases check the next number at insertion; the concurrent
// phase checks the exact collected range afterwards).
type independentLedger struct {
	mu      sync.Mutex
	records map[uint64][]byte
}

func newIndependentLedger() *independentLedger {
	return &independentLedger{records: make(map[uint64][]byte)}
}

// commitOrdered records a successful allocation whose number must be the next
// contiguous number of the model. Used by the sequential phases.
func (r *independentLedger) commitOrdered(t *testing.T, seq uint64, payload []byte, phase string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	expected := uint64(len(r.records)) + 1
	if seq != expected {
		t.Fatalf("[SEQ-FIXED-SAMPLE] FIXED_SAMPLE_STATUS=FAILED independent ledger mismatch at %s: allocated seq=%d, expected next=%d (hole or reorder)", phase, seq, expected)
	}
	if _, exists := r.records[seq]; exists {
		t.Fatalf("[SEQ-FIXED-SAMPLE] FIXED_SAMPLE_STATUS=FAILED independent ledger: duplicate seq=%d at %s", seq, phase)
	}
	r.records[seq] = append([]byte(nil), payload...)
}

// commitConcurrent records an allocation produced by a parallel writer. Order
// is not known ahead of time, so only uniqueness is enforced here; the exact
// contiguous range is checked after all writers join.
func (r *independentLedger) commitConcurrent(seq uint64, payload []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.records[seq]; exists {
		return fmt.Errorf("duplicate sequence %d from concurrent allocation", seq)
	}
	r.records[seq] = append([]byte(nil), payload...)
	return nil
}

func (r *independentLedger) committedCount() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return uint64(len(r.records))
}

func (r *independentLedger) snapshot() (uint64, map[uint64][]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	records := make(map[uint64][]byte, len(r.records))
	for seq, payload := range r.records {
		records[seq] = append([]byte(nil), payload...)
	}
	return uint64(len(r.records)), records
}

// sampleReporter emits locatable per-step status and turns reconciliation
// failures into the canonical FAILED marker.
type sampleReporter struct {
	t     *testing.T
	round int
	step  string
}

func (r *sampleReporter) pass(detail string) {
	r.t.Helper()
	r.t.Logf("[SEQ-FIXED-SAMPLE] round=%02d STEP %s STATUS=PASS %s", r.round, r.step, detail)
}

func (r *sampleReporter) fail(format string, args ...any) {
	r.t.Helper()
	r.t.Fatalf("[SEQ-FIXED-SAMPLE] FIXED_SAMPLE_STATUS=FAILED round=%02d STEP=%s: %s",
		r.round, r.step, fmt.Sprintf(format, args...))
}

func TestSequenceConsistencyFixedSample(t *testing.T) {
	t.Logf("[SEQ-FIXED-SAMPLE] fixed sample start rounds=%d scenarios=success-increment,rollback,concurrent-allocation,close-reopen,repeated-reads",
		sequenceFixedSampleRounds)

	allPassed := true
	for round := 1; round <= sequenceFixedSampleRounds; round++ {
		round := round
		if !t.Run(fmt.Sprintf("round-%02d", round), func(t *testing.T) {
			runSequenceFixedSampleRound(t, round)
		}) {
			allPassed = false
		}
	}

	if allPassed {
		t.Logf("[SEQ-FIXED-SAMPLE] FIXED_SAMPLE_STATUS=COMPLETE rounds=%d every visible record matched its sequence in the independent ledger; failed attempts consumed no number; reopen continued from the committed generation",
			sequenceFixedSampleRounds)
	} else {
		t.Logf("[SEQ-FIXED-SAMPLE] FIXED_SAMPLE_STATUS=FAILED rounds=%d at least one round failed; see the round-NN subtest and STEP marker above",
			sequenceFixedSampleRounds)
	}
}

func runSequenceFixedSampleRound(t *testing.T, round int) {
	t.Helper()

	// A fresh directory and file per round is the anti-residue guarantee.
	dbPath := filepath.Join(t.TempDir(), "sequence-consistency-sample.db")
	db, err := bolt.Open(dbPath, 0o600, nil)
	require.NoError(t, err)
	// Close is idempotent, so this also covers an early Fatal in the round.
	t.Cleanup(func() { _ = db.Close() })

	rep := &sampleReporter{t: t, round: round}
	auditRef := newIndependentLedger()
	plainRef := newIndependentLedger()

	ledger, err := bolt.NewSequenceLedger(db, []byte(sampleAuditBucket))
	require.NoError(t, err)

	// ------------------------------------------------------------------ S1
	rep.step = "S1_SUCCESS_INCREMENT"
	const successCount = 5
	for i := uint64(1); i <= successCount; i++ {
		seq, appendErr := ledger.Append(func(seq uint64) ([]byte, error) {
			return samplePayload(seq), nil
		})
		require.NoError(t, appendErr)
		if seq != i {
			rep.fail("first successful append returned seq=%d, want %d", seq, i)
		}
		auditRef.commitOrdered(t, seq, samplePayload(seq), rep.step)

		// Repeated direct reads through the ordinary entry point stay stable
		// inside and across read-only transactions.
		for read := 0; read < 3; read++ {
			var directSeq uint64
			readErr := db.View(func(tx *bolt.Tx) error {
				b := tx.Bucket([]byte(sampleAuditBucket))
				if b == nil {
					return errors.New("audit bucket disappeared")
				}
				directSeq = b.Sequence()
				return nil
			})
			require.NoError(t, readErr)
			if directSeq != i {
				rep.fail("direct Bucket.Sequence()=%d after allocating %d", directSeq, i)
			}
			payload, getErr := ledger.Get(i)
			require.NoError(t, getErr)
			if !bytes.Equal(payload, samplePayload(i)) {
				rep.fail("Get(%d) payload mismatch on repeated read %d", i, read)
			}
		}
	}
	reconcileAuditSnapshot(t, rep, ledger, auditRef, "after S1")
	checkSampleConsistency(t, db, rep.step)
	rep.pass(fmt.Sprintf("committed %d successive records; each Sequence/Get read repeated 3x stable", successCount))

	// ------------------------------------------------------------------ S2
	rep.step = "S2_DIRECT_ENTRY_COMPAT"
	// Ordinary direct entry point: explicit bucket, NextSequence and Put in
	// separate committed transactions, exactly as existing bbolt callers do.
	for i := uint64(1); i <= 3; i++ {
		txErr := db.Update(func(tx *bolt.Tx) error {
			b, createErr := tx.CreateBucketIfNotExists([]byte(samplePlainBucket))
			if createErr != nil {
				return createErr
			}
			seq, nextErr := b.NextSequence()
			if nextErr != nil {
				return nextErr
			}
			if seq != i {
				return fmt.Errorf("direct NextSequence=%d want %d", seq, i)
			}
			return b.Put(bolt.SequenceKey(seq), samplePlainPayload(seq))
		})
		require.NoError(t, txErr)
		plainRef.commitOrdered(t, i, samplePlainPayload(i), rep.step)
	}

	// Repeated reads of the direct bucket are stable.
	var plainSeqReads []uint64
	var plainKeys [][]byte
	readErr := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(samplePlainBucket))
		if b == nil {
			return errors.New("plain bucket missing")
		}
		for read := 0; read < 5; read++ {
			plainSeqReads = append(plainSeqReads, b.Sequence())
		}
		return b.ForEach(func(key, value []byte) error {
			plainKeys = append(plainKeys, append([]byte(nil), key...))
			return nil
		})
	})
	require.NoError(t, readErr)
	for _, got := range plainSeqReads {
		if got != 3 {
			rep.fail("direct Sequence() repeated read=%d want 3", got)
		}
	}
	if len(plainKeys) != 3 {
		rep.fail("direct ForEach saw %d keys want 3", len(plainKeys))
	}
	if !sort.SliceIsSorted(plainKeys, func(i, j int) bool { return bytes.Compare(plainKeys[i], plainKeys[j]) < 0 }) {
		rep.fail("direct keys are not in sequence order")
	}

	// Direct-entry failure: read next seq (tentative 4), write the tentative
	// record, then deliberately fail. The managed Update must roll both back.
	directTentative := uint64(0)
	directFailErr := db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(samplePlainBucket))
		seq, nextErr := b.NextSequence()
		if nextErr != nil {
			return nextErr
		}
		directTentative = seq
		if putErr := b.Put(bolt.SequenceKey(seq), []byte("plain-tentative-uncommitted")); putErr != nil {
			return putErr
		}
		return errSampleDeliberate
	})
	if !errors.Is(directFailErr, errSampleDeliberate) {
		rep.fail("direct failing tx returned %v, want wrapped/identical sample failure", directFailErr)
	}
	if directTentative != 4 {
		rep.fail("direct failing attempt observed tentative seq=%d want 4", directTentative)
	}
	if directSeq, seqErr := directBucketSequence(db, samplePlainBucket); seqErr != nil || directSeq != 3 {
		rep.fail("after direct rollback Sequence=%d err=%v, want 3", directSeq, seqErr)
	}
	if v, getErr := directBucketGet(db, samplePlainBucket, 4); getErr != nil || v != nil {
		rep.fail("tentative direct key 4 visible after rollback (v=%q err=%v)", v, getErr)
	}

	// Retry the direct path: number 4 is reused, not skipped.
	retryDirectErr := db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(samplePlainBucket))
		seq, nextErr := b.NextSequence()
		if nextErr != nil {
			return nextErr
		}
		if seq != 4 {
			return fmt.Errorf("direct retry allocated %d want 4", seq)
		}
		return b.Put(bolt.SequenceKey(seq), samplePlainPayload(seq))
	})
	require.NoError(t, retryDirectErr)
	plainRef.commitOrdered(t, 4, samplePlainPayload(4), rep.step)
	reconcileRawBucket(t, rep, db, samplePlainBucket, plainRef, "after S2")
	rep.pass("raw Sequence/NextSequence/Put compatible; failing direct tx rolled back seq 4; retry reused 4")

	// ------------------------------------------------------------------ S3
	rep.step = "S3_LEDGER_ROLLBACK_RETRY"
	before := auditRef.committedCount()
	if before != successCount {
		rep.fail("audit reference count before S3=%d want %d", before, successCount)
	}

	// Failure A: the ledger transaction has already read the next sequence
	// (6) when the business step deliberately fails.
	ledgerTentative := uint64(0)
	failedSeq, failErr := ledger.Append(func(seq uint64) ([]byte, error) {
		ledgerTentative = seq
		return nil, errSampleDeliberate
	})
	if !errors.Is(failErr, errSampleDeliberate) {
		rep.fail("ledger Append returned %v, want the injected business error", failErr)
	}
	if failedSeq != 0 {
		rep.fail("Append returned seq=%d on failure; want 0 so callers cannot publish a number", failedSeq)
	}
	if ledgerTentative != before+1 {
		rep.fail("failed ledger attempt read tentative seq=%d want %d", ledgerTentative, before+1)
	}
	reconcileAuditSnapshot(t, rep, ledger, auditRef, "after failed attempt A")
	if directSeq, seqErr := directBucketSequence(db, sampleAuditBucket); seqErr != nil || directSeq != before {
		rep.fail("raw audit Sequence after failure A=%d err=%v want %d", directSeq, seqErr, before)
	}
	if v, getErr := ledger.Get(before + 1); getErr != nil || v != nil {
		rep.fail("empty number %d published after failure A (v=%q err=%v)", before+1, v, getErr)
	}

	// Retry from the complete old generation: the same number 6 must be used.
	retrySeq, appendErr := ledger.Append(func(seq uint64) ([]byte, error) {
		return samplePayload(seq), nil
	})
	require.NoError(t, appendErr)
	if retrySeq != before+1 {
		rep.fail("retry after failure allocated seq=%d want %d (hole)", retrySeq, before+1)
	}
	auditRef.commitOrdered(t, retrySeq, samplePayload(retrySeq), rep.step)

	// Failure B and retry again prove repeated failures never accumulate
	// occupied numbers.
	_, failErr = ledger.Append(func(seq uint64) ([]byte, error) {
		return nil, errSampleDeliberate
	})
	if !errors.Is(failErr, errSampleDeliberate) {
		rep.fail("second injected failure returned %v", failErr)
	}
	retrySeq, appendErr = ledger.Append(func(seq uint64) ([]byte, error) {
		return samplePayload(seq), nil
	})
	require.NoError(t, appendErr)
	wantSeq := before + 2 // one failed+retried pair consumed only the committed 6
	if retrySeq != wantSeq {
		rep.fail("second retry allocated seq=%d want %d", retrySeq, wantSeq)
	}
	auditRef.commitOrdered(t, retrySeq, samplePayload(retrySeq), rep.step)
	reconcileAuditSnapshot(t, rep, ledger, auditRef, "after S3")
	checkSampleConsistency(t, db, rep.step)
	rep.pass(fmt.Sprintf("two injected failures consumed no numbers; retries resumed at %d then %d; audit contiguous 1..%d",
		before+1, wantSeq, auditRef.committedCount()))

	// ------------------------------------------------------------------ S4
	rep.step = "S4_CONCURRENT_ALLOCATION"
	auditBase := auditRef.committedCount()
	concurrentTotal := sampleConcurrentWriters * sampleConcurrentPerWriter
	var (
		wg        sync.WaitGroup
		resultsMu sync.Mutex
		results   []concurrentAlloc
		errsMu    sync.Mutex
		allocErrs []error
	)
	for w := 0; w < sampleConcurrentWriters; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < sampleConcurrentPerWriter; j++ {
				seq, appendErr := ledger.Append(func(seq uint64) ([]byte, error) {
					return samplePayload(seq), nil
				})
				if appendErr != nil {
					errsMu.Lock()
					allocErrs = append(allocErrs, appendErr)
					errsMu.Unlock()
					return
				}
				resultsMu.Lock()
				results = append(results, concurrentAlloc{seq: seq, payload: samplePayload(seq)})
				resultsMu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(allocErrs) != 0 {
		rep.fail("concurrent ledger allocations produced %d errors: %v", len(allocErrs), allocErrs[0])
	}
	if len(results) != concurrentTotal {
		rep.fail("concurrent ledger results=%d want %d", len(results), concurrentTotal)
	}
	concurrentSeqs := make([]uint64, 0, concurrentTotal)
	for _, result := range results {
		if !bytes.Equal(result.payload, samplePayload(result.seq)) {
			rep.fail("concurrent payload for seq %d does not match deterministic payload", result.seq)
		}
		if err := auditRef.commitConcurrent(result.seq, result.payload); err != nil {
			rep.fail("%v", err)
		}
		concurrentSeqs = append(concurrentSeqs, result.seq)
	}
	assertExactRange(t, rep, concurrentSeqs, auditBase+1, auditBase+uint64(concurrentTotal), "concurrent ledger")
	reconcileAuditSnapshot(t, rep, ledger, auditRef, "after S4 ledger concurrency")

	// Same concurrency against the ordinary direct entry point on the plain
	// bucket, to prove the compatibility path stays gap-free under contention.
	plainBase := plainRef.committedCount()
	plainTotal := samplePlainConcurrentWriters * samplePlainConcurrentPer
	var plainWG sync.WaitGroup
	var plainMu sync.Mutex
	plainSeqs := make([]uint64, 0, plainTotal)
	var plainErrsMu sync.Mutex
	var plainErrs []error
	for w := 0; w < samplePlainConcurrentWriters; w++ {
		plainWG.Add(1)
		go func() {
			defer plainWG.Done()
			for j := 0; j < samplePlainConcurrentPer; j++ {
				var seq uint64
				txErr := db.Update(func(tx *bolt.Tx) error {
					b := tx.Bucket([]byte(samplePlainBucket))
					if b == nil {
						return errors.New("plain bucket missing during concurrency")
					}
					next, nextErr := b.NextSequence()
					if nextErr != nil {
						return nextErr
					}
					seq = next
					return b.Put(bolt.SequenceKey(seq), samplePlainPayload(seq))
				})
				if txErr != nil {
					plainErrsMu.Lock()
					plainErrs = append(plainErrs, txErr)
					plainErrsMu.Unlock()
					return
				}
				plainMu.Lock()
				plainSeqs = append(plainSeqs, seq)
				_ = plainRef.commitConcurrent(seq, samplePlainPayload(seq))
				plainMu.Unlock()
			}
		}()
	}
	plainWG.Wait()
	if len(plainErrs) != 0 {
		rep.fail("concurrent direct allocations produced %d errors: %v", len(plainErrs), plainErrs[0])
	}
	assertExactRange(t, rep, plainSeqs, plainBase+1, plainBase+uint64(plainTotal), "concurrent direct entry")
	reconcileRawBucket(t, rep, db, samplePlainBucket, plainRef, "after S4 direct concurrency")
	checkSampleConsistency(t, db, rep.step)
	rep.pass(fmt.Sprintf("ledger: %d parallel allocations cover exactly %d..%d; direct: %d cover exactly %d..%d; all records match",
		concurrentTotal, auditBase+1, auditBase+uint64(concurrentTotal),
		plainTotal, plainBase+1, plainBase+uint64(plainTotal)))

	// ------------------------------------------------------------------ S5
	rep.step = "S5_CLOSE_REOPEN"
	checkSampleConsistency(t, db, rep.step+" pre-close")
	require.NoError(t, db.Close())

	// First reopen: both the sequence counters and every record must survive
	// and match the independent ledgers.
	reopened, openErr := bolt.Open(dbPath, 0o600, nil)
	require.NoError(t, openErr)
	db = reopened // cleanup closes the current handle
	ledgerReopened, err := bolt.NewSequenceLedger(db, []byte(sampleAuditBucket))
	require.NoError(t, err)
	reconcileAuditSnapshot(t, rep, ledgerReopened, auditRef, "after first reopen")
	reconcileRawBucket(t, rep, db, samplePlainBucket, plainRef, "after first reopen")

	// New commits after reopen continue from the persisted complete generation.
	postSeq, appendErr := ledgerReopened.AppendValue(samplePayload(auditRef.committedCount() + 1))
	require.NoError(t, appendErr)
	wantPost := auditRef.committedCount() + 1
	if postSeq != wantPost {
		rep.fail("post-reopen ledger seq=%d want %d", postSeq, wantPost)
	}
	auditRef.commitOrdered(t, postSeq, samplePayload(postSeq), rep.step)

	postPlain := plainRef.committedCount() + 1
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(samplePlainBucket))
		seq, nextErr := b.NextSequence()
		if nextErr != nil {
			return nextErr
		}
		if seq != postPlain {
			return fmt.Errorf("post-reopen plain seq=%d want %d", seq, postPlain)
		}
		return b.Put(bolt.SequenceKey(seq), samplePlainPayload(seq))
	}))
	plainRef.commitOrdered(t, postPlain, samplePlainPayload(postPlain), rep.step)

	// Second close/reopen proves the continuation itself is durable.
	require.NoError(t, db.Close())
	reopened2, openErr := bolt.Open(dbPath, 0o600, nil)
	require.NoError(t, openErr)
	db = reopened2
	ledgerFinal, err := bolt.NewSequenceLedger(db, []byte(sampleAuditBucket))
	require.NoError(t, err)
	reconcileAuditSnapshot(t, rep, ledgerFinal, auditRef, "after second reopen")
	reconcileRawBucket(t, rep, db, samplePlainBucket, plainRef, "after second reopen")
	checkSampleConsistency(t, db, rep.step)

	// The writable reopen handle must be closed before opening a read-only
	// handle on the same file. bbolt takes an advisory flock with non-blocking
	// retries; the exclusive lock still held by this process would make the
	// read-only open retry forever. The read-only open below doubles as the
	// reader-path persistence check.
	require.NoError(t, db.Close())

	roDB, openErr := bolt.Open(dbPath, 0o400, &bolt.Options{ReadOnly: true})
	require.NoError(t, openErr)
	defer func() { _ = roDB.Close() }()
	roLedger, err := bolt.NewSequenceLedger(roDB, []byte(sampleAuditBucket))
	require.NoError(t, err)
	roSnap, err := roLedger.Snapshot()
	require.NoError(t, err)
	wantAuditSeq, wantAudit := auditRef.snapshot()
	if roSnap.Sequence != wantAuditSeq || len(roSnap.Records) != len(wantAudit) {
		rep.fail("read-only reopen snapshot seq=%d records=%d want seq=%d records=%d",
			roSnap.Sequence, len(roSnap.Records), wantAuditSeq, len(wantAudit))
	}
	rep.pass(fmt.Sprintf("two close/reopen cycles and one read-only open match the independent ledgers; post-reopen continuation used %d and %d",
		postSeq, postPlain))

	// ------------------------------------------------------------------ S6
	rep.step = "S6_REPEATED_READ_STABILITY"
	// All stability reads go through the read-only handle, the typical audit
	// reader path. Many repeated Sequence reads and a full ordered scan inside
	// one view must be byte-identical every time.
	var firstScan []bolt.SequenceRecord
	readErr = roDB.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(sampleRoBucketCheck))
		if b == nil {
			return errors.New("audit bucket missing in stability read")
		}
		for read := 0; read < sampleRepeatedReads; read++ {
			if got := b.Sequence(); got != wantAuditSeq {
				return fmt.Errorf("repeated Sequence read %d = %d want %d", read, got, wantAuditSeq)
			}
		}
		return b.ForEach(func(key, value []byte) error {
			seq, decodeErr := bolt.SequenceFromKey(key)
			if decodeErr != nil {
				return decodeErr
			}
			firstScan = append(firstScan, bolt.SequenceRecord{Seq: seq, Value: append([]byte(nil), value...)})
			return nil
		})
	})
	require.NoError(t, readErr)
	for read := 1; read < sampleRepeatedReads; read++ {
		var scan []bolt.SequenceRecord
		viewErr := roDB.View(func(tx *bolt.Tx) error {
			b := tx.Bucket([]byte(sampleRoBucketCheck))
			return b.ForEach(func(key, value []byte) error {
				seq, _ := bolt.SequenceFromKey(key)
				scan = append(scan, bolt.SequenceRecord{Seq: seq, Value: append([]byte(nil), value...)})
				return nil
			})
		})
		require.NoError(t, viewErr)
		if !equalRecords(firstScan, scan) {
			rep.fail("full scan changed on repeated read %d", read)
		}
	}

	// Point reads across separate transactions and repeated snapshots are
	// stable for boundary and middle numbers.
	stabilitySeqs := []uint64{1, 2, auditBase, auditBase + 1, wantAuditSeq - 1, wantAuditSeq}
	for _, seq := range stabilitySeqs {
		wantPayload := samplePayload(seq)
		var previous []byte
		for read := 0; read < sampleRepeatedReads; read++ {
			payload, getErr := roLedger.Get(seq)
			require.NoError(t, getErr)
			if !bytes.Equal(payload, wantPayload) {
				rep.fail("stable Get(%d) mismatch on read %d", seq, read)
			}
			if previous != nil && !bytes.Equal(previous, payload) {
				rep.fail("Get(%d) returned changing bytes across reads", seq)
			}
			previous = payload
		}
	}
	var previousSnapshot *bolt.SequenceLedgerSnapshot
	for read := 0; read < 5; read++ {
		snap, snapErr := roLedger.Snapshot()
		require.NoError(t, snapErr)
		if previousSnapshot != nil && !equalSnapshots(previousSnapshot, &snap) {
			rep.fail("Snapshot changed across repeated call %d", read)
		}
		s := snap
		previousSnapshot = &s
	}
	checkSampleConsistency(t, roDB, rep.step)
	rep.pass(fmt.Sprintf("%d repeated Sequence reads, %d repeated full scans, %d point reads and 5 snapshots all stable",
		sampleRepeatedReads, sampleRepeatedReads, sampleRepeatedReads*len(stabilitySeqs)))

	t.Logf("[SEQ-FIXED-SAMPLE] round=%02d ROUND_STATUS=COMPLETE audit_records=%d plain_records=%d db=%s",
		round, auditRef.committedCount(), plainRef.committedCount(), dbPath)
}

type concurrentAlloc struct {
	seq     uint64
	payload []byte
}

// reconcileAuditSnapshot compares a ledger Snapshot with the independent audit
// ledger and asserts the exact one-to-one mapping for numbers 1..N.
func reconcileAuditSnapshot(t *testing.T, rep *sampleReporter, l *bolt.SequenceLedger, ref *independentLedger, phase string) {
	t.Helper()
	snap, err := l.Snapshot()
	if err != nil {
		rep.fail("%s: Snapshot failed: %v", phase, err)
	}
	wantSeq, wantRecords := ref.snapshot()
	if snap.Sequence != wantSeq {
		rep.fail("%s: ledger Sequence=%d but independent ledger next-1=%d", phase, snap.Sequence, wantSeq)
	}
	if uint64(len(snap.Records)) != wantSeq {
		rep.fail("%s: visible records=%d but sequence generation=%d", phase, len(snap.Records), wantSeq)
	}
	seen := make(map[uint64][]byte, len(snap.Records))
	for _, rec := range snap.Records {
		if _, dup := seen[rec.Seq]; dup {
			rep.fail("%s: duplicate visible record for seq %d", phase, rec.Seq)
		}
		seen[rec.Seq] = rec.Value
	}
	for seq := uint64(1); seq <= wantSeq; seq++ {
		got, ok := seen[seq]
		if !ok {
			rep.fail("%s: missing visible record for sequence %d (audit hole)", phase, seq)
		}
		want, ok := wantRecords[seq]
		if !ok {
			rep.fail("%s: independent ledger has no model for seq %d", phase, seq)
		}
		if !bytes.Equal(got, want) {
			rep.fail("%s: payload mismatch for seq %d", phase, seq)
		}
	}
	for seq := range seen {
		if seq > wantSeq {
			rep.fail("%s: visible record for seq %d above committed generation %d", phase, seq, wantSeq)
		}
	}
	rep.pass(fmt.Sprintf("%s: ledger snapshot matches independent ledger (generation=%d, records=%d, one-to-one)",
		phase, wantSeq, len(seen)))
}

// reconcileRawBucket reconciles a bucket accessed through the ordinary
// Bucket.Sequence/ForEach entry points against an independent ledger.
func reconcileRawBucket(t *testing.T, rep *sampleReporter, db *bolt.DB, bucketName string, ref *independentLedger, phase string) {
	t.Helper()
	var sequence uint64
	visible := make(map[uint64][]byte)
	err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(bucketName))
		if b == nil {
			return errors.New("bucket " + bucketName + " missing")
		}
		sequence = b.Sequence()
		return b.ForEach(func(key, value []byte) error {
			seq, decodeErr := bolt.SequenceFromKey(key)
			if decodeErr != nil {
				return decodeErr
			}
			visible[seq] = append([]byte(nil), value...)
			return nil
		})
	})
	if err != nil {
		rep.fail("%s: raw scan failed: %v", phase, err)
	}
	wantSeq, wantRecords := ref.snapshot()
	if sequence != wantSeq {
		rep.fail("%s: raw Sequence=%d want %d", phase, sequence, wantSeq)
	}
	if uint64(len(visible)) != wantSeq {
		rep.fail("%s: raw visible records=%d want %d", phase, len(visible), wantSeq)
	}
	for seq := uint64(1); seq <= wantSeq; seq++ {
		got, ok := visible[seq]
		if !ok {
			rep.fail("%s: raw bucket missing seq %d (hole)", phase, seq)
		}
		if !bytes.Equal(got, wantRecords[seq]) {
			rep.fail("%s: raw payload mismatch at seq %d", phase, seq)
		}
	}
	rep.pass(fmt.Sprintf("%s: raw Sequence/ForEach matches independent ledger (generation=%d, records=%d)",
		phase, wantSeq, len(visible)))
}

func directBucketSequence(db *bolt.DB, name string) (uint64, error) {
	var seq uint64
	err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(name))
		if b == nil {
			return errors.New("bucket missing")
		}
		seq = b.Sequence()
		return nil
	})
	return seq, err
}

func directBucketGet(db *bolt.DB, name string, seq uint64) ([]byte, error) {
	var value []byte
	err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(name))
		if b == nil {
			return errors.New("bucket missing")
		}
		v := b.Get(bolt.SequenceKey(seq))
		if v != nil {
			value = append([]byte(nil), v...)
		}
		return nil
	})
	return value, err
}

// assertExactRange verifies that seqs is a permutation of [lo, hi] with no
// duplicates.
func assertExactRange(t *testing.T, rep *sampleReporter, seqs []uint64, lo, hi uint64, label string) {
	t.Helper()
	if hi < lo || uint64(len(seqs)) != hi-lo+1 {
		rep.fail("%s: collected %d sequences for range [%d,%d]", label, len(seqs), lo, hi)
	}
	seen := make(map[uint64]struct{}, len(seqs))
	for _, seq := range seqs {
		if seq < lo || seq > hi {
			rep.fail("%s: allocated seq %d outside expected range [%d,%d]", label, seq, lo, hi)
		}
		if _, dup := seen[seq]; dup {
			rep.fail("%s: duplicate allocated seq %d", label, seq)
		}
		seen[seq] = struct{}{}
	}
	for seq := lo; seq <= hi; seq++ {
		if _, ok := seen[seq]; !ok {
			rep.fail("%s: range [%d,%d] has hole at seq %d", label, lo, hi, seq)
		}
	}
	rep.pass(fmt.Sprintf("%s: %d allocations form the exact contiguous range [%d,%d]", label, len(seqs), lo, hi))
}

func checkSampleConsistency(t *testing.T, db *bolt.DB, step string) {
	t.Helper()
	err := db.View(func(tx *bolt.Tx) error {
		var problems []error
		for problem := range tx.Check() {
			problems = append(problems, problem)
			if len(problems) >= 10 {
				break
			}
		}
		if len(problems) > 0 {
			return fmt.Errorf("Tx.Check found %d problem(s), first: %w", len(problems), problems[0])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("[SEQ-FIXED-SAMPLE] FIXED_SAMPLE_STATUS=FAILED STEP=%s: database consistency check: %v", step, err)
	}
}

func equalRecords(a, b []bolt.SequenceRecord) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Seq != b[i].Seq || !bytes.Equal(a[i].Value, b[i].Value) {
			return false
		}
	}
	return true
}

func equalSnapshots(a, b *bolt.SequenceLedgerSnapshot) bool {
	if a.Sequence != b.Sequence || len(a.Records) != len(b.Records) {
		return false
	}
	return equalRecords(a.Records, b.Records)
}
