// Package atomicbucket provides a fixed-sample verifier for atomic nested
// bucket creation.
//
// The verifier is deliberately self-contained: every invocation opens a brand
// new database, builds the same fixed sample from scratch, and emits one
// locatable lifecycle event per phase (running/completed/stopped/failed). It
// never reads or writes any state between invocations, so repeated runs cannot
// depend on caches, call ordering, or leftovers from a previous request.
package atomicbucket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
)

// Lifecycle statuses emitted by the verifier. They are stable strings so that
// external tooling can locate and classify the final state.
const (
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusStopped   = "stopped"
	StatusFailed    = "failed"
)

// Fixed sample names. They are constants on purpose: the same sample must be
// exercised on every invocation, including repeated runs.
const (
	// ParentBucket is the top-level bucket of the tree under test.
	ParentBucket = "widgets"
	// ChildBucket is the single nested bucket of the successful tree.
	ChildBucket = "gadgets"
	// LeafKey is a plain key/value pair written next to the child bucket.
	LeafKey = "leaf"
	// LeafValue is the value stored under LeafKey.
	LeafValue = "v1"

	// DuplicateBucket already exists before the failing attempt and makes a
	// strict CreateBucketPath fail with ErrBucketExists.
	DuplicateBucket = "widgets"
	// BlockingKey is a plain key that blocks bucket creation and makes the
	// attempt fail with ErrIncompatibleValue.
	BlockingKey = "blocker"

	// ControlBucket and ControlKey prove that unrelated data committed before
	// a failed attempt survives the rollback untouched.
	ControlBucket = "control"
	ControlKey    = "anchor"
	ControlValue  = "kept"

	// InjectedFailure is returned on purpose from inside a write transaction
	// to simulate a failure after some buckets have been materialized.
	InjectedFailure = "injected failure: abort nested creation"
)

// samplePath is the full path of the tree under test.
var samplePath = [][]byte{[]byte(ParentBucket), []byte(ChildBucket)}

// ErrInvariantViolated is returned when an acceptance invariant does not hold.
var ErrInvariantViolated = errors.New("atomic bucket invariant violated")

// Event is a single, locatable lifecycle/status record.
type Event struct {
	Time   time.Time `json:"time"`
	RunID  string    `json:"run_id"`
	Phase  string    `json:"phase"`
	Status string    `json:"status"`
	Detail string    `json:"detail,omitempty"`
}

func (e Event) String() string {
	line, _ := json.Marshal(e)
	return string(line)
}

// Config controls a verifier run.
type Config struct {
	// RunID identifies the run in every emitted event. A fresh ID is
	// generated when it is empty.
	RunID string
	// Path is the database file. A fresh temp file is used when empty.
	Path string
	// Repeat is how many times the complete fixed sample is replayed inside
	// the run. Every replay uses its own database.
	Repeat int
	// ReaderIterations is the number of observations the concurrent reader
	// performs while a writer is committing the tree.
	ReaderIterations int
}

// Report is the structured result of a verifier run.
type Report struct {
	RunID        string   `json:"run_id"`
	DatabasePath string   `json:"database_path"`
	Replays      int      `json:"replays"`
	Phases       []string `json:"phases"`
}

// Verifier runs the fixed sample against an on-disk bbolt database.
type Verifier struct {
	cfg    Config
	out    io.Writer
	mu     sync.Mutex
	phases []string
	runID  string
}

// New builds a Verifier writing lifecycle events to out.
func New(cfg Config, out io.Writer) *Verifier {
	if out == nil {
		out = io.Discard
	}
	if cfg.Repeat < 1 {
		cfg.Repeat = 1
	}
	if cfg.ReaderIterations < 1 {
		cfg.ReaderIterations = 200
	}
	runID := cfg.RunID
	if runID == "" {
		runID = fmt.Sprintf("run-%d", time.Now().UnixNano())
	}
	return &Verifier{cfg: cfg, out: out, runID: runID}
}

func (v *Verifier) emit(phase, status, detail string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if status == StatusRunning {
		v.phases = append(v.phases, phase)
	}
	_, _ = io.WriteString(v.out, Event{
		Time:   time.Now().UTC(),
		RunID:  v.runID,
		Phase:  phase,
		Status: status,
		Detail: detail,
	}.String()+"\n")
}

func (v *Verifier) fail(phase string, err error) error {
	v.emit(phase, StatusFailed, err.Error())
	return fmt.Errorf("%w: phase %q: %v", ErrInvariantViolated, phase, err)
}

// Run executes the full fixed sample. It returns a stopped/failed event and a
// non-nil error on any invariant violation, and a completed event plus the
// report on success.
func (v *Verifier) Run(ctx context.Context) (*Report, error) {
	v.emit("verifier", StatusRunning, "start")
	report := &Report{RunID: v.runID, Replays: v.cfg.Repeat}

	// Files the verifier created itself are removed after use, including on
	// stop or failure, so runs can never depend on leftovers from a previous
	// request. An explicitly configured path is kept for post-mortem
	// inspection.
	var tempFiles []string
	defer func() {
		for _, f := range tempFiles {
			_ = os.Remove(f)
		}
	}()

	for i := 0; i < v.cfg.Repeat; i++ {
		select {
		case <-ctx.Done():
			v.emit("verifier", StatusStopped, ctx.Err().Error())
			return report, ctx.Err()
		default:
		}

		path := v.cfg.Path
		if path == "" {
			path = filepath.Join(os.TempDir(), fmt.Sprintf("atomicbucket-%s-replay%d.db", v.runID, i))
			tempFiles = append(tempFiles, path)
		} else if v.cfg.Repeat > 1 {
			ext := filepath.Ext(path)
			path = strings.TrimSuffix(path, ext) + fmt.Sprintf("-replay%d%s", i, ext)
		}
		// Every replay starts from an absent file: no residue can be reused.
		_ = os.Remove(path)

		if err := func() error {
			db, err := v.runReplay(ctx, path, i)
			if db != nil {
				_ = db.Close()
			}
			return err
		}(); err != nil {
			return report, err
		}
		if i == 0 {
			report.DatabasePath = path
		}
	}

	report.Phases = append(report.Phases, v.phases...)
	v.emit("verifier", StatusCompleted, fmt.Sprintf("replays=%d", v.cfg.Repeat))
	return report, nil
}

func (v *Verifier) runReplay(ctx context.Context, path string, replay int) (db *bolt.DB, err error) {
	phaseBase := fmt.Sprintf("replay%d", replay)

	db, err = bolt.Open(path, 0600, bolt.DefaultOptions)
	if err != nil {
		return nil, v.fail(phaseBase+"/open", err)
	}

	// Baseline: only the control bucket exists. The tree under test must be
	// absent before and after every failing attempt.
	if err = seedBaseline(db); err != nil {
		return db, v.fail(phaseBase+"/seed-baseline", err)
	}
	before, err := snapshot(db)
	if err != nil {
		return db, v.fail(phaseBase+"/snapshot-before", err)
	}
	if err = assertAbsent(before, ParentBucket); err != nil {
		return db, v.fail(phaseBase+"/precondition", err)
	}

	// 1. Cross-transaction baseline: demonstrates the partial-tree leak that
	// the single-transaction API fixes.
	v.emit(phaseBase+"/naive-leak", StatusRunning, "cross-transaction baseline expected to leak")
	leak, err := demonstrateNaiveLeak(db)
	if err != nil {
		return db, v.fail(phaseBase+"/naive-leak", err)
	}
	if !leak {
		return db, v.fail(phaseBase+"/naive-leak", errors.New("expected the cross-transaction baseline to leak a partial bucket, it did not"))
	}
	v.emit(phaseBase+"/naive-leak", StatusCompleted, "partial parent bucket persisted by cross-transaction baseline")

	// The naive leak mutates the DB, so restore the pristine baseline before
	// exercising the atomic API. resetDatabase closes the old handle.
	db, err = resetDatabase(db, path)
	if err != nil {
		return nil, v.fail(phaseBase+"/reset", err)
	}
	if err = seedBaseline(db); err != nil {
		return db, v.fail(phaseBase+"/reseed-baseline", err)
	}
	before, err = snapshot(db)
	if err != nil {
		return db, v.fail(phaseBase+"/snapshot-before-atomic", err)
	}

	// 2. Duplicate name: strict creation against an existing bucket fails and
	// changes nothing.
	if err = v.phaseDuplicateName(db, before, phaseBase); err != nil {
		return db, err
	}

	// 3. Key conflict: a plain key blocks bucket creation; full rollback.
	if err = v.phaseKeyConflict(db, before, phaseBase); err != nil {
		return db, err
	}

	// 4. Injected failure: materialize part of the path, then return an error
	// from inside the same transaction. Everything must roll back.
	if err = v.phaseInjectedFailure(db, before, phaseBase); err != nil {
		return db, err
	}

	// 5. Retry after corrected input: exactly one complete new tree appears.
	if err = v.phaseRetrySuccess(db, before, phaseBase); err != nil {
		return db, err
	}

	// 6. Concurrent readers never observe a half-built layer.
	if err = v.phaseConcurrentReaders(ctx, db, phaseBase); err != nil {
		return db, err
	}
	// 7. Compatibility of ordinary CreateBucket/DeleteBucket/View.
	if err = v.phaseCompatibility(db, phaseBase); err != nil {
		return db, err
	}

	// 8. Durability across reopen and an idempotent re-run.
	db, err = v.phasePersistenceAndIdempotency(db, path, phaseBase)
	if err != nil {
		return db, err
	}

	v.emit(phaseBase, StatusCompleted, "all fixed-sample checks passed")
	return db, nil
}

// seedBaseline writes the control bucket that must survive every rollback.
func seedBaseline(db *bolt.DB) error {
	return db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte(ControlBucket))
		if err != nil {
			return err
		}
		return b.Put([]byte(ControlKey), []byte(ControlValue))
	})
}

// demonstrateNaiveLeak recreates the reported bug pattern: each bucket level is
// created in its own transaction, so a failure on the second level leaves the
// committed parent behind. It returns true when the leak is observed.
func demonstrateNaiveLeak(db *bolt.DB) (bool, error) {
	// First transaction: parent is created and committed.
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte(ParentBucket))
		return err
	}); err != nil {
		return false, err
	}

	// Second transaction: simulates a follow-up failure before the child is
	// created. The parent is already durable at this point.
	wantErr := errors.New(InjectedFailure)
	if err := db.Update(func(tx *bolt.Tx) error {
		parent := tx.Bucket([]byte(ParentBucket))
		if parent == nil {
			return errors.New("parent bucket unexpectedly missing inside second transaction")
		}
		return wantErr
	}); !errors.Is(err, wantErr) {
		return false, fmt.Errorf("expected injected error, got: %v", err)
	}

	snap, err := snapshot(db)
	if err != nil {
		return false, err
	}
	// The parent survived even though the logical nested creation failed:
	// this is the half-tree leak that breaks retries with ErrBucketExists.
	if _, ok := snap[NormalizePath(ParentBucket)]; !ok {
		return false, nil
	}
	if _, ok := snap[NormalizePath(ParentBucket, ChildBucket)]; ok {
		return false, errors.New("child bucket should not exist in the naive-leak scenario")
	}
	return true, nil
}

func (v *Verifier) phaseDuplicateName(db *bolt.DB, before map[string]map[string]string, base string) error {
	phase := base + "/duplicate-name"
	v.emit(phase, StatusRunning, "strict path creation against an existing final bucket")

	// Create the full sample path first so a strict re-run of the same path
	// collides on the final element.
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPathIfNotExists(samplePath)
		return err
	}); err != nil {
		return v.fail(phase, err)
	}

	err := db.Update(func(tx *bolt.Tx) error {
		_, perr := tx.CreateBucketPath(samplePath)
		return perr
	})
	if !errors.Is(err, berrors.ErrBucketExists) {
		return v.fail(phase, fmt.Errorf("expected ErrBucketExists, got: %v", err))
	}

	after, err := snapshot(db)
	if err != nil {
		return v.fail(phase, err)
	}
	// Remove the intentionally created tree so the DB matches the pristine
	// baseline; this mirrors a caller cleaning up before retry.
	if err = db.Update(func(tx *bolt.Tx) error {
		return tx.DeleteBucket([]byte(ParentBucket))
	}); err != nil {
		return v.fail(phase, err)
	}
	restored, err := snapshot(db)
	if err != nil {
		return v.fail(phase, err)
	}
	if err = assertSnapshotEqual(before, restored); err != nil {
		return v.fail(phase, fmt.Errorf("tree changed beyond the duplicate tree: %w", err))
	}
	if err = assertControlIntact(after); err != nil {
		return v.fail(phase, err)
	}
	v.emit(phase, StatusCompleted, "ErrBucketExists and baseline restored")
	return nil
}

func (v *Verifier) phaseKeyConflict(db *bolt.DB, before map[string]map[string]string, base string) error {
	phase := base + "/key-conflict"
	v.emit(phase, StatusRunning, "plain key blocks nested bucket creation")

	err := db.Update(func(tx *bolt.Tx) error {
		// A plain key inside a bucket occupies the child bucket name.
		holder, perr := tx.CreateBucket([]byte("holder"))
		if perr != nil {
			return perr
		}
		if perr = holder.Put([]byte(BlockingKey), []byte("plain")); perr != nil {
			return perr
		}
		_, perr = holder.CreateBucketPath([][]byte{[]byte(BlockingKey), []byte(ChildBucket)})
		return perr
	})
	if !errors.Is(err, berrors.ErrIncompatibleValue) {
		return v.fail(phase, fmt.Errorf("expected ErrIncompatibleValue, got: %v", err))
	}

	after, err := snapshot(db)
	if err != nil {
		return v.fail(phase, err)
	}
	if err = assertSnapshotEqual(before, after); err != nil {
		return v.fail(phase, fmt.Errorf("key-conflict attempt published changes: %w", err))
	}
	v.emit(phase, StatusCompleted, "ErrIncompatibleValue and full rollback")
	return nil
}

func (v *Verifier) phaseInjectedFailure(db *bolt.DB, before map[string]map[string]string, base string) error {
	phase := base + "/injected-failure"
	v.emit(phase, StatusRunning, "abort after materializing part of the path")

	wantErr := errors.New(InjectedFailure)
	err := db.Update(func(tx *bolt.Tx) error {
		child, perr := tx.CreateBucketPath(samplePath)
		if perr != nil {
			return perr
		}
		// The tree is materialized in this transaction but not committed yet.
		// A plain write inside the same transaction proves key writes roll
		// back together with the buckets.
		if perr = child.Put([]byte(LeafKey), []byte(LeafValue)); perr != nil {
			return perr
		}
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		return v.fail(phase, fmt.Errorf("expected injected error, got: %v", err))
	}

	after, err := snapshot(db)
	if err != nil {
		return v.fail(phase, err)
	}
	if err = assertSnapshotEqual(before, after); err != nil {
		return v.fail(phase, fmt.Errorf("injected failure left a partial tree: %w", err))
	}
	if err = assertAbsent(after, ParentBucket); err != nil {
		return v.fail(phase, err)
	}
	v.emit(phase, StatusCompleted, "buckets and keys rolled back together")
	return nil
}

func (v *Verifier) phaseRetrySuccess(db *bolt.DB, before map[string]map[string]string, base string) error {
	phase := base + "/retry-success"
	v.emit(phase, StatusRunning, "corrected retry commits one complete tree")

	if err := db.Update(func(tx *bolt.Tx) error {
		child, perr := tx.CreateBucketPath(samplePath)
		if perr != nil {
			return perr
		}
		return child.Put([]byte(LeafKey), []byte(LeafValue))
	}); err != nil {
		return v.fail(phase, err)
	}

	after, err := snapshot(db)
	if err != nil {
		return v.fail(phase, err)
	}
	if err = assertTreeShape(after); err != nil {
		return v.fail(phase, err)
	}
	if err = assertControlIntact(after); err != nil {
		return v.fail(phase, err)
	}
	// Exactly one parent and one child: no leftovers from failed attempts.
	if countBucketPrefix(after, NormalizePath(ParentBucket)) != 2 {
		return v.fail(phase, fmt.Errorf("expected exactly 2 buckets under %q, snapshot=%s", ParentBucket, renderSnapshot(after)))
	}

	// Retrying the strict creation now fails cleanly without duplicating or
	// corrupting the committed tree.
	err = db.Update(func(tx *bolt.Tx) error {
		_, perr := tx.CreateBucketPath(samplePath)
		return perr
	})
	if !errors.Is(err, berrors.ErrBucketExists) {
		return v.fail(phase, fmt.Errorf("retry expected ErrBucketExists, got: %v", err))
	}
	afterRetry, err := snapshot(db)
	if err != nil {
		return v.fail(phase, err)
	}
	if err = assertSnapshotEqual(after, afterRetry); err != nil {
		return v.fail(phase, fmt.Errorf("failed strict retry mutated the tree: %w", err))
	}

	// The idempotent variant reuses the existing tree and is a no-op on disk.
	if err = db.Update(func(tx *bolt.Tx) error {
		_, perr := tx.CreateBucketPathIfNotExists(samplePath)
		return perr
	}); err != nil {
		return v.fail(phase, err)
	}
	afterIdempotent, err := snapshot(db)
	if err != nil {
		return v.fail(phase, err)
	}
	if err = assertSnapshotEqual(after, afterIdempotent); err != nil {
		return v.fail(phase, fmt.Errorf("idempotent retry changed the tree: %w", err))
	}
	v.emit(phase, StatusCompleted, "single complete tree, strict and idempotent retries safe")
	return nil
}

func (v *Verifier) phaseConcurrentReaders(ctx context.Context, db *bolt.DB, base string) error {
	phase := base + "/concurrent-readers"
	v.emit(phase, StatusRunning, "readers observe only the old or the complete tree")

	// Remove the committed tree and rebuild it while readers run so there is a
	// real old-tree -> new-tree transition to observe.
	if err := db.Update(func(tx *bolt.Tx) error {
		return tx.DeleteBucket([]byte(ParentBucket))
	}); err != nil {
		return v.fail(phase, err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var readerErr error
	var mu sync.Mutex
	var observations int

	reader := func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			viewErr := db.View(func(tx *bolt.Tx) error {
				parent := tx.Bucket([]byte(ParentBucket))
				if parent == nil {
					return nil // old tree: nothing published yet
				}
				// Parent exists: the child and the leaf must exist as well.
				// A half layer (parent without child) must never be visible.
				child := parent.Bucket([]byte(ChildBucket))
				if child == nil {
					return fmt.Errorf("%w: parent %q visible without child %q", ErrInvariantViolated, ParentBucket, ChildBucket)
				}
				if got := child.Get([]byte(LeafKey)); string(got) != LeafValue {
					return fmt.Errorf("%w: child visible but leaf has unexpected value %q", ErrInvariantViolated, string(got))
				}
				return nil
			})
			mu.Lock()
			observations++
			if viewErr != nil && readerErr == nil {
				readerErr = viewErr
			}
			mu.Unlock()
			if viewErr != nil {
				return
			}
		}
	}

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go reader()
	}

	// Alternate delete/create while readers run; each writer transition is
	// atomic and readers may only see the two fully consistent endpoints. The
	// loop ends on a creation so the complete tree is left in place for the
	// following phases.
	const transitions = 9
	for i := 0; i < transitions; i++ {
		select {
		case <-ctx.Done():
			close(stop)
			wg.Wait()
			v.emit(phase, StatusStopped, ctx.Err().Error())
			return ctx.Err()
		default:
		}
		if i%2 == 0 {
			if err := db.Update(func(tx *bolt.Tx) error {
				child, perr := tx.CreateBucketPathIfNotExists(samplePath)
				if perr != nil {
					return perr
				}
				return child.Put([]byte(LeafKey), []byte(LeafValue))
			}); err != nil {
				close(stop)
				wg.Wait()
				return v.fail(phase, err)
			}
			continue
		}
		if err := db.Update(func(tx *bolt.Tx) error {
			return tx.DeleteBucket([]byte(ParentBucket))
		}); err != nil {
			close(stop)
			wg.Wait()
			return v.fail(phase, err)
		}
	}
	close(stop)
	wg.Wait()

	if readerErr != nil {
		return v.fail(phase, readerErr)
	}
	if observations < v.cfg.ReaderIterations {
		return v.fail(phase, fmt.Errorf("too few reader observations: %d", observations))
	}

	// Leave the complete tree in place for the following phases.
	snap, err := snapshot(db)
	if err != nil {
		return v.fail(phase, err)
	}
	if err = assertTreeShape(snap); err != nil {
		return v.fail(phase, err)
	}
	v.emit(phase, StatusCompleted, fmt.Sprintf("%d consistent reader observations, no half layer", observations))
	return nil
}

func (v *Verifier) phaseCompatibility(db *bolt.DB, base string) error {
	phase := base + "/compatibility"
	v.emit(phase, StatusRunning, "ordinary CreateBucket, DeleteBucket and View")

	// View sees the already committed tree and must not mutate it.
	if err := db.View(func(tx *bolt.Tx) error {
		parent := tx.Bucket([]byte(ParentBucket))
		if parent == nil || parent.Bucket([]byte(ChildBucket)) == nil {
			return errors.New("View cannot see committed nested tree")
		}
		if got := parent.Bucket([]byte(ChildBucket)).Get([]byte(LeafKey)); string(got) != LeafValue {
			return fmt.Errorf("View saw unexpected leaf value %q", string(got))
		}
		return nil
	}); err != nil {
		return v.fail(phase, err)
	}

	// Ordinary CreateBucket and nested CreateBucket still work and still
	// return the classic sentinel errors.
	if err := db.Update(func(tx *bolt.Tx) error {
		extra, perr := tx.CreateBucket([]byte("extra"))
		if perr != nil {
			return perr
		}
		if _, perr = extra.CreateBucket([]byte("nested")); perr != nil {
			return perr
		}
		if _, perr = tx.CreateBucket([]byte("extra")); !errors.Is(perr, berrors.ErrBucketExists) {
			return fmt.Errorf("ordinary CreateBucket: expected ErrBucketExists, got %v", perr)
		}
		return nil
	}); err != nil {
		return v.fail(phase, err)
	}

	// Ordinary DeleteBucket removes the bucket and its children.
	if err := db.Update(func(tx *bolt.Tx) error {
		return tx.DeleteBucket([]byte("extra"))
	}); err != nil {
		return v.fail(phase, err)
	}
	snap, err := snapshot(db)
	if err != nil {
		return v.fail(phase, err)
	}
	if err = assertAbsent(snap, "extra"); err != nil {
		return v.fail(phase, err)
	}
	if err = assertTreeShape(snap); err != nil {
		return v.fail(phase, err)
	}
	v.emit(phase, StatusCompleted, "CreateBucket/DeleteBucket/View behave as before")
	return nil
}

func (v *Verifier) phasePersistenceAndIdempotency(db *bolt.DB, path, base string) (*bolt.DB, error) {
	phase := base + "/persistence"
	v.emit(phase, StatusRunning, "reopen and idempotent re-run on the same file")

	snap, err := snapshot(db)
	if err != nil {
		return db, v.fail(phase, err)
	}
	if err = assertTreeShape(snap); err != nil {
		return db, v.fail(phase, err)
	}
	if err = assertControlIntact(snap); err != nil {
		return db, v.fail(phase, err)
	}

	// Re-running the idempotent creation on the open DB must not add a second
	// tree.
	if err = db.Update(func(tx *bolt.Tx) error {
		_, perr := tx.CreateBucketPathIfNotExists(samplePath)
		return perr
	}); err != nil {
		return db, v.fail(phase, err)
	}
	snap2, err := snapshot(db)
	if err != nil {
		return db, v.fail(phase, err)
	}
	if err = assertSnapshotEqual(snap, snap2); err != nil {
		return db, v.fail(phase, fmt.Errorf("idempotent re-run changed the tree: %w", err))
	}

	// Close and reopen the file to prove the tree is durable on disk.
	if err = db.Close(); err != nil {
		return nil, v.fail(phase, err)
	}
	reopened, err := bolt.Open(path, 0600, bolt.DefaultOptions)
	if err != nil {
		return nil, v.fail(phase, err)
	}
	reopenedSnap, err := snapshot(reopened)
	if err != nil {
		_ = reopened.Close()
		return nil, v.fail(phase, err)
	}
	if err = assertSnapshotEqual(snap, reopenedSnap); err != nil {
		_ = reopened.Close()
		return nil, v.fail(phase, fmt.Errorf("tree not durable across reopen: %w", err))
	}
	v.emit(phase, StatusCompleted, "tree durable and stable across reopen")
	return reopened, nil
}

// resetDatabase closes and removes the database file, then reopens an empty
// one and returns the new handle. The caller must stop using the old handle.
func resetDatabase(db *bolt.DB, path string) (*bolt.DB, error) {
	if err := db.Close(); err != nil {
		return nil, err
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	return bolt.Open(path, 0600, bolt.DefaultOptions)
}

// --- snapshot helpers -------------------------------------------------------

// NormalizePath joins bucket path elements into a stable map key.
func NormalizePath(parts ...string) string {
	return strings.Join(parts, "/")
}

// snapshot returns a deterministic representation of the whole bucket tree:
// bucket path -> (plain key -> value). The control bucket is included so that
// survival of unrelated committed data can be asserted.
func snapshot(db *bolt.DB) (map[string]map[string]string, error) {
	result := make(map[string]map[string]string)
	err := db.View(func(tx *bolt.Tx) error {
		return tx.ForEach(func(name []byte, top *bolt.Bucket) error {
			return walkBucket(top, string(name), result)
		})
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func walkBucket(b *bolt.Bucket, prefix string, out map[string]map[string]string) error {
	items := make(map[string]string)
	out[prefix] = items
	return b.ForEach(func(k, v []byte) error {
		if child := b.Bucket(k); child != nil {
			return walkBucket(child, NormalizePath(prefix, string(k)), out)
		}
		items[string(k)] = string(v)
		return nil
	})
}

func assertSnapshotEqual(want, got map[string]map[string]string) error {
	if len(want) != len(got) {
		return fmt.Errorf("bucket count differs: want %d (%s), got %d (%s)", len(want), renderSnapshot(want), len(got), renderSnapshot(got))
	}
	for path, wantItems := range want {
		gotItems, ok := got[path]
		if !ok {
			return fmt.Errorf("bucket %q missing after operation", path)
		}
		if len(wantItems) != len(gotItems) {
			return fmt.Errorf("bucket %q key count differs: want %v, got %v", path, wantItems, gotItems)
		}
		for k, v := range wantItems {
			if gotItems[k] != v {
				return fmt.Errorf("bucket %q key %q differs: want %q, got %q", path, k, v, gotItems[k])
			}
		}
	}
	return nil
}

func assertAbsent(snap map[string]map[string]string, topBucket string) error {
	if _, ok := snap[topBucket]; ok {
		return fmt.Errorf("bucket %q unexpectedly present: %s", topBucket, renderSnapshot(snap))
	}
	return nil
}

func assertTreeShape(snap map[string]map[string]string) error {
	parent, ok := snap[ParentBucket]
	if !ok {
		return fmt.Errorf("parent bucket %q missing: %s", ParentBucket, renderSnapshot(snap))
	}
	childPath := NormalizePath(ParentBucket, ChildBucket)
	child, ok := snap[childPath]
	if !ok {
		return fmt.Errorf("child bucket %q missing: %s", childPath, renderSnapshot(snap))
	}
	if got := child[LeafKey]; got != LeafValue {
		return fmt.Errorf("leaf value mismatch: want %q, got %q", LeafValue, got)
	}
	if len(parent) != 0 {
		return fmt.Errorf("parent bucket should hold only the child bucket, got %v", parent)
	}
	return nil
}

func assertControlIntact(snap map[string]map[string]string) error {
	control, ok := snap[ControlBucket]
	if !ok {
		return fmt.Errorf("control bucket %q lost during rollback", ControlBucket)
	}
	if got := control[ControlKey]; got != ControlValue {
		return fmt.Errorf("control value lost: want %q, got %q", ControlValue, got)
	}
	return nil
}

func countBucketPrefix(snap map[string]map[string]string, prefix string) int {
	n := 0
	for path := range snap {
		if path == prefix || strings.HasPrefix(path, prefix+"/") {
			n++
		}
	}
	return n
}

func renderSnapshot(snap map[string]map[string]string) string {
	paths := make([]string, 0, len(snap))
	for path := range snap {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	parts := make([]string, 0, len(paths))
	for _, p := range paths {
		keys := make([]string, 0, len(snap[p]))
		for k := range snap[p] {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts = append(parts, fmt.Sprintf("%s%v", p, keys))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}
