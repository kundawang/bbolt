package bbolt

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"time"
	"unsafe"

	berrors "go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/common"
)

// This file implements atomic, restartable nested-tree migration (also used
// for online bucket renames and cross-parent moves).
//
// # Protocol
//
// A migration copies the complete nested tree identified by MigrationRequest
// into a hidden staging bucket that lives next to the final destination.
// The copy is streamed in bounded batches: each batch is committed in its own
// read/write transaction together with a persistent checkpoint that records
// the depth-first traversal position (one cursor position per active bucket
// frame). Because the copied data and the checkpoint are committed atomically
// in the same transaction, a crash or cancellation can never leave a
// checkpoint that points past data which is not durable.
//
// While copying, the original tree at SrcPath/SrcName is never touched and the
// published destination DstPath/DstName does not exist yet (the copy is hidden
// under a reserved staging key). After the whole tree has been copied and
// verified, the cutover runs in a single transaction:
//
//   - the old source tree is deleted and its pages released to the freelist;
//   - the staging reference is renamed to DstName (the copied root page and
//     its sequence header are carried over unchanged);
//   - the checkpoint record is removed.
//
// The cutover is the only step that changes the published namespace, and
// bbolt's atomic commit makes it all-or-nothing. A crash before the cutover
// leaves the complete old tree plus a durable staging copy and checkpoint;
// calling Run (or Resume) with the same MigrationRequest continues from the
// checkpoint and performs the cutover. A crash during the cutover is resolved
// the same way because the cutover transaction is atomic.
//
// The engine never materializes the whole subtree in memory: only one batch of
// entries and the active DFS cursor stack are resident, which keeps the extra
// peak memory proportional to BatchSize rather than to the tree size.

const (
	// defaultMigrationBatchSize is the default number of tree entries
	// (key/value pairs and nested-bucket headers) copied per transaction.
	defaultMigrationBatchSize = 2048

	// migrationCheckpointVersion is the on-disk checkpoint format version.
	migrationCheckpointVersion = 1

	// defaultMigrationCheckpointBucket is the reserved top-level bucket that
	// holds migration checkpoint records. Its NUL prefix keeps it clear of
	// ordinary user-chosen bucket names in practice.
	defaultMigrationCheckpointBucket = "\x00bbolt.migration.checkpoints"

	// migrationStagingPrefix prefixes the reserved staging bucket name inside
	// the destination parent.
	migrationStagingPrefix = "\x00bbolt.migration.staging."
)

// MigrationPhase describes the durable phase of a migration.
type MigrationPhase string

const (
	// MigrationPhaseCopying means the staged copy is in progress and the
	// checkpoint carries the active traversal stack.
	MigrationPhaseCopying MigrationPhase = "copying"

	// MigrationPhaseCopied means the full tree has been copied into staging
	// and the migration is ready for the atomic cutover.
	MigrationPhaseCopied MigrationPhase = "copied"
)

// MigrationRequest identifies the nested bucket tree to migrate.
//
// Paths are chains of bucket names starting at the database root. An empty
// path means the root bucket. SrcName is the key of the bucket to migrate;
// DstName is the key under which the migrated tree is published. Using the
// same name with different paths performs a cross-parent move; using different
// names with the same path performs an in-place rename.
type MigrationRequest struct {
	// SrcPath is the parent bucket chain of the source bucket.
	SrcPath [][]byte
	// SrcName is the name of the source bucket inside SrcPath.
	SrcName []byte

	// DstPath is the parent bucket chain where the migrated tree is
	// published. Missing chain buckets are created automatically.
	DstPath [][]byte
	// DstName is the name of the migrated bucket inside DstPath.
	DstName []byte
}

// MigrationOptions configures a Migration.
type MigrationOptions struct {
	// ID uniquely identifies the migration and its persistent checkpoint.
	// When empty, a stable ID is derived from the MigrationRequest, so
	// repeating the same call after cancellation or a crash resumes the
	// same migration. Set an explicit ID when several migrations with identical
	// requests may coexist.
	ID string

	// BatchSize is the maximum number of tree entries copied and checkpointed
	// per transaction. Values <= 0 use the default (2048). Smaller batches
	// bound memory and cancellation latency; larger batches reduce commit
	// overhead.
	BatchSize int

	// CheckpointBucket is the top-level bucket used to store checkpoint
	// records. When nil, defaultMigrationCheckpointBucket is used.
	CheckpointBucket []byte

	// Progress, when non-nil, is called after every durable batch commit.
	// It may be used for observability or to cancel the migration by
	// cancelling the context passed to Run. It must not retain the
	// MigrationProgress slices beyond the call.
	Progress func(MigrationProgress)

	// SkipVerify disables the full recursive equality check between the
	// source tree and the staged copy before cutover. The check is enabled by
	// default and costs one extra read-only traversal.
	SkipVerify bool
}

// MigrationProgress is a snapshot of migration progress after a batch.
type MigrationProgress struct {
	// ID is the migration identifier.
	ID string
	// Phase is the checkpoint phase after the committed batch.
	Phase MigrationPhase
	// Batch is the 1-based number of committed batches for this Run.
	Batch int
	// EntriesCopied is the cumulative number of copied key/value entries and
	// nested-bucket headers across the whole migration (including resumed
	// batches).
	EntriesCopied int64
	// BucketsCopied is the cumulative number of nested buckets created in the
	// staged tree.
	BucketsCopied int64
	// Elapsed is the wall time spent in the current Run so far.
	Elapsed time.Duration
}

// MigrationResult is returned by a successful Migration.Run.
type MigrationResult struct {
	// ID is the migration identifier.
	ID string
	// EntriesCopied is the total number of copied entries.
	EntriesCopied int64
	// BucketsCopied is the total number of nested buckets in the migrated tree.
	BucketsCopied int64
	// Batches is the number of batch transactions committed during this Run.
	Batches int
	// Duration is the wall time of this Run (including verification and
	// cutover), excluding caller-side database setup.
	Duration time.Duration
	// Resumed is true when Run continued from a persistent checkpoint.
	Resumed bool
}

// MigrationCheckpoint is the durable, inspectable state of a migration.
// It is persisted as a JSON record inside the checkpoint bucket.
type MigrationCheckpoint struct {
	// Version is the checkpoint format version.
	Version int `json:"version"`
	// ID is the migration identifier.
	ID string `json:"id"`
	// Phase is the current migration phase.
	Phase MigrationPhase `json:"phase"`

	SrcPath [][]byte `json:"srcPath,omitempty"`
	SrcName []byte   `json:"srcName"`
	DstPath [][]byte `json:"dstPath,omitempty"`
	DstName []byte   `json:"dstName"`

	// StagingName is the reserved key of the hidden staging bucket inside
	// the destination parent.
	StagingName []byte `json:"stagingName"`

	// Frames is the depth-first traversal stack at the last committed batch
	// boundary. Each frame records the relative path of a bucket from the
	// migrated root and the last entry key processed in that bucket.
	Frames []MigrationFrame `json:"frames,omitempty"`

	EntriesCopied int64     `json:"entriesCopied"`
	BucketsCopied int64     `json:"bucketsCopied"`
	CreatedAt     time.Time `json:"createdAt"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

// MigrationFrame is one resumable depth-first traversal frame.
type MigrationFrame struct {
	// Path is the chain of child-bucket names from the migrated root to the
	// frame's bucket. Empty for the migrated root itself.
	Path [][]byte `json:"path"`
	// LastKey is the last entry key already processed in this bucket. The
	// cursor resumes at the entry immediately after it.
	LastKey []byte `json:"lastKey,omitempty"`
}

// Migration is a handle to one resumable nested-tree migration.
//
// A Migration is safe for sequential use; concurrent Run/Abort calls on the
// same handle are serialized. The same migration ID must not be driven by two
// Migration handles concurrently.
type Migration struct {
	db   *DB
	req  MigrationRequest
	opts MigrationOptions
	id   string

	mu sync.Mutex
}

// MigrateNestedTree runs (or resumes) the nested-tree migration described by
// req with the given options. It is a convenience wrapper around
// DB.NewMigration followed by Migration.Run.
//
// The call is blocking and may be canceled through ctx at batch boundaries;
// on cancellation it returns an error wrapping errors.ErrMigrationCanceled
// and leaves the complete source tree plus a persistent checkpoint and the
// staged copy in place. Calling MigrateNestedTree again with the same request
// (and an empty or matching Options.ID) resumes from that checkpoint.
func (db *DB) MigrateNestedTree(ctx context.Context, req MigrationRequest, opts *MigrationOptions) (*MigrationResult, error) {
	m, err := db.NewMigration(req, opts)
	if err != nil {
		return nil, err
	}
	return m.Run(ctx)
}

// NewMigration creates a Migration handle for req. The request byte slices are
// copied so later caller mutation cannot affect the migration.
func (db *DB) NewMigration(req MigrationRequest, opts *MigrationOptions) (*Migration, error) {
	if db == nil {
		return nil, berrors.ErrDatabaseNotOpen
	}
	if len(req.SrcName) == 0 {
		return nil, berrors.ErrBucketNameRequired
	}
	if len(req.DstName) == 0 {
		return nil, berrors.ErrBucketNameRequired
	}
	for i, p := range req.SrcPath {
		if len(p) == 0 {
			return nil, fmt.Errorf("migration source path segment %d is empty", i)
		}
	}
	for i, p := range req.DstPath {
		if len(p) == 0 {
			return nil, fmt.Errorf("migration destination path segment %d is empty", i)
		}
	}

	cpOpts := MigrationOptions{}
	if opts != nil {
		cpOpts = *opts
	}
	cpOpts.CheckpointBucket = cloneBytes(cpOpts.CheckpointBucket)

	id := cpOpts.ID
	if id == "" {
		id = deriveMigrationID(req)
	}

	m := &Migration{
		db:   db,
		req:  cloneRequest(req),
		opts: cpOpts,
		id:   id,
	}
	return m, nil
}

// ID returns the durable migration identifier.
func (m *Migration) ID() string { return m.id }

// checkpointBucketName returns the configured checkpoint bucket name.
func (m *Migration) checkpointBucketName() []byte {
	if len(m.opts.CheckpointBucket) != 0 {
		return m.opts.CheckpointBucket
	}
	return []byte(defaultMigrationCheckpointBucket)
}

// stagingName returns the reserved staging bucket name for this migration.
func (m *Migration) stagingName() []byte {
	return []byte(migrationStagingPrefix + m.id)
}

func (m *Migration) batchSize() int {
	if m.opts.BatchSize > 0 {
		return m.opts.BatchSize
	}
	return defaultMigrationBatchSize
}

// Run executes the migration from the beginning or resumes it from the
// persistent checkpoint. It returns the final result after the atomic
// cutover has committed.
func (m *Migration) Run(ctx context.Context) (*MigrationResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	start := time.Now()
	cp, err := m.loadCheckpoint()
	if err != nil {
		return nil, err
	}
	resumed := cp != nil
	if cp == nil {
		cp = m.newCheckpoint()
	} else if err := cp.validate(m.req, m.id); err != nil {
		return nil, err
	}

	batches := 0
	for cp.Phase == MigrationPhaseCopying {
		if err := ctx.Err(); err != nil {
			return nil, m.canceledError(batches, err)
		}
		if err := m.copyBatch(ctx, cp); err != nil {
			return nil, err
		}
		batches++
		if m.opts.Progress != nil {
			m.opts.Progress(MigrationProgress{
				ID:            m.id,
				Phase:         cp.Phase,
				Batch:         batches,
				EntriesCopied: cp.EntriesCopied,
				BucketsCopied: cp.BucketsCopied,
				Elapsed:       time.Since(start),
			})
		}
	}

	if cp.Phase != MigrationPhaseCopied {
		return nil, fmt.Errorf("migration %s reached unexpected phase %q", m.id, cp.Phase)
	}

	if !m.opts.SkipVerify {
		if err := m.verifyCopy(cp); err != nil {
			return nil, fmt.Errorf("migration %s verification failed: %w", m.id, err)
		}
	}

	if err := m.cutover(cp); err != nil {
		return nil, err
	}

	return &MigrationResult{
		ID:            m.id,
		EntriesCopied: cp.EntriesCopied,
		BucketsCopied: cp.BucketsCopied,
		Batches:       batches,
		Duration:      time.Since(start),
		Resumed:       resumed,
	}, nil
}

// Abort discards the staged copy and the checkpoint, leaving the original
// source tree untouched. It is the explicit rollback path for a canceled
// migration that the caller does not intend to resume. After Abort, Run with
// the same request starts a fresh migration.
func (m *Migration) Abort(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.db.Update(func(wtx *Tx) error {
		cp, err := loadCheckpointInTx(wtx, m.checkpointBucketName(), m.id)
		if err != nil {
			return err
		}
		if cp == nil {
			return nil
		}

		dstParent, err := resolvePathBucket(wtx, cp.DstPath)
		if err != nil {
			return err
		}
		if staging := dstParent.Bucket(cp.StagingName); staging != nil {
			if err := dstParent.DeleteBucket(cloneBytes(cp.StagingName)); err != nil {
				return fmt.Errorf("discard staged tree: %w", err)
			}
		}
		return deleteCheckpointRecord(wtx, m.checkpointBucketName(), cp.ID)
	})
}

// Checkpoint returns a decoded copy of the durable checkpoint, or nil if no
// checkpoint exists for this migration.
func (m *Migration) Checkpoint() (*MigrationCheckpoint, error) {
	return m.loadCheckpoint()
}

func (m *Migration) loadCheckpoint() (*MigrationCheckpoint, error) {
	var cp *MigrationCheckpoint
	err := m.db.View(func(tx *Tx) error {
		loaded, err := loadCheckpointInTx(tx, m.checkpointBucketName(), m.id)
		if err != nil {
			return err
		}
		cp = loaded
		return nil
	})
	if err != nil {
		return nil, err
	}
	return cp, nil
}

func (m *Migration) newCheckpoint() *MigrationCheckpoint {
	now := time.Now().UTC()
	return &MigrationCheckpoint{
		Version:     migrationCheckpointVersion,
		ID:          m.id,
		Phase:       MigrationPhaseCopying,
		SrcPath:     clonePath(m.req.SrcPath),
		SrcName:     cloneBytes(m.req.SrcName),
		DstPath:     clonePath(m.req.DstPath),
		DstName:     cloneBytes(m.req.DstName),
		StagingName: m.stagingName(),
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

func (m *Migration) canceledError(batches int, cause error) error {
	return fmt.Errorf("%w: migration %s stopped after %d batch(es): %w",
		berrors.ErrMigrationCanceled, m.id, batches, cause)
}

// copyBatch copies up to BatchSize entries while advancing the DFS traversal
// stack. The copied entries and the updated checkpoint are committed in the
// same transaction.
func (m *Migration) copyBatch(ctx context.Context, cp *MigrationCheckpoint) error {
	budget := m.batchSize()
	var batchEntries, batchBuckets int64

	fresh := cp.Phase == MigrationPhaseCopying &&
		cp.EntriesCopied == 0 && cp.BucketsCopied == 0 && len(cp.Frames) == 0

	err := m.db.Update(func(wtx *Tx) error {
		cpRoot, err := wtx.CreateBucketIfNotExists(m.checkpointBucketName())
		if err != nil {
			return err
		}

		srcParent, err := resolvePathBucket(wtx, cp.SrcPath)
		if err != nil {
			return fmt.Errorf("resolve source path: %w", err)
		}
		srcRoot, err := requireBucket(srcParent, cp.SrcName)
		if err != nil {
			return err
		}

		var dstParent *Bucket
		var stack []*migFrame

		if fresh {
			// Reject a no-op same-location migration before creating anything.
			if pathsEqual(cp.SrcPath, cp.DstPath) && bytes.Equal(cp.SrcName, cp.DstName) {
				return berrors.ErrSameBuckets
			}

			// Create the destination parent chain as needed.
			if err := ensurePathBuckets(wtx, cp.DstPath); err != nil {
				return fmt.Errorf("create destination path: %w", err)
			}
			dstParent, err = resolvePathBucket(wtx, cp.DstPath)
			if err != nil {
				return fmt.Errorf("resolve destination path: %w", err)
			}

			// Reject cycles using the same containment rule as MoveBucket,
			// including inline descendant buckets. The staging bucket is
			// created inside DstPath, so a destination inside the source
			// subtree would make the copy traverse its own staging tree.
			if bucketContainsBucket(srcRoot, dstParent) {
				return berrors.ErrCyclicBucketMove
			}

			// The published destination name must be free.
			if flags, found := entryFlags(dstParent, cp.DstName); found {
				if flags&common.BucketLeafFlag != 0 {
					return berrors.ErrBucketExists
				}
				return berrors.ErrIncompatibleValue
			}

			staging, err := dstParent.CreateBucket(cloneBytes(cp.StagingName))
			if err != nil {
				return fmt.Errorf("create staging bucket: %w", err)
			}
			// Preserve the moved root's sequence (the only user-visible
			// bucket header metadata).
			if err := staging.SetSequence(srcRoot.Sequence()); err != nil {
				return err
			}
			stack = []*migFrame{newMigFrame(nil, srcRoot, staging, nil)}
		} else {
			dstParent, err = resolvePathBucket(wtx, cp.DstPath)
			if err != nil {
				return fmt.Errorf("resolve destination path: %w", err)
			}
			staging := dstParent.Bucket(cp.StagingName)
			if staging == nil {
				return fmt.Errorf("%w: staging bucket %q is missing",
					berrors.ErrMigrationCheckpoint, cp.StagingName)
			}
			stack, err = rebuildFrameStack(cp, srcRoot, staging)
			if err != nil {
				return err
			}
		}

		// Depth-first streaming copy. Frames are rebuilt per batch from the
		// checkpoint; cursors are repositioned with the persisted LastKey.
		for batchEntries < int64(budget) {
			if err := ctx.Err(); err != nil {
				// Stop at this chunk boundary; the entries already copied in
				// this transaction and the stack below are committed together.
				break
			}
			if len(stack) == 0 {
				cp.Phase = MigrationPhaseCopied
				break
			}

			f := stack[len(stack)-1]
			if !f.has {
				stack = stack[:len(stack)-1]
				continue
			}

			k, v, flags := f.k, f.v, f.flags
			f.lastKey = cloneBytes(k)
			f.advance()
			batchEntries++

			if flags&common.BucketLeafFlag != 0 {
				childSrc := f.src.Bucket(k)
				if childSrc == nil {
					return fmt.Errorf("source bucket %q disappeared during migration", k)
				}
				childDst, err := f.dst.CreateBucketIfNotExists(k)
				if err != nil {
					return err
				}
				if err := childDst.SetSequence(childSrc.Sequence()); err != nil {
					return err
				}
				batchBuckets++

				rel := make([][]byte, 0, len(f.rel)+1)
				rel = append(rel, f.rel...)
				rel = append(rel, cloneBytes(k))
				stack = append(stack, newMigFrame(rel, childSrc, childDst, nil))
			} else {
				if err := f.dst.Put(k, v); err != nil {
					return err
				}
			}
		}

		cp.Frames = make([]MigrationFrame, 0, len(stack))
		for _, f := range stack {
			cp.Frames = append(cp.Frames, MigrationFrame{
				Path:    clonePath(f.rel),
				LastKey: cloneBytes(f.lastKey),
			})
		}
		cp.EntriesCopied += batchEntries
		cp.BucketsCopied += batchBuckets
		cp.UpdatedAt = time.Now().UTC()

		data, err := json.Marshal(cp)
		if err != nil {
			return fmt.Errorf("encode checkpoint: %w", err)
		}
		if err := cpRoot.Put([]byte(cp.ID), data); err != nil {
			return fmt.Errorf("persist checkpoint: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return nil
}

// verifyCopy performs a full recursive comparison of the source tree and the
// staged copy: bucket sequences, key order, flags, values and hierarchy.
func (m *Migration) verifyCopy(cp *MigrationCheckpoint) error {
	return m.db.View(func(tx *Tx) error {
		srcParent, err := resolvePathBucket(tx, cp.SrcPath)
		if err != nil {
			return err
		}
		srcRoot := srcParent.Bucket(cp.SrcName)
		if srcRoot == nil {
			return fmt.Errorf("%w: source bucket %q missing during verification",
				berrors.ErrMigrationCheckpoint, cp.SrcName)
		}
		dstParent, err := resolvePathBucket(tx, cp.DstPath)
		if err != nil {
			return err
		}
		staging := dstParent.Bucket(cp.StagingName)
		if staging == nil {
			return fmt.Errorf("%w: staging bucket %q missing during verification",
				berrors.ErrMigrationCheckpoint, cp.StagingName)
		}
		return compareBucketTrees(srcRoot, staging)
	})
}

// cutover atomically publishes the staged tree at DstName, removes the old
// source tree and its pages, and deletes the checkpoint record.
func (m *Migration) cutover(cp *MigrationCheckpoint) error {
	return m.db.Update(func(wtx *Tx) error {
		srcParent, err := resolvePathBucket(wtx, cp.SrcPath)
		if err != nil {
			return fmt.Errorf("cutover resolve source: %w", err)
		}
		dstParent, err := resolvePathBucket(wtx, cp.DstPath)
		if err != nil {
			return fmt.Errorf("cutover resolve destination: %w", err)
		}

		// Re-validate the source reference is still a bucket.
		if flags, found := entryFlags(srcParent, cp.SrcName); !found || flags&common.BucketLeafFlag == 0 {
			if !found {
				return berrors.ErrBucketNotFound
			}
			return berrors.ErrIncompatibleValue
		}

		// The final destination name must still be free.
		if flags, found := entryFlags(dstParent, cp.DstName); found {
			if flags&common.BucketLeafFlag != 0 {
				return berrors.ErrBucketExists
			}
			return berrors.ErrIncompatibleValue
		}

		staging := dstParent.Bucket(cp.StagingName)
		if staging == nil {
			return fmt.Errorf("%w: staging bucket %q missing at cutover",
				berrors.ErrMigrationCheckpoint, cp.StagingName)
		}

		// Carry the staging leaf's complete value into the published entry.
		// For page-backed buckets the value is just the 16-byte InBucket
		// header; for inline buckets it also contains the embedded inline
		// page, which must be preserved verbatim. Copy the committed leaf
		// value and refresh its header from the opened staging bucket so any
		// in-transaction header state is carried as well (mirrors
		// Bucket.MoveBucket).
		c := dstParent.Cursor()
		sk, sv, sflags := c.seek(cp.StagingName)
		if !bytes.Equal(sk, cp.StagingName) || sflags&common.BucketLeafFlag == 0 {
			return fmt.Errorf("%w: staging reference %q is not a bucket",
				berrors.ErrMigrationCheckpoint, cp.StagingName)
		}
		publishedValue := cloneBytes(sv)
		*(*common.InBucket)(unsafe.Pointer(&publishedValue[0])) = *staging.InBucket

		// Remove the old source tree recursively and release its pages. This
		// must happen while SrcName still points at the old tree; in the
		// same-parent rename case it also ensures the later publish at
		// DstName cannot delete the new tree.
		if err := srcParent.DeleteBucket(cloneBytes(cp.SrcName)); err != nil {
			return fmt.Errorf("remove source tree at cutover: %w", err)
		}

		// Remove the staging reference without freeing its pages: those pages
		// (or the inline payload) become the published tree.
		if err := removeBucketReference(dstParent, cp.StagingName); err != nil {
			return fmt.Errorf("detach staging reference: %w", err)
		}

		// Publish the copied tree under the final name.
		if err := putBucketLeafValue(dstParent, cp.DstName, publishedValue); err != nil {
			return fmt.Errorf("publish migrated tree: %w", err)
		}
		// The direct node manipulation above bypasses the bucket cache; drop
		// any cached staging instance so commit spilling cannot revisit it.
		delete(dstParent.buckets, string(cp.StagingName))

		// The migration is complete; remove its checkpoint record and the
		// reserved checkpoint bucket when it is empty.
		if err := deleteCheckpointRecord(wtx, m.checkpointBucketName(), cp.ID); err != nil {
			return fmt.Errorf("remove checkpoint: %w", err)
		}
		return nil
	})
}

// migFrame is one traversal frame bound to a single batch transaction.
type migFrame struct {
	rel     [][]byte
	src     *Bucket
	dst     *Bucket
	c       *Cursor
	k, v    []byte
	flags   uint32
	has     bool
	lastKey []byte
}

func newMigFrame(rel [][]byte, src, dst *Bucket, lastKey []byte) *migFrame {
	f := &migFrame{
		rel:     rel,
		src:     src,
		dst:     dst,
		lastKey: cloneBytes(lastKey),
		c:       src.Cursor(),
	}
	if lastKey == nil {
		f.k, f.v, f.flags = f.c.first()
	} else {
		k, v, flags := f.c.seek(lastKey)
		if bytes.Equal(k, lastKey) {
			f.k, f.v, f.flags = f.c.next()
		} else {
			f.k, f.v, f.flags = k, v, flags
		}
	}
	f.has = f.k != nil
	return f
}

func (f *migFrame) advance() {
	f.k, f.v, f.flags = f.c.next()
	f.has = f.k != nil
}

func rebuildFrameStack(cp *MigrationCheckpoint, srcRoot, staging *Bucket) ([]*migFrame, error) {
	stack := make([]*migFrame, 0, len(cp.Frames))
	for _, fr := range cp.Frames {
		srcB, dstB := srcRoot, staging
		for _, seg := range fr.Path {
			srcB = srcB.Bucket(seg)
			if srcB == nil {
				return nil, fmt.Errorf("%w: source frame path %x is missing",
					berrors.ErrMigrationCheckpoint, seg)
			}
			dstB = dstB.Bucket(seg)
			if dstB == nil {
				return nil, fmt.Errorf("%w: staged frame path %x is missing",
					berrors.ErrMigrationCheckpoint, seg)
			}
		}
		var last []byte
		if len(fr.LastKey) != 0 {
			last = fr.LastKey
		}
		stack = append(stack, newMigFrame(clonePath(fr.Path), srcB, dstB, last))
	}
	return stack, nil
}

func loadCheckpointInTx(tx *Tx, bucketName []byte, id string) (*MigrationCheckpoint, error) {
	cpRoot := tx.Bucket(bucketName)
	if cpRoot == nil {
		return nil, nil
	}
	raw := cpRoot.Get([]byte(id))
	if raw == nil {
		return nil, nil
	}
	cp := &MigrationCheckpoint{}
	if err := json.Unmarshal(raw, cp); err != nil {
		return nil, fmt.Errorf("%w: decode record %q: %v", berrors.ErrMigrationCheckpoint, id, err)
	}
	if cp.Version != migrationCheckpointVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", berrors.ErrMigrationCheckpoint, cp.Version)
	}
	return cp, nil
}

func deleteCheckpointRecord(wtx *Tx, bucketName []byte, id string) error {
	cpRoot := wtx.Bucket(bucketName)
	if cpRoot == nil {
		return nil
	}
	if err := cpRoot.Delete([]byte(id)); err != nil {
		return err
	}
	// Remove the reserved root bucket once no records remain.
	c := cpRoot.Cursor()
	k, _, _ := c.first()
	if k == nil {
		return wtx.DeleteBucket(cloneBytes(bucketName))
	}
	return nil
}

// resolvePathBucket walks a bucket chain from the transaction root. An empty
// path returns the root bucket.
func resolvePathBucket(tx *Tx, path [][]byte) (*Bucket, error) {
	b := tx.root
	for i, name := range path {
		if len(name) == 0 {
			return nil, fmt.Errorf("path segment %d is empty", i)
		}
		child := b.Bucket(name)
		if child == nil {
			if flags, found := entryFlags(b, name); found && flags&common.BucketLeafFlag == 0 {
				return nil, fmt.Errorf("%w: path segment %q is a key/value pair",
					berrors.ErrIncompatibleValue, name)
			}
			return nil, fmt.Errorf("%w: path segment %q", berrors.ErrBucketNotFound, name)
		}
		b = child
	}
	return b, nil
}

func ensurePathBuckets(tx *Tx, path [][]byte) error {
	b := tx.root
	for _, name := range path {
		child, err := b.CreateBucketIfNotExists(name)
		if err != nil {
			return err
		}
		b = child
	}
	return nil
}

// requireBucket returns the bucket at key in b, distinguishing a missing key
// from a key that holds a plain value.
func requireBucket(b *Bucket, key []byte) (*Bucket, error) {
	flags, found := entryFlags(b, key)
	if !found {
		return nil, berrors.ErrBucketNotFound
	}
	if flags&common.BucketLeafFlag == 0 {
		return nil, berrors.ErrIncompatibleValue
	}
	child := b.Bucket(key)
	if child == nil {
		return nil, berrors.ErrBucketNotFound
	}
	return child, nil
}

// entryFlags returns the leaf flags for key and whether the key exists.
func entryFlags(b *Bucket, key []byte) (uint32, bool) {
	c := b.Cursor()
	k, _, flags := c.seek(key)
	if bytes.Equal(k, key) {
		return flags, true
	}
	return 0, false
}

// removeBucketReference deletes the leaf entry that references a bucket
// without releasing the bucket's pages.
func removeBucketReference(b *Bucket, key []byte) error {
	c := b.Cursor()
	k, _, flags := c.seek(key)
	if !bytes.Equal(k, key) {
		return berrors.ErrBucketNotFound
	}
	if flags&common.BucketLeafFlag == 0 {
		return berrors.ErrIncompatibleValue
	}
	delete(b.buckets, string(key))
	c.node().del(key)
	return nil
}

// putBucketLeafValue inserts a bucket leaf entry at key using the supplied
// complete leaf value (an InBucket header followed by an optional inline
// page). The value is owned by the caller and copied into the node inode key
// path as needed by node.put semantics.
func putBucketLeafValue(b *Bucket, key []byte, value []byte) error {
	c := b.Cursor()
	k, _, flags := c.seek(key)
	if bytes.Equal(k, key) {
		if flags&common.BucketLeafFlag != 0 {
			return berrors.ErrBucketExists
		}
		return berrors.ErrIncompatibleValue
	}
	newKey := cloneBytes(key)
	c.node().put(newKey, newKey, value, 0, common.BucketLeafFlag)
	return nil
}

// compareBucketTrees recursively asserts that two bucket trees are identical
// in sequence, lexicographic key order, entry flags, values and hierarchy.
func compareBucketTrees(a, b *Bucket) error {
	if a.Sequence() != b.Sequence() {
		return fmt.Errorf("bucket sequence mismatch: %d != %d", a.Sequence(), b.Sequence())
	}

	ca, cb := a.Cursor(), b.Cursor()
	ak, av, af := ca.first()
	bk, bv, bf := cb.first()
	for {
		if ak == nil && bk == nil {
			return nil
		}
		if !bytes.Equal(ak, bk) || af != bf {
			return fmt.Errorf("tree order/key mismatch: %q vs %q (flags %d/%d)", ak, bk, af, bf)
		}
		if af&common.BucketLeafFlag != 0 {
			childA := a.Bucket(ak)
			childB := b.Bucket(bk)
			if childA == nil || childB == nil {
				return fmt.Errorf("nested bucket %q missing", ak)
			}
			if err := compareBucketTrees(childA, childB); err != nil {
				return err
			}
		} else if !bytes.Equal(av, bv) {
			return fmt.Errorf("value mismatch at key %q", ak)
		}
		ak, av, af = ca.next()
		bk, bv, bf = cb.next()
	}
}

func (cp *MigrationCheckpoint) validate(req MigrationRequest, id string) error {
	if cp.ID != id {
		return fmt.Errorf("%w: checkpoint id %q does not match %q",
			berrors.ErrMigrationCheckpoint, cp.ID, id)
	}
	if cp.Version != migrationCheckpointVersion {
		return fmt.Errorf("%w: unsupported version %d", berrors.ErrMigrationCheckpoint, cp.Version)
	}
	if !pathsEqual(cp.SrcPath, req.SrcPath) || !bytes.Equal(cp.SrcName, req.SrcName) ||
		!pathsEqual(cp.DstPath, req.DstPath) || !bytes.Equal(cp.DstName, req.DstName) {
		return fmt.Errorf("%w: checkpoint request does not match the requested migration",
			berrors.ErrMigrationCheckpoint)
	}
	switch cp.Phase {
	case MigrationPhaseCopying, MigrationPhaseCopied:
	default:
		return fmt.Errorf("%w: unknown phase %q", berrors.ErrMigrationCheckpoint, cp.Phase)
	}
	return nil
}

func pathsEqual(a, b [][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func cloneRequest(req MigrationRequest) MigrationRequest {
	return MigrationRequest{
		SrcPath: clonePath(req.SrcPath),
		SrcName: cloneBytes(req.SrcName),
		DstPath: clonePath(req.DstPath),
		DstName: cloneBytes(req.DstName),
	}
}

func clonePath(p [][]byte) [][]byte {
	if p == nil {
		return nil
	}
	out := make([][]byte, len(p))
	for i, seg := range p {
		out[i] = cloneBytes(seg)
	}
	return out
}

// deriveMigrationID builds a stable, collision-resistant ID from the fully
// qualified source and destination locations.
func deriveMigrationID(req MigrationRequest) string {
	h := sha256.New()
	var l [8]byte
	writeEncodedPath := func(p [][]byte, name []byte) {
		for _, seg := range p {
			binary.BigEndian.PutUint64(l[:], uint64(len(seg)))
			h.Write(l[:])
			h.Write(seg)
		}
		binary.BigEndian.PutUint64(l[:], uint64(len(name)))
		h.Write(l[:])
		h.Write(name)
	}
	writeEncodedPath(req.SrcPath, req.SrcName)
	writeEncodedPath(req.DstPath, req.DstName)
	sum := h.Sum(nil)
	return "mig-" + hex.EncodeToString(sum[:12])
}
