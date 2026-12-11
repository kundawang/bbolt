package bbolt_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/btesting"
)

// migTreeSpec describes a deterministic nested tree used by the migration
// tests. The generator is fully sequential and deterministic so that a
// migrated tree can be compared against an independently built reference.
type migTreeSpec struct {
	Groups          int
	ShardsPerGroup  int
	KeysPerShard    int
	ValueSize       int
	RootSequence    uint64
	AddExtraEntries bool
}

// denseGateSpec is the fixed 90,000-entry high-density acceptance dataset:
// 12 groups * 10 shards * 750 key/value pairs = 90,000 leaf items, three
// bucket levels deep (root -> group -> shard). The value size may be
// overridden with BBOLT_MIG_GATE_VALUE_SIZE for heavier stress runs; the
// committed gate uses the default 128-byte values.
var denseGateSpec = func() migTreeSpec {
	spec := migTreeSpec{
		Groups:          12,
		ShardsPerGroup:  10,
		KeysPerShard:    750,
		ValueSize:       128,
		RootSequence:    4242,
		AddExtraEntries: true,
	}
	if v := os.Getenv("BBOLT_MIG_GATE_VALUE_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			spec.ValueSize = n
		}
	}
	return spec
}()

// crashSpec is a smaller tree used by the subprocess crash test.
var crashSpec = migTreeSpec{
	Groups:          4,
	ShardsPerGroup:  5,
	KeysPerShard:    200, // 4000 KV
	ValueSize:       64,
	RootSequence:    7,
	AddExtraEntries: true,
}

func crashMigrationRequest() bolt.MigrationRequest {
	return bolt.MigrationRequest{
		SrcPath: [][]byte{[]byte("src")},
		SrcName: []byte("tree"),
		DstPath: [][]byte{[]byte("dst")},
		DstName: []byte("tree"),
	}
}

// fillMigTree populates root with the deterministic nested tree. It returns
// the number of key/value pairs written.
func fillMigTree(t testing.TB, root *bolt.Bucket, spec migTreeSpec) int64 {
	t.Helper()

	require.NoError(t, root.SetSequence(spec.RootSequence))

	var idx uint64
	key := make([]byte, 8)
	val := make([]byte, spec.ValueSize)
	prefix := make([]byte, 8)
	var kvCount int64

	if spec.AddExtraEntries {
		for i := uint64(0); i < 5; i++ {
			binary.BigEndian.PutUint64(key, 0x1000+i)
			require.NoError(t, root.Put(append([]byte(nil), key...), []byte(fmt.Sprintf("direct-value-%d", i))))
			kvCount++
		}
		emptyChild, err := root.CreateBucket([]byte("empty-child"))
		require.NoError(t, err)
		require.NoError(t, emptyChild.SetSequence(99))

		smallChild, err := root.CreateBucket([]byte("small-inline"))
		require.NoError(t, err)
		require.NoError(t, smallChild.Put([]byte("alpha"), []byte("beta")))
		kvCount++
	}

	for g := 0; g < spec.Groups; g++ {
		group, err := root.CreateBucket([]byte(fmt.Sprintf("group-%02d", g)))
		require.NoError(t, err)
		require.NoError(t, group.SetSequence(uint64(1000+g)))

		for s := 0; s < spec.ShardsPerGroup; s++ {
			shard, err := group.CreateBucket([]byte(fmt.Sprintf("shard-%02d", s)))
			require.NoError(t, err)

			for k := 0; k < spec.KeysPerShard; k++ {
				binary.BigEndian.PutUint64(key, idx)
				binary.BigEndian.PutUint64(prefix, idx)
				copy(val, prefix)
				for i := 8; i < spec.ValueSize; i++ {
					val[i] = byte((idx >> 24) + uint64(i)*7)
				}
				require.NoError(t, shard.Put(append([]byte(nil), key...), append([]byte(nil), val...)))
				idx++
				kvCount++
			}
		}
	}
	return kvCount
}

// dbView is implemented by both *bolt.DB and the btesting.DB wrapper.
type dbView interface {
	View(func(*bolt.Tx) error) error
}

// dbUpdate is implemented by both *bolt.DB and the btesting.DB wrapper.
type dbUpdate interface {
	Update(func(*bolt.Tx) error) error
}

// createTreeAt opens db and populates the deterministic tree at
// path/rootName, creating the parent chain as needed.
func createTreeAt(t testing.TB, db dbUpdate, path [][]byte, rootName string, spec migTreeSpec) {
	t.Helper()
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		var parent *bolt.Bucket
		if len(path) == 0 {
			parent = nil
		} else {
			b := tx.Bucket(path[0])
			if b == nil {
				var err error
				b, err = tx.CreateBucket(path[0])
				require.NoError(t, err)
			}
			for _, seg := range path[1:] {
				child := b.Bucket(seg)
				if child == nil {
					var err error
					child, err = b.CreateBucket(seg)
					require.NoError(t, err)
				}
				b = child
			}
			parent = b
		}

		var root *bolt.Bucket
		var err error
		if parent == nil {
			root, err = tx.CreateBucket([]byte(rootName))
		} else {
			root, err = parent.CreateBucket([]byte(rootName))
		}
		require.NoError(t, err)
		fillMigTree(t, root, spec)
		return nil
	}))
}

// buildReferenceDB creates a standalone database containing the same
// deterministic tree at the top-level bucket "ref".
func buildReferenceDB(t testing.TB, dir string, spec migTreeSpec) *bolt.DB {
	t.Helper()
	refPath := filepath.Join(dir, "reference.db")
	db, err := bolt.Open(refPath, 0600, &bolt.Options{PageSize: 4096})
	require.NoError(t, err)
	createTreeAt(t, db, nil, "ref", spec)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func openPathBucket(tx *bolt.Tx, path [][]byte, name string) *bolt.Bucket {
	var b *bolt.Bucket
	if len(path) == 0 {
		b = tx.Bucket([]byte(name))
		return b
	}
	b = tx.Bucket(path[0])
	if b == nil {
		return nil
	}
	for _, seg := range path[1:] {
		b = b.Bucket(seg)
		if b == nil {
			return nil
		}
	}
	return b.Bucket([]byte(name))
}

// assertBucketTreeEqual recursively compares two trees for sequence, key
// order, values and bucket hierarchy.
func assertBucketTreeEqual(t *testing.T, want, got *bolt.Bucket) {
	t.Helper()
	require.Equal(t, want.Sequence(), got.Sequence(), "bucket sequence mismatch")

	cw, cg := want.Cursor(), got.Cursor()
	wk, wv := cw.First()
	gk, gv := cg.First()
	for wk != nil || gk != nil {
		require.True(t, bytes.Equal(wk, gk), "key order/key mismatch: want %x got %x", wk, gk)

		wChild := want.Bucket(wk)
		gChild := got.Bucket(gk)
		switch {
		case wChild != nil && gChild != nil:
			assertBucketTreeEqual(t, wChild, gChild)
		case wChild == nil && gChild == nil:
			require.True(t, bytes.Equal(wv, gv), "value mismatch at key %x", wk)
		default:
			t.Fatalf("bucket/value kind mismatch at key %x (wantBucket=%v gotBucket=%v)", wk, wChild != nil, gChild != nil)
		}

		wk, wv = cw.Next()
		gk, gv = cg.Next()
	}
}

// requireTreesEqual compares the tree at refPath/refName in refDB with the
// tree at gotPath/gotName in gotDB.
func requireTreesEqual(t *testing.T, refDB dbView, refPath [][]byte, refName string, gotDB dbView, gotPath [][]byte, gotName string) {
	t.Helper()
	require.NoError(t, refDB.View(func(rtx *bolt.Tx) error {
		want := openPathBucket(rtx, refPath, refName)
		require.NotNil(t, want, "reference tree %s/%s missing", refPath, refName)
		return gotDB.View(func(gtx *bolt.Tx) error {
			got := openPathBucket(gtx, gotPath, gotName)
			require.NotNil(t, got, "migrated tree %s/%s missing", gotPath, gotName)
			assertBucketTreeEqual(t, want, got)
			return nil
		})
	}))
}

func requireDBHealthy(t *testing.T, db dbView) {
	t.Helper()
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		ch := tx.Check()
		for err := range ch {
			if err != nil {
				return err
			}
		}
		return nil
	}))
}

func topLevelBucketNames(t *testing.T, db dbView) []string {
	t.Helper()
	var names []string
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		return tx.ForEach(func(name []byte, _ *bolt.Bucket) error {
			names = append(names, string(name))
			return nil
		})
	}))
	return names
}

func TestMigrateNestedTree(t *testing.T) {
	t.Run("rename same parent preserves tree", func(t *testing.T) {
		db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
		req := bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("src")},
			SrcName: []byte("tree"),
			DstPath: [][]byte{[]byte("src")},
			DstName: []byte("renamed"),
		}
		createTreeAt(t, db, req.SrcPath, string(req.SrcName), migTreeSpec{
			Groups: 3, ShardsPerGroup: 2, KeysPerShard: 40, ValueSize: 32,
			RootSequence: 7, AddExtraEntries: true,
		})
		refDB := buildReferenceDB(t, t.TempDir(), migTreeSpec{
			Groups: 3, ShardsPerGroup: 2, KeysPerShard: 40, ValueSize: 32,
			RootSequence: 7, AddExtraEntries: true,
		})

		// Deliberately tiny batches to exercise many checkpoint frames.
		res, err := db.MigrateNestedTree(context.Background(), req, &bolt.MigrationOptions{BatchSize: 7})
		require.NoError(t, err)
		// 240 shard KV + 5 root direct KV + 1 inline KV = 246 values,
		// plus 11 nested-bucket headers (2 extra + 3 groups + 6 shards).
		require.Equal(t, int64(257), res.EntriesCopied)
		require.Equal(t, int64(11), res.BucketsCopied)
		require.False(t, res.Resumed)

		requireTreesEqual(t, refDB, nil, "ref", db.DB, req.DstPath, string(req.DstName))

		// Source name is gone; destination parent still has the other data.
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			srcParent := tx.Bucket([]byte("src"))
			require.Nil(t, srcParent.Bucket(req.SrcName))
			require.NotNil(t, srcParent.Bucket(req.DstName))
			return nil
		}))

		// No reserved staging/checkpoint buckets remain at the root.
		for _, name := range topLevelBucketNames(t, db.DB) {
			require.NotContains(t, name, "migration")
		}
		requireDBHealthy(t, db.DB)
	})

	t.Run("cross parent move with same name", func(t *testing.T) {
		db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
		req := bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("sb1"), []byte("sb2")},
			SrcName: []byte("bucketToMove"),
			DstPath: [][]byte{[]byte("db1"), []byte("db2")},
			DstName: []byte("bucketToMove"),
		}
		spec := migTreeSpec{Groups: 2, ShardsPerGroup: 3, KeysPerShard: 25, ValueSize: 48, RootSequence: 31, AddExtraEntries: true}
		createTreeAt(t, db, req.SrcPath, string(req.SrcName), spec)
		refDB := buildReferenceDB(t, t.TempDir(), spec)

		res, err := db.MigrateNestedTree(context.Background(), req, &bolt.MigrationOptions{BatchSize: 33})
		require.NoError(t, err)
		require.NotNil(t, res)
		requireTreesEqual(t, refDB, nil, "ref", db, req.DstPath, string(req.DstName))
		requireDBHealthy(t, db)
	})

	t.Run("top level to nested and back", func(t *testing.T) {
		spec := migTreeSpec{Groups: 2, ShardsPerGroup: 2, KeysPerShard: 20, ValueSize: 16, RootSequence: 5, AddExtraEntries: false}

		// top-level -> nested
		db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
		req1 := bolt.MigrationRequest{
			SrcPath: nil, SrcName: []byte("top"),
			DstPath: [][]byte{[]byte("d")}, DstName: []byte("top"),
		}
		createTreeAt(t, db, nil, "top", spec)
		refDB := buildReferenceDB(t, t.TempDir(), spec)
		_, err := db.MigrateNestedTree(context.Background(), req1, nil)
		require.NoError(t, err)
		requireTreesEqual(t, refDB, nil, "ref", db, req1.DstPath, "top")

		// nested -> top level (move the migrated tree back to root under a new name)
		req2 := bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("d")}, SrcName: []byte("top"),
			DstPath: nil, DstName: []byte("back"),
		}
		_, err = db.MigrateNestedTree(context.Background(), req2, &bolt.MigrationOptions{BatchSize: 10})
		require.NoError(t, err)
		requireTreesEqual(t, refDB, nil, "ref", db, nil, "back")
		requireDBHealthy(t, db)
	})

	t.Run("empty and inline heavy tree", func(t *testing.T) {
		db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
		req := bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("a")}, SrcName: []byte("empty-ish"),
			DstPath: [][]byte{[]byte("b")}, DstName: []byte("empty-ish"),
		}
		// Source bucket is empty except a couple of inline child buckets.
		require.NoError(t, db.Update(func(tx *bolt.Tx) error {
			a, err := tx.CreateBucket([]byte("a"))
			require.NoError(t, err)
			root, err := a.CreateBucket([]byte("empty-ish"))
			require.NoError(t, err)
			c1, err := root.CreateBucket([]byte("inline1"))
			require.NoError(t, err)
			require.NoError(t, c1.Put([]byte("k"), []byte("v")))
			c2, err := root.CreateBucket([]byte("inline2"))
			require.NoError(t, err)
			require.NoError(t, c2.SetSequence(77))
			return c2.Put([]byte("x"), []byte("y"))
		}))

		_, err := db.MigrateNestedTree(context.Background(), req, &bolt.MigrationOptions{BatchSize: 2})
		require.NoError(t, err)
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			got := openPathBucket(tx, req.DstPath, string(req.DstName))
			require.NotNil(t, got)
			require.Equal(t, uint64(77), got.Bucket([]byte("inline2")).Sequence())
			require.Equal(t, []byte("v"), got.Bucket([]byte("inline1")).Get([]byte("k")))
			require.Nil(t, tx.Bucket([]byte("a")).Bucket(req.SrcName))
			return nil
		}))
		requireDBHealthy(t, db)
	})

	t.Run("validation errors leave database unchanged", func(t *testing.T) {
		db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
		spec := migTreeSpec{Groups: 1, ShardsPerGroup: 1, KeysPerShard: 10, ValueSize: 8, RootSequence: 1, AddExtraEntries: false}
		createTreeAt(t, db, [][]byte{[]byte("src")}, "tree", spec)

		baseReq := bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("src")}, SrcName: []byte("tree"),
			DstPath: [][]byte{[]byte("dst")}, DstName: []byte("tree"),
		}

		// source missing
		_, err := db.MigrateNestedTree(context.Background(), bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("src")}, SrcName: []byte("nope"),
			DstPath: [][]byte{[]byte("dst")}, DstName: []byte("tree"),
		}, nil)
		require.ErrorIs(t, err, errors.ErrBucketNotFound)

		// source key is a plain value
		require.NoError(t, db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("src")).Put([]byte("plain"), []byte("x"))
		}))
		_, err = db.MigrateNestedTree(context.Background(), bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("src")}, SrcName: []byte("plain"),
			DstPath: [][]byte{[]byte("dst2")}, DstName: []byte("plain"),
		}, nil)
		require.ErrorIs(t, err, errors.ErrIncompatibleValue)

		// destination bucket already exists
		require.NoError(t, db.Update(func(tx *bolt.Tx) error {
			_, err := tx.CreateBucketIfNotExists([]byte("dst"))
			require.NoError(t, err)
			_, err = tx.Bucket([]byte("dst")).CreateBucket([]byte("tree"))
			return err
		}))
		_, err = db.MigrateNestedTree(context.Background(), baseReq, nil)
		require.ErrorIs(t, err, errors.ErrBucketExists)

		// destination name is a plain value
		require.NoError(t, db.Update(func(tx *bolt.Tx) error {
			d, err := tx.CreateBucketIfNotExists([]byte("dst3"))
			require.NoError(t, err)
			return d.Put([]byte("tree"), []byte("blocker"))
		}))
		_, err = db.MigrateNestedTree(context.Background(), bolt.MigrationRequest{
			SrcPath: baseReq.SrcPath, SrcName: baseReq.SrcName,
			DstPath: [][]byte{[]byte("dst3")}, DstName: []byte("tree"),
		}, nil)
		require.ErrorIs(t, err, errors.ErrIncompatibleValue)

		// same exact location
		_, err = db.MigrateNestedTree(context.Background(), bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("src")}, SrcName: []byte("tree"),
			DstPath: [][]byte{[]byte("src")}, DstName: []byte("tree"),
		}, nil)
		require.ErrorIs(t, err, errors.ErrSameBuckets)

		// cyclic: destination inside the moved subtree
		_, err = db.MigrateNestedTree(context.Background(), bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("src")}, SrcName: []byte("tree"),
			DstPath: [][]byte{[]byte("src"), []byte("tree"), []byte("group-00"), []byte("shard-00")},
			DstName: []byte("inside"),
		}, nil)
		require.ErrorIs(t, err, errors.ErrCyclicBucketMove)

		// cyclic through an inline descendant
		require.NoError(t, db.Update(func(tx *bolt.Tx) error {
			src := tx.Bucket([]byte("src"))
			tree := src.Bucket([]byte("tree"))
			g := tree.Bucket([]byte("group-00"))
			s := g.Bucket([]byte("shard-00"))
			_, err := s.CreateBucket([]byte("inline-desc"))
			return err
		}))
		_, err = db.MigrateNestedTree(context.Background(), bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("src")}, SrcName: []byte("tree"),
			DstPath: [][]byte{[]byte("src"), []byte("tree"), []byte("group-00"), []byte("shard-00"), []byte("inline-desc")},
			DstName: []byte("loop"),
		}, nil)
		require.ErrorIs(t, err, errors.ErrCyclicBucketMove)

		// Original tree must still be fully present and healthy.
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			require.NotNil(t, openPathBucket(tx, [][]byte{[]byte("src")}, "tree"))
			return nil
		}))
		requireDBHealthy(t, db)
	})

	t.Run("cancel resumes from checkpoint", func(t *testing.T) {
		db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
		req := crashMigrationRequest()
		spec := migTreeSpec{Groups: 6, ShardsPerGroup: 4, KeysPerShard: 500, ValueSize: 64, RootSequence: 11, AddExtraEntries: true} // 12000 KV
		createTreeAt(t, db, req.SrcPath, string(req.SrcName), spec)
		refDB := buildReferenceDB(t, t.TempDir(), spec)

		ctx, cancel := context.WithCancel(context.Background())
		var batches int32
		m, mErr := db.NewMigration(req, &bolt.MigrationOptions{
			BatchSize: 250,
			Progress: func(p bolt.MigrationProgress) {
				if atomic.AddInt32(&batches, 1) == 3 {
					cancel()
				}
			},
		})
		require.NoError(t, mErr)

		_, err := m.Run(ctx)
		require.ErrorIs(t, err, errors.ErrMigrationCanceled)
		require.GreaterOrEqual(t, atomic.LoadInt32(&batches), int32(3))

		// Persistent checkpoint exists with real progress.
		cp, err := m.Checkpoint()
		require.NoError(t, err)
		require.NotNil(t, cp)
		require.Equal(t, bolt.MigrationPhaseCopying, cp.Phase)
		require.Greater(t, cp.EntriesCopied, int64(0))
		require.NotEmpty(t, cp.Frames)

		// The complete old tree is still readable and identical to reference;
		// the published destination name does not exist yet.
		requireTreesEqual(t, refDB, nil, "ref", db, req.SrcPath, string(req.SrcName))
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			dst := tx.Bucket([]byte("dst"))
			require.NotNil(t, dst) // destination chain may have been created
			require.Nil(t, dst.Bucket(req.DstName))
			require.NotNil(t, dst.Bucket(cp.StagingName)) // hidden staged copy
			return nil
		}))
		requireDBHealthy(t, db)

		// Resume with a fresh context; the same deterministic ID loads the
		// checkpoint and finishes the migration.
		res, err := db.MigrateNestedTree(context.Background(), req, &bolt.MigrationOptions{BatchSize: 250})
		require.NoError(t, err)
		require.True(t, res.Resumed, "expected resume from checkpoint")
		requireTreesEqual(t, refDB, nil, "ref", db, req.DstPath, string(req.DstName))
		requireDBHealthy(t, db)

		finalM, mErr := db.NewMigration(req, nil)
		require.NoError(t, mErr)
		cp2, err := finalM.Checkpoint()
		require.NoError(t, err)
		require.Nil(t, cp2, "checkpoint should be removed after completion")
		for _, name := range topLevelBucketNames(t, db) {
			require.NotContains(t, name, "migration")
		}
	})

	t.Run("cancel before start writes nothing", func(t *testing.T) {
		db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
		req := bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("src")}, SrcName: []byte("tree"),
			DstPath: [][]byte{[]byte("dst")}, DstName: []byte("tree"),
		}
		createTreeAt(t, db, req.SrcPath, "tree", migTreeSpec{Groups: 1, ShardsPerGroup: 1, KeysPerShard: 5, ValueSize: 4, RootSequence: 1})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := db.MigrateNestedTree(ctx, req, nil)
		require.ErrorIs(t, err, errors.ErrMigrationCanceled)
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			require.Nil(t, tx.Bucket([]byte("\x00bbolt.migration.checkpoints")))
			return nil
		}))
	})

	t.Run("abort discards staging and checkpoint", func(t *testing.T) {
		db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
		req := crashMigrationRequest()
		spec := migTreeSpec{Groups: 3, ShardsPerGroup: 3, KeysPerShard: 200, ValueSize: 32, RootSequence: 3, AddExtraEntries: true}
		createTreeAt(t, db, req.SrcPath, string(req.SrcName), spec)
		refDB := buildReferenceDB(t, t.TempDir(), spec)

		ctx, cancel := context.WithCancel(context.Background())
		var batches int32
		m, mErr := db.NewMigration(req, &bolt.MigrationOptions{
			BatchSize: 128,
			Progress: func(bolt.MigrationProgress) {
				if atomic.AddInt32(&batches, 1) == 2 {
					cancel()
				}
			},
		})
		require.NoError(t, mErr)
		_, err := m.Run(ctx)
		require.ErrorIs(t, err, errors.ErrMigrationCanceled)
		cp, err := m.Checkpoint()
		require.NoError(t, err)
		require.NotNil(t, cp)

		require.NoError(t, m.Abort(context.Background()))
		cp2, err := m.Checkpoint()
		require.NoError(t, err)
		require.Nil(t, cp2)
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			dst := tx.Bucket([]byte("dst"))
			require.Nil(t, dst.Bucket(cp.StagingName))
			require.Nil(t, tx.Bucket([]byte("\x00bbolt.migration.checkpoints")))
			return nil
		}))
		// Old tree intact.
		requireTreesEqual(t, refDB, nil, "ref", db, req.SrcPath, string(req.SrcName))

		// A fresh run after abort completes normally.
		_, err = db.MigrateNestedTree(context.Background(), req, &bolt.MigrationOptions{BatchSize: 128})
		require.NoError(t, err)
		requireTreesEqual(t, refDB, nil, "ref", db, req.DstPath, string(req.DstName))
		requireDBHealthy(t, db)
	})

	t.Run("operations after migration stay compatible", func(t *testing.T) {
		db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
		req := bolt.MigrationRequest{
			SrcPath: [][]byte{[]byte("b1")}, SrcName: []byte("childToMove"),
			DstPath: [][]byte{[]byte("b2")}, DstName: []byte("childToMove"),
		}
		require.NoError(t, db.Update(func(tx *bolt.Tx) error {
			b1, err := tx.CreateBucket([]byte("b1"))
			require.NoError(t, err)
			_, err = tx.CreateBucket([]byte("b2"))
			require.NoError(t, err)
			child, err := b1.CreateBucket([]byte("childToMove"))
			require.NoError(t, err)
			return child.Put([]byte("foo"), []byte("bar"))
		}))
		_, err := db.MigrateNestedTree(context.Background(), req, nil)
		require.NoError(t, err)

		// Write through the migrated bucket in a new Update.
		require.NoError(t, db.Update(func(tx *bolt.Tx) error {
			child := tx.Bucket([]byte("b2")).Bucket([]byte("childToMove"))
			require.NotNil(t, child)
			require.NoError(t, child.Put([]byte("foo2"), []byte("baz")))
			_, err := child.CreateBucket([]byte("newGrandchild"))
			return err
		}))

		// View + cursor + bucket traversal all see the new state.
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			child := tx.Bucket([]byte("b2")).Bucket([]byte("childToMove"))
			require.Equal(t, []byte("bar"), child.Get([]byte("foo")))
			require.Equal(t, []byte("baz"), child.Get([]byte("foo2")))
			c := child.Cursor()
			var keys [][]byte
			for k, _ := c.First(); k != nil; k, _ = c.Next() {
				keys = append(keys, append([]byte(nil), k...))
			}
			require.Equal(t, [][]byte{[]byte("foo"), []byte("foo2"), []byte("newGrandchild")}, keys)
			var bucketNames []string
			require.NoError(t, child.ForEachBucket(func(k []byte) error {
				bucketNames = append(bucketNames, string(k))
				return nil
			}))
			require.Equal(t, []string{"newGrandchild"}, bucketNames)
			return nil
		}))
		requireDBHealthy(t, db)
	})

	t.Run("crash restart resumes from durable checkpoint", func(t *testing.T) {
		scenarios := []struct {
			name        string
			batchSize   int
			childEnv    []string
			wantPhase   bolt.MigrationPhase
			wantEntries int64 // 0 means only assert > 0
		}{
			{
				name:        "crash mid copy",
				batchSize:   256,
				childEnv:    []string{"BBOLT_CRASH_AFTER_BATCH=3"},
				wantPhase:   bolt.MigrationPhaseCopying,
				wantEntries: 0,
			},
			{
				// Crash after the final batch committed the "copied" phase but
				// before the atomic cutover transaction runs.
				name:        "crash after copy before cutover",
				batchSize:   1_000_000,
				childEnv:    []string{"BBOLT_CRASH_MODE=after-copy"},
				wantPhase:   bolt.MigrationPhaseCopied,
				wantEntries: 4032, // 4006 values + 26 nested-bucket headers
			},
		}

		for _, sc := range scenarios {
			t.Run(sc.name, func(t *testing.T) {
				dir := t.TempDir()
				dbPath := filepath.Join(dir, "crash.db")
				refPath := filepath.Join(dir, "reference.db")
				req := crashMigrationRequest()

				seedDB, err := bolt.Open(dbPath, 0600, &bolt.Options{PageSize: 4096})
				require.NoError(t, err)
				createTreeAt(t, seedDB, req.SrcPath, string(req.SrcName), crashSpec)
				require.NoError(t, seedDB.Close())

				refDB, err := bolt.Open(refPath, 0600, &bolt.Options{PageSize: 4096})
				require.NoError(t, err)
				createTreeAt(t, refDB, nil, "ref", crashSpec)
				require.NoError(t, refDB.Close())

				// Spawn the crash child (the same test binary re-executed).
				cmd := exec.Command(os.Args[0], "-test.run=^TestMigrationCrashChild$", "-test.count=1")
				cmd.Env = append(os.Environ(),
					"BBOLT_MIG_CRASH_CHILD=1",
					"BBOLT_MIG_DB="+dbPath,
					fmt.Sprintf("BBOLT_MIG_BATCH=%d", sc.batchSize),
				)
				cmd.Env = append(cmd.Env, sc.childEnv...)
				var out bytes.Buffer
				cmd.Stdout = &out
				cmd.Stderr = &out
				runErr := cmd.Run()
				var exitErr *exec.ExitError
				require.ErrorAs(t, runErr, &exitErr, "child output:\n%s", out.String())
				require.Equal(t, 7, exitErr.ExitCode(), "crash child output:\n%s", out.String())

				// Reopen the crashed database in a fresh process handle.
				db, err := bolt.Open(dbPath, 0600, &bolt.Options{PageSize: 4096})
				require.NoError(t, err)
				defer func() { _ = db.Close() }()

				refOpen, err := bolt.Open(refPath, 0600, &bolt.Options{PageSize: 4096})
				require.NoError(t, err)
				defer func() { _ = refOpen.Close() }()

				// The complete old tree survived; the final destination is unpublished.
				requireTreesEqual(t, refOpen, nil, "ref", db, req.SrcPath, string(req.SrcName))
				require.NoError(t, db.View(func(tx *bolt.Tx) error {
					dst := tx.Bucket([]byte("dst"))
					require.NotNil(t, dst)
					require.Nil(t, dst.Bucket(req.DstName))
					return nil
				}))

				m, mErr := db.NewMigration(req, &bolt.MigrationOptions{BatchSize: sc.batchSize})
				require.NoError(t, mErr)
				cp, err := m.Checkpoint()
				require.NoError(t, err)
				require.NotNil(t, cp, "durable checkpoint must survive process crash")
				require.Equal(t, sc.wantPhase, cp.Phase)
				if sc.wantEntries > 0 {
					require.Equal(t, sc.wantEntries, cp.EntriesCopied)
				} else {
					require.Greater(t, cp.EntriesCopied, int64(0))
				}

				res, err := m.Run(context.Background())
				require.NoError(t, err)
				require.True(t, res.Resumed)
				requireTreesEqual(t, refOpen, nil, "ref", db, req.DstPath, string(req.DstName))
				requireDBHealthy(t, db)

				cpAfter, err := m.Checkpoint()
				require.NoError(t, err)
				require.Nil(t, cpAfter)
			})
		}
	})
}

// TestMigrationCrashChild is the re-executed helper used by
// TestMigrateNestedTree/crash restart resumes from durable checkpoint. It
// performs a migration and hard-exits after a few committed batches to
// simulate a process crash.
func TestMigrationCrashChild(t *testing.T) {
	if os.Getenv("BBOLT_MIG_CRASH_CHILD") != "1" {
		t.Skip("crash child is only launched by TestMigrateNestedTree crash subtest")
	}

	dbPath := os.Getenv("BBOLT_MIG_DB")
	require.NotEmpty(t, dbPath)
	batchSize := 256
	if v := os.Getenv("BBOLT_MIG_BATCH"); v != "" {
		if n, err := fmt.Sscanf(v, "%d", &batchSize); err != nil || n != 1 || batchSize <= 0 {
			batchSize = 256
		}
	}
	after := 3
	if v := os.Getenv("BBOLT_CRASH_AFTER_BATCH"); v != "" {
		if n, err := fmt.Sscanf(v, "%d", &after); err != nil || n != 1 {
			after = 3
		}
	}
	crashAfterCopy := os.Getenv("BBOLT_CRASH_MODE") == "after-copy"

	db, err := bolt.Open(dbPath, 0600, &bolt.Options{PageSize: 4096})
	require.NoError(t, err)
	// Intentionally do not close db: os.Exit simulates a hard crash.

	req := crashMigrationRequest()
	_, err = db.MigrateNestedTree(context.Background(), req, &bolt.MigrationOptions{
		BatchSize: batchSize,
		Progress: func(p bolt.MigrationProgress) {
			if crashAfterCopy {
				if p.Phase == bolt.MigrationPhaseCopied {
					fmt.Fprintf(os.Stderr, "crash child: exiting after copy completed (entries=%d)\n", p.EntriesCopied)
					os.Exit(7)
				}
				return
			}
			if p.Batch >= after {
				fmt.Fprintf(os.Stderr, "crash child: exiting after batch %d (entries=%d)\n", p.Batch, p.EntriesCopied)
				os.Exit(7)
			}
		},
	})
	// The hook should have fired; reaching here means the crash threshold
	// was never hit.
	fmt.Fprintf(os.Stderr, "crash child: migration finished without crash: %v\n", err)
	os.Exit(8)
}
