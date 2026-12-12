package bbolt

import (
	"bytes"

	"go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/common"
)

// CreateBucketPath creates a nested bucket hierarchy in a single read-write
// transaction and returns the deepest bucket.
//
// Every element of path is treated as a nested bucket name: the first element
// is created inside b, the second inside the first, and so on. The whole
// hierarchy is created within the caller's transaction, so it is all-or-nothing:
// if any element cannot be created, the returned error aborts the transaction
// (for example by returning it from a DB.Update callback) and none of the
// buckets created along the path become visible, leaving the bucket tree
// exactly as it was before the call. A retry after fixing the input therefore
// never collides with a partially created hierarchy.
//
// CreateBucketPath fails with ErrBucketExists if the final element of path
// already exists as a bucket (existing buckets at intermediate levels are
// opened and traversed), and with ErrIncompatibleValue if any element of path
// is an existing non-bucket key. It fails with ErrBucketNameRequired if path
// is empty or contains a blank name, and with ErrTxNotWritable (or
// ErrTxClosed) when the transaction does not allow writes.
//
// The returned bucket instance is only valid for the lifetime of the
// transaction.
func (b *Bucket) CreateBucketPath(path [][]byte) (*Bucket, error) {
	return b.createBucketPath(path, false)
}

// CreateBucketPathIfNotExists creates a nested bucket hierarchy in a single
// read-write transaction and returns the deepest bucket, reusing bucket
// elements that already exist.
//
// It behaves like CreateBucketPath, except that an existing bucket at the
// final element of path is opened and reused instead of producing
// ErrBucketExists. As with CreateBucketPath, the operation is atomic within
// the caller's transaction: an error leaves the bucket tree unchanged, so no
// partial hierarchy is ever published and a retry is safe.
//
// It fails with ErrIncompatibleValue if any element of path is an existing
// non-bucket key, with ErrBucketNameRequired if path is empty or contains a
// blank name, and with ErrTxNotWritable (or ErrTxClosed) when the transaction
// does not allow writes.
//
// The returned bucket instance is only valid for the lifetime of the
// transaction.
func (b *Bucket) CreateBucketPathIfNotExists(path [][]byte) (*Bucket, error) {
	return b.createBucketPath(path, true)
}

func (b *Bucket) createBucketPath(path [][]byte, ifNotExists bool) (rb *Bucket, err error) {
	if lg := b.tx.db.Logger(); lg != discardLogger {
		lg.Debugf("Creating bucket path (ifNotExists=%t): %q", ifNotExists, path)
		defer func() {
			if err != nil {
				lg.Errorf("Creating bucket path failed: %v", err)
			} else {
				lg.Debugf("Creating bucket path successfully")
			}
		}()
	}

	if b.tx.db == nil {
		return nil, errors.ErrTxClosed
	} else if !b.tx.writable {
		return nil, errors.ErrTxNotWritable
	} else if len(path) == 0 {
		return nil, errors.ErrBucketNameRequired
	}

	current := b
	for depth, name := range path {
		if len(name) == 0 {
			return nil, errors.ErrBucketNameRequired
		}
		isLast := depth == len(path)-1

		// Resolve the name against the current level before deciding whether
		// to create or reuse. A cursor seek returns the exact key and its
		// flags when the name is already present.
		c := current.Cursor()
		k, _, flags := c.seek(name)

		if bytes.Equal(name, k) {
			if (flags & common.BucketLeafFlag) == 0 {
				// A plain key/value pair blocks both creating a bucket here
				// and descending into it.
				return nil, errors.ErrIncompatibleValue
			}
			// An existing bucket at an intermediate level is opened so the
			// descent can continue. Only the final element of a strict call
			// denotes a duplicate bucket name; the idempotent variant reuses
			// the final bucket as well.
			if isLast && !ifNotExists {
				return nil, errors.ErrBucketExists
			}
			current = current.Bucket(name)
			continue
		}

		child, cerr := current.CreateBucket(name)
		if cerr != nil {
			return nil, cerr
		}
		current = child
	}

	return current, nil
}

// CreateBucketPath creates a nested bucket hierarchy from the root bucket in a
// single read-write transaction and returns the deepest bucket. See
// Bucket.CreateBucketPath for the full semantics and atomicity guarantees.
func (tx *Tx) CreateBucketPath(path [][]byte) (*Bucket, error) {
	return tx.root.CreateBucketPath(path)
}

// CreateBucketPathIfNotExists creates a nested bucket hierarchy from the root
// bucket in a single read-write transaction and returns the deepest bucket,
// reusing bucket elements that already exist. See
// Bucket.CreateBucketPathIfNotExists for the full semantics and atomicity
// guarantees.
func (tx *Tx) CreateBucketPathIfNotExists(path [][]byte) (*Bucket, error) {
	return tx.root.CreateBucketPathIfNotExists(path)
}
