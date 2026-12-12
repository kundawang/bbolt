package bbolt_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/btesting"
)

// Ensure CreateBucketPath builds the whole nested hierarchy in one transaction
// and returns the deepest bucket.
func TestBucket_CreateBucketPath(t *testing.T) {
	db := btesting.MustCreateDB(t)

	path := [][]byte{[]byte("widgets"), []byte("gadgets"), []byte("parts")}
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		deepest, err := tx.CreateBucketPath(path)
		if err != nil {
			return err
		}
		if err := deepest.Put([]byte("k"), []byte("v")); err != nil {
			return err
		}
		return nil
	}))
	db.MustCheck()

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		widgets := tx.Bucket([]byte("widgets"))
		require.NotNil(t, widgets)
		gadgets := widgets.Bucket([]byte("gadgets"))
		require.NotNil(t, gadgets)
		parts := gadgets.Bucket([]byte("parts"))
		require.NotNil(t, parts)
		require.True(t, bytes.Equal(parts.Get([]byte("k")), []byte("v")))
		return nil
	}))
}

// Ensure the bucket-level variant creates the path relative to the receiver.
func TestBucket_CreateBucketPath_FromBucket(t *testing.T) {
	db := btesting.MustCreateDB(t)

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		root, err := tx.CreateBucket([]byte("root"))
		require.NoError(t, err)
		deepest, err := root.CreateBucketPath([][]byte{[]byte("a"), []byte("b")})
		require.NoError(t, err)
		require.NoError(t, deepest.Put([]byte("leaf"), []byte("1")))
		return nil
	}))
	db.MustCheck()

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("root")).Bucket([]byte("a")).Bucket([]byte("b"))
		require.NotNil(t, b)
		require.Equal(t, "1", string(b.Get([]byte("leaf"))))
		return nil
	}))
}

// Ensure strict path creation rejects an existing bucket at the final path
// element and publishes nothing when it fails.
func TestBucket_CreateBucketPath_AlreadyExists(t *testing.T) {
	db := btesting.MustCreateDB(t)

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPath([][]byte{[]byte("widgets"), []byte("gadgets")})
		return err
	}))

	// Re-creating the same final bucket fails strictly.
	err := db.Update(func(tx *bolt.Tx) error {
		_, perr := tx.CreateBucketPath([][]byte{[]byte("widgets"), []byte("gadgets")})
		return perr
	})
	require.ErrorIs(t, err, berrors.ErrBucketExists)

	// The failed attempt changed nothing.
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		gadgets := tx.Bucket([]byte("widgets")).Bucket([]byte("gadgets"))
		require.NotNil(t, gadgets)
		return nil
	}))
	db.MustCheck()
}

// Ensure the strict variant descends through an existing intermediate bucket
// and only fails when the final element already exists.
func TestBucket_CreateBucketPath_IntermediateExists(t *testing.T) {
	db := btesting.MustCreateDB(t)

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPath([][]byte{[]byte("widgets"), []byte("gadgets")})
		return err
	}))

	// Existing intermediate "widgets" is traversed; new "other" is created.
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPath([][]byte{[]byte("widgets"), []byte("other")})
		return err
	}))
	db.MustCheck()

	// Reaching an already existing final bucket fails strictly.
	err := db.Update(func(tx *bolt.Tx) error {
		_, perr := tx.CreateBucketPath([][]byte{[]byte("widgets"), []byte("gadgets")})
		return perr
	})
	require.ErrorIs(t, err, berrors.ErrBucketExists)

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		require.NotNil(t, tx.Bucket([]byte("widgets")).Bucket([]byte("other")))
		return nil
	}))
}

// Ensure the idempotent variant reuses existing buckets at every level.
func TestBucket_CreateBucketPathIfNotExists_ReusesExisting(t *testing.T) {
	db := btesting.MustCreateDB(t)

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPathIfNotExists([][]byte{[]byte("widgets"), []byte("gadgets")})
		return err
	}))

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		deepest, err := tx.CreateBucketPathIfNotExists([][]byte{[]byte("widgets"), []byte("gadgets"), []byte("parts")})
		if err != nil {
			return err
		}
		return deepest.Put([]byte("k"), []byte("v"))
	}))
	db.MustCheck()

	// Running the exact same path again must be a harmless no-op.
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPathIfNotExists([][]byte{[]byte("widgets"), []byte("gadgets"), []byte("parts")})
		return err
	}))

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		parts := tx.Bucket([]byte("widgets")).Bucket([]byte("gadgets")).Bucket([]byte("parts"))
		require.NotNil(t, parts)
		require.Equal(t, "v", string(parts.Get([]byte("k"))))
		return nil
	}))
}

// Ensure a plain key/value pair blocking any path level produces
// ErrIncompatibleValue for both variants and rolls the whole attempt back.
func TestBucket_CreateBucketPath_KeyConflict(t *testing.T) {
	db := btesting.MustCreateDB(t)

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("widgets"))
		if err != nil {
			return err
		}
		return b.Put([]byte("blocker"), []byte("plain"))
	}))

	strictErr := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPath([][]byte{[]byte("widgets"), []byte("blocker"), []byte("x")})
		return err
	})
	require.ErrorIs(t, strictErr, berrors.ErrIncompatibleValue)

	idempotentErr := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPathIfNotExists([][]byte{[]byte("widgets"), []byte("blocker"), []byte("x")})
		return err
	})
	require.ErrorIs(t, idempotentErr, berrors.ErrIncompatibleValue)

	// The plain key is untouched and no half bucket appeared.
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		widgets := tx.Bucket([]byte("widgets"))
		require.Equal(t, "plain", string(widgets.Get([]byte("blocker"))))
		require.Nil(t, widgets.Bucket([]byte("blocker")))
		return nil
	}))
}

// Ensure validation errors are returned before any bucket is materialized.
func TestBucket_CreateBucketPath_Validation(t *testing.T) {
	db := btesting.MustCreateDB(t)

	require.ErrorIs(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPath(nil)
		return err
	}), berrors.ErrBucketNameRequired)

	require.ErrorIs(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPath([][]byte{[]byte("ok"), nil})
		return err
	}), berrors.ErrBucketNameRequired)

	require.ErrorIs(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPathIfNotExists([][]byte{nil})
		return err
	}), berrors.ErrBucketNameRequired)

	// No buckets were created by the failed validation calls.
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		require.Nil(t, tx.Bucket([]byte("ok")))
		return nil
	}))
}

// Ensure path creation on a read-only transaction is rejected.
func TestBucket_CreateBucketPath_ReadOnly(t *testing.T) {
	db := btesting.MustCreateDB(t)

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketPath([][]byte{[]byte("widgets")})
		require.ErrorIs(t, err, berrors.ErrTxNotWritable)
		_, err = tx.CreateBucketPathIfNotExists([][]byte{[]byte("widgets")})
		require.ErrorIs(t, err, berrors.ErrTxNotWritable)
		return nil
	}))
}

// Ensure an error returned after path creation inside the same transaction
// rolls back every level together with plain key writes.
func TestBucket_CreateBucketPath_TransactionalRollback(t *testing.T) {
	db := btesting.MustCreateDB(t)

	// Unrelated committed data must survive the rollback.
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		control, err := tx.CreateBucket([]byte("control"))
		if err != nil {
			return err
		}
		return control.Put([]byte("anchor"), []byte("kept"))
	}))

	wantErr := errors.New("boom")
	err := db.Update(func(tx *bolt.Tx) error {
		child, perr := tx.CreateBucketPath([][]byte{[]byte("widgets"), []byte("gadgets")})
		if perr != nil {
			return perr
		}
		if perr = child.Put([]byte("leaf"), []byte("v")); perr != nil {
			return perr
		}
		return wantErr
	})
	require.ErrorIs(t, err, wantErr)

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		require.Nil(t, tx.Bucket([]byte("widgets")))
		control := tx.Bucket([]byte("control"))
		require.NotNil(t, control)
		require.Equal(t, "kept", string(control.Get([]byte("anchor"))))
		return nil
	}))
	db.MustCheck()

	// Retrying after the failure succeeds on the first try: no name collision.
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		_, perr := tx.CreateBucketPath([][]byte{[]byte("widgets"), []byte("gadgets")})
		return perr
	}))
	db.MustCheck()
}
