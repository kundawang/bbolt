package bbolt

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpenWithPreLoadFreelist(t *testing.T) {
	testCases := []struct {
		name                    string
		readonly                bool
		preLoadFreePage         bool
		expectedFreePagesLoaded bool
	}{
		{
			name:                    "write mode always load free pages",
			readonly:                false,
			preLoadFreePage:         false,
			expectedFreePagesLoaded: true,
		},
		{
			name:                    "readonly mode load free pages when flag set",
			readonly:                true,
			preLoadFreePage:         true,
			expectedFreePagesLoaded: true,
		},
		{
			name:                    "readonly mode doesn't load free pages when flag not set",
			readonly:                true,
			preLoadFreePage:         false,
			expectedFreePagesLoaded: false,
		},
	}

	fileName, err := prepareData(t)
	require.NoError(t, err)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(fileName, 0666, &Options{
				ReadOnly:        tc.readonly,
				PreLoadFreelist: tc.preLoadFreePage,
			})
			require.NoError(t, err)

			assert.Equal(t, tc.expectedFreePagesLoaded, db.freelist != nil)

			assert.NoError(t, db.Close())
		})
	}
}

func TestMethodPage(t *testing.T) {
	testCases := []struct {
		name            string
		readonly        bool
		preLoadFreePage bool
		expectedError   error
	}{
		{
			name:            "write mode",
			readonly:        false,
			preLoadFreePage: false,
			expectedError:   nil,
		},
		{
			name:            "readonly mode with preloading free pages",
			readonly:        true,
			preLoadFreePage: true,
			expectedError:   nil,
		},
		{
			name:            "readonly mode without preloading free pages",
			readonly:        true,
			preLoadFreePage: false,
			expectedError:   ErrFreePagesNotLoaded,
		},
	}

	fileName, err := prepareData(t)
	require.NoError(t, err)

	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(fileName, 0666, &Options{
				ReadOnly:        tc.readonly,
				PreLoadFreelist: tc.preLoadFreePage,
			})
			require.NoError(t, err)
			defer db.Close()

			tx, err := db.Begin(!tc.readonly)
			require.NoError(t, err)

			_, err = tx.Page(0)
			require.Equal(t, tc.expectedError, err)

			if tc.readonly {
				require.NoError(t, tx.Rollback())
			} else {
				require.NoError(t, tx.Commit())
			}

			require.NoError(t, db.Close())
		})
	}
}

func prepareData(t *testing.T) (string, error) {
	fileName := filepath.Join(t.TempDir(), "db")
	db, err := Open(fileName, 0666, nil)
	if err != nil {
		return "", err
	}
	if err := db.Close(); err != nil {
		return "", err
	}

	return fileName, nil
}

// TestTx_Commit_MetaWriteError_KeepsReaderSnapshot guards the read-snapshot
// page lifecycle: a Commit that fails after its meta page reached the file
// must leave the transaction's freed pages pending instead of rolling the
// freelist back and reloading it from the new meta, which would publish pages
// still reachable by an open read transaction. A later write must not be able
// to overwrite the snapshot.
//
// This is the minimal reproducer for the premature-reclaim window described in
// issue etcd-io/bbolt#1311 and fixed by the guard in Tx.rollback. The broader
// fixed sequence (two overlapping cursors, update/delete/churn, close and
// reopen) lives in TestSnapshotReadLifecycleFixedSample.
func TestTx_Commit_MetaWriteError_KeepsReaderSnapshot(t *testing.T) {
	// A large initial mmap size so no remap waits for the open reader.
	db, err := Open(filepath.Join(t.TempDir(), "db"), 0600, &Options{InitialMmapSize: 1 << 20})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	put := func(v string) error {
		return db.Update(func(tx *Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("b"))
			if err != nil {
				return err
			}
			return b.Put([]byte("k"), []byte(v))
		})
	}
	require.NoError(t, put("v1"))

	rtx, err := db.Begin(false)
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()
	get := func() string { return string(rtx.Bucket([]byte("b")).Get([]byte("k"))) }
	require.Equal(t, "v1", get())

	// The meta page reaches the file, then its write reports an error, as when
	// fdatasync fails after the meta write.
	writeAt := db.ops.writeAt
	db.ops.writeAt = func(b []byte, off int64) (int, error) {
		n, err := writeAt(b, off)
		if err == nil && off < int64(2*db.pageSize) {
			err = fmt.Errorf("write error after the meta page was written")
		}
		return n, err
	}
	require.Error(t, put("v2"))
	db.ops.writeAt = writeAt

	require.NoError(t, put("v3"))

	// The read transaction already observed v1, so it must keep observing v1.
	require.Equal(t, "v1", get())

	// The database remains fully consistent after the failed-commit window.
	require.NoError(t, db.View(func(tx *Tx) error {
		ch := tx.Check()
		var errs []string
		for e := range ch {
			errs = append(errs, e.Error())
		}
		if len(errs) != 0 {
			return fmt.Errorf("check errors: %v", errs)
		}
		return nil
	}))
}
