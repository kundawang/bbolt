package bbolt_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/btesting"
)

func TestSequenceKeyCodec(t *testing.T) {
	for _, seq := range []uint64{0, 1, 2, 1 << 32, ^uint64(0)} {
		key := bolt.SequenceKey(seq)
		require.Len(t, key, bolt.SequenceKeySize)
		got, err := bolt.SequenceFromKey(key)
		require.NoError(t, err)
		require.Equal(t, seq, got)
	}

	// Big-endian keys preserve numeric order lexicographically.
	require.True(t, string(bolt.SequenceKey(1)) < string(bolt.SequenceKey(2)))
	require.True(t, string(bolt.SequenceKey(2)) < string(bolt.SequenceKey(1<<32)))

	_, err := bolt.SequenceFromKey([]byte("short"))
	require.Error(t, err)
}

func TestNewSequenceLedger_Validation(t *testing.T) {
	_, err := bolt.NewSequenceLedger(nil, []byte("audit"))
	require.ErrorIs(t, err, berrors.ErrDatabaseNotOpen)

	db := btesting.MustCreateDB(t)
	_, err = bolt.NewSequenceLedger(db.DB, nil)
	require.ErrorIs(t, err, berrors.ErrBucketNameRequired)

	l, err := bolt.NewSequenceLedger(db.DB, []byte("audit"))
	require.NoError(t, err)
	require.Equal(t, []byte("audit"), l.BucketName())
}

func TestSequenceLedger_AppendValueAndRead(t *testing.T) {
	db := btesting.MustCreateDB(t)
	l, err := bolt.NewSequenceLedger(db.DB, []byte("audit"))
	require.NoError(t, err)

	// Before the first append the bucket does not exist.
	_, err = l.Sequence()
	require.ErrorIs(t, err, berrors.ErrBucketNotFound)
	_, err = l.Get(1)
	require.ErrorIs(t, err, berrors.ErrBucketNotFound)

	for i := uint64(1); i <= 3; i++ {
		seq, err := l.AppendValue([]byte(fmt.Sprintf("record-%d", i)))
		require.NoError(t, err)
		require.Equal(t, i, seq)

		got, err := l.Get(i)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("record-%d", i), string(got))

		seqNow, err := l.Sequence()
		require.NoError(t, err)
		require.Equal(t, i, seqNow)
	}

	// Missing number reads as nil payload without error.
	v, err := l.Get(99)
	require.NoError(t, err)
	require.Nil(t, v)

	snap, err := l.Snapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(3), snap.Sequence)
	require.Len(t, snap.Records, 3)
	for i, rec := range snap.Records {
		require.Equal(t, uint64(i+1), rec.Seq)
		require.Equal(t, fmt.Sprintf("record-%d", i+1), string(rec.Value))
	}

	// Returned value slices are copies: mutating the snapshot must not affect
	// a later read.
	snap.Records[0].Value[0] = 'X'
	got, err := l.Get(1)
	require.NoError(t, err)
	require.Equal(t, "record-1", string(got))
}

func TestSequenceLedger_AppendBusinessFailureRollsBack(t *testing.T) {
	db := btesting.MustCreateDB(t)
	l, err := bolt.NewSequenceLedger(db.DB, []byte("audit"))
	require.NoError(t, err)

	seq, err := l.AppendValue([]byte("committed-1"))
	require.NoError(t, err)
	require.Equal(t, uint64(1), seq)

	boom := errors.New("business step deliberately failed")
	tentative := uint64(0)
	_, err = l.Append(func(seq uint64) ([]byte, error) {
		tentative = seq
		return nil, boom
	})
	require.ErrorIs(t, err, boom)
	require.Equal(t, uint64(2), tentative, "the sequence is read inside the tx before the failure")

	// The failed attempt must not publish a number or a record.
	seqNow, err := l.Sequence()
	require.NoError(t, err)
	require.Equal(t, uint64(1), seqNow)
	_, err = l.Get(2)
	require.NoError(t, err) // missing record -> nil
	v, err := l.Get(2)
	require.NoError(t, err)
	require.Nil(t, v)

	snap, err := l.Snapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(1), snap.Sequence)
	require.Len(t, snap.Records, 1)

	// The retry continues from the complete old generation: number 2 again.
	seq, err = l.Append(func(seq uint64) ([]byte, error) {
		return []byte(fmt.Sprintf("retry-record-%d", seq)), nil
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), seq)

	snap, err = l.Snapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(2), snap.Sequence)
	require.Len(t, snap.Records, 2)
	require.Equal(t, uint64(2), snap.Records[1].Seq)
	require.Equal(t, "retry-record-2", string(snap.Records[1].Value))
}

func TestSequenceLedger_NilBuild(t *testing.T) {
	db := btesting.MustCreateDB(t)
	l, err := bolt.NewSequenceLedger(db.DB, []byte("audit"))
	require.NoError(t, err)
	_, err = l.Append(nil)
	require.Error(t, err)

	// Nothing was created.
	_, err = l.Snapshot()
	require.ErrorIs(t, err, berrors.ErrBucketNotFound)
}
