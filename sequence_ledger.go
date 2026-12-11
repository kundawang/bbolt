package bbolt

import (
	"encoding/binary"
	"fmt"

	"go.etcd.io/bbolt/errors"
)

// SequenceKey encodes a sequence number as the 8-byte big-endian key used by a
// SequenceLedger. Big-endian encoding keeps the on-disk key order identical to
// numeric order, so scanning the ledger visits records from the oldest
// generation to the newest.
func SequenceKey(seq uint64) []byte {
	key := make([]byte, SequenceKeySize)
	binary.BigEndian.PutUint64(key, seq)
	return key
}

// SequenceKeySize is the width of a SequenceKey.
const SequenceKeySize = 8

// SequenceFromKey decodes a key produced by SequenceKey. It returns an error if
// the key does not have SequenceKeySize bytes.
func SequenceFromKey(key []byte) (uint64, error) {
	if len(key) != SequenceKeySize {
		return 0, fmt.Errorf("bbolt: sequence key must be %d bytes, got %d", SequenceKeySize, len(key))
	}
	return binary.BigEndian.Uint64(key), nil
}

// SequenceRecord is one visible entry in a SequenceLedger: the number allocated
// by the bucket sequence and the business payload stored under that number.
type SequenceRecord struct {
	// Seq is the bucket sequence value the record was published with.
	Seq uint64

	// Value is the business payload. The slice is a copy owned by the caller.
	Value []byte
}

// SequenceLedgerSnapshot is a single consistent read of a SequenceLedger.
// Sequence is the bucket's persisted sequence (the highest fully committed
// generation), and Records contains every published record ordered by Seq.
// When the ledger invariant holds, len(Records) == Sequence and the records
// carry exactly the numbers 1..Sequence without gaps or duplicates.
type SequenceLedgerSnapshot struct {
	Sequence uint64
	Records  []SequenceRecord
}

// SequenceLedger binds a bucket's auto-incrementing sequence to the business
// records published with those numbers.
//
// The consistency rule it enforces is simple: a sequence number and its record
// are committed by the same transaction. Append reads the next sequence through
// Bucket.NextSequence, runs the caller's business step, and stores the record
// under the sequence key inside that one update transaction. If the business
// step returns an error, or the transaction cannot commit, the whole
// transaction is rolled back: the sequence increment is undone together with
// the record write. A retry therefore allocates the same number again instead
// of skipping it, and reopening the database continues from the last fully
// committed generation.
//
// Splitting allocation and publication across two transactions (for example
// committing NextSequence in one update and writing the record in a later
// one) can permanently consume a number when the second step fails; that
// pattern is the source of audit gaps and is exactly what this ledger avoids.
// The low-level Bucket.Sequence, Bucket.NextSequence and Bucket.SetSequence
// entry points remain available with their original semantics for callers that
// manage the transaction boundary themselves.
//
// A SequenceLedger is a thin per-DB handle and is safe for concurrent use by
// multiple goroutines: every Append runs its own serialized write transaction.
// The ledger owns its bucket exclusively; only keys produced by SequenceKey
// are stored in it.
type SequenceLedger struct {
	db     *DB
	bucket []byte
}

// NewSequenceLedger returns a ledger backed by the named bucket in db. The
// bucket does not need to exist yet; it is created by the first successful
// Append. The returned handle is bound to this DB instance; after the DB is
// closed and reopened, construct a new SequenceLedger for the reopened DB.
func NewSequenceLedger(db *DB, bucket []byte) (*SequenceLedger, error) {
	if db == nil {
		return nil, errors.ErrDatabaseNotOpen
	}
	if len(bucket) == 0 {
		return nil, errors.ErrBucketNameRequired
	}
	return &SequenceLedger{db: db, bucket: append([]byte(nil), bucket...)}, nil
}

// BucketName returns the name of the backing bucket.
func (l *SequenceLedger) BucketName() []byte {
	return append([]byte(nil), l.bucket...)
}

// AppendValue allocates the next sequence number and stores value as the
// record for that number in a single update transaction. It returns the
// allocated sequence. On failure it returns 0 and the error; no number is
// consumed and no record is published.
func (l *SequenceLedger) AppendValue(value []byte) (uint64, error) {
	return l.Append(func(uint64) ([]byte, error) {
		return value, nil
	})
}

// Append is the transactional allocation entry point. build is invoked inside
// the update transaction after the next sequence has been read and incremented
// in that transaction. It receives the tentative sequence number and returns
// the payload to store under the matching SequenceKey.
//
// If build returns an error, Append returns that same error (unwrapped) and
// the transaction rolls back, so the tentative number is not published. If
// build succeeds but Put or Commit fails, the transaction is likewise rolled
// back. On success the returned sequence is the durable number of the stored
// record and equals the bucket's new Sequence value.
func (l *SequenceLedger) Append(build func(seq uint64) (value []byte, err error)) (uint64, error) {
	if l == nil || l.db == nil {
		return 0, errors.ErrDatabaseNotOpen
	}
	if build == nil {
		return 0, fmt.Errorf("bbolt: sequence ledger append requires a non-nil build function")
	}

	var seq uint64
	err := l.db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucketIfNotExists(l.bucket)
		if err != nil {
			return err
		}

		// NextSequence increments the sequence only inside this transaction.
		// A rollback below restores the previous committed generation.
		next, err := b.NextSequence()
		if err != nil {
			return err
		}

		// The business step runs after the sequence has been read. A deliberate
		// failure here must not leave the consumed number behind.
		value, err := build(next)
		if err != nil {
			return err
		}

		if err := b.Put(SequenceKey(next), value); err != nil {
			return err
		}
		seq = next
		return nil
	})
	if err != nil {
		return 0, err
	}
	return seq, nil
}

// Sequence returns the bucket's current committed sequence without
// incrementing it. It returns errors.ErrBucketNotFound before the ledger's
// bucket has been created by a successful Append.
func (l *SequenceLedger) Sequence() (uint64, error) {
	if l == nil || l.db == nil {
		return 0, errors.ErrDatabaseNotOpen
	}
	var seq uint64
	err := l.db.View(func(tx *Tx) error {
		b := tx.Bucket(l.bucket)
		if b == nil {
			return errors.ErrBucketNotFound
		}
		seq = b.Sequence()
		return nil
	})
	return seq, err
}

// Get returns a copy of the record payload stored for seq. A missing record
// returns (nil, nil), matching Bucket.Get semantics. It returns
// errors.ErrBucketNotFound if the ledger bucket does not exist.
func (l *SequenceLedger) Get(seq uint64) ([]byte, error) {
	if l == nil || l.db == nil {
		return nil, errors.ErrDatabaseNotOpen
	}
	var value []byte
	err := l.db.View(func(tx *Tx) error {
		b := tx.Bucket(l.bucket)
		if b == nil {
			return errors.ErrBucketNotFound
		}
		v := b.Get(SequenceKey(seq))
		if v != nil {
			value = append([]byte(nil), v...)
		}
		return nil
	})
	return value, err
}

// Snapshot reads the committed sequence and every sequence-keyed record in a
// single read-only transaction. Records are returned in ascending sequence
// order with copied values, so the result remains usable after the transaction
// ends and repeated calls on an unchanged database return identical content.
// A key that is not a valid SequenceKey is reported as an error because the
// ledger bucket is reserved for sequence records.
func (l *SequenceLedger) Snapshot() (SequenceLedgerSnapshot, error) {
	if l == nil || l.db == nil {
		return SequenceLedgerSnapshot{}, errors.ErrDatabaseNotOpen
	}
	var snapshot SequenceLedgerSnapshot
	err := l.db.View(func(tx *Tx) error {
		b := tx.Bucket(l.bucket)
		if b == nil {
			return errors.ErrBucketNotFound
		}
		snapshot.Sequence = b.Sequence()
		return b.ForEach(func(key, value []byte) error {
			seq, err := SequenceFromKey(key)
			if err != nil {
				return err
			}
			snapshot.Records = append(snapshot.Records, SequenceRecord{
				Seq:   seq,
				Value: append([]byte(nil), value...),
			})
			return nil
		})
	})
	if err != nil {
		return SequenceLedgerSnapshot{}, err
	}
	return snapshot, nil
}
