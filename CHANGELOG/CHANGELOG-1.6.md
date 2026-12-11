
<hr>

## v1.6.0(TBD)

### BoltDB
- Add `SequenceLedger`, a transactional binding between a bucket's auto-incrementing sequence and the record published for each number (`NewSequenceLedger`, `Append`, `AppendValue`, `Sequence`, `Get`, `Snapshot`, plus `SequenceKey`/`SequenceFromKey`). Sequence allocation and record publication now commit or roll back as one unit; a failed business step after the next sequence is read does not consume the number, and retry or reopen continues from the last committed generation. The existing `Bucket.Sequence`, `Bucket.NextSequence` and `Bucket.SetSequence` entry points are unchanged. The contract is verified by the repeatable `TestSequenceConsistencyFixedSample` and `scripts/sequence_fixed_sample.sh`.
- [Add support for `sparc64` arch](https://github.com/etcd-io/bbolt/pull/1292)
- [Add protection into MoveBucket to prevent cyclic move](https://github.com/etcd-io/bbolt/pull/1283)
- [Prevent Bucket from being copied by value](https://github.com/etcd-io/bbolt/pull/1300)
- [Disallow calling `Check` in a writable transaction](https://github.com/etcd-io/bbolt/pull/1362).
  **Behavior change:** `Tx.Check()` now returns `errors.ErrTxWritable` when called in a
  writable transaction (e.g. inside `db.Update`), because the result was unreliable:
  changes which haven't been committed yet aren't checked. Call it in a read-only
  transaction instead (e.g. `db.View`), and don't run writable transactions at the
  same time.

<hr>
