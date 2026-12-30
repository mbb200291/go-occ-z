# Transaction history

With history enabled, every successful storage change has a before image.
An archive alone does not prove that a transaction succeeded. **Only offer
confirmed successful IDs for restore. Restore overwrites later edits.**

## Usage

```go
m, err := occ.NewManager(adapter, occ.Config{History: store})
if err != nil {
    return err
}
r, err := m.RunWithResult(cmds)
if err != nil {
    return err
}
if r.HistoryRecorded {
    log.Printf("committed transaction %s", r.TxnID)
}
```

Record the successful ID in your application. Read-only transactions and
deletions of absent targets alone create no archive. RunExclusiveWithResult
uses the same contract. Run and RunExclusive also enforce configured history
but retain their original return signatures. Use keyed Config literals.

For Redis, configure each service with access to the same logical history
and target store. Keep separate persistent working directories. Both Redis
constructors support the extended interface.

```go
m, err := redisocc.NewManager(adapter, prefix, client, occ.Config{History: store})
if err != nil {
    return err
}
h := m.(occ.HistoryManager)
restored, err := h.RestoreBefore(originalID)
if err != nil {
    return err
}
log.Printf("restored in transaction %s", restored.TxnID)
```

## Store contract

```go
type HistoryStore interface {
    Write(txn occ.TransactionInfo, data io.Reader) error
    Read(txnID string) (io.ReadCloser, error)
    Delete(txnID string) error
}
```

- Write receives the attempt ID, sorted ReadSet and WriteSet snapshots, and
  the exact local backup JSONL stream. Use the sets to route per project or
  tenant. Persist any index needed for lookup by ID.
- Consume the whole stream and atomically persist it before returning nil.
  Never silently skip a write. Protect against overwrites, partial reads and
  wrong-ID lookups. The store owns integrity, permissions, retention and
  deletion. OCC never calls Delete on failed attempts.
- Read must return the exact original bytes or an error. OCC closes the reader.
  Reject malformed or incomplete objects in the store. Raw JSONL cannot
  detect missing whole lines or substitution of another valid snapshot.
- Support concurrent calls. Bound storage latency and avoid re-entering the
  manager from Write. The writer remains active during archival.

## Ordering and failure behavior

1. After validation, OCC saves and syncs the complete local undo journal.
2. OCC streams that file to HistoryStore.Write. A failure aborts before any
   target write or delete. The caller receives ErrCommit through errors.Is.
3. OCC applies changes using its normal commit, rollback and startup recovery
   paths. A failed or interrupted attempt can leave an unused archive.
4. The coordinator finishes the attempt. A Redis Finish error remains
   uncertain even with a history record. Follow the [Redis recovery
   procedure](../redisocc/README.md#interrupted-processes).

HistoryRecorded means the store acknowledged Write. Always check the
transaction error as well. A lost reply can leave an archive even when
HistoryRecorded is false. No background delivery or additional local
journal state is needed.

## Restore

RestoreBefore loads the original values into memory and stages each saved
value or deletion in one new transaction. It rejects empty snapshots,
malformed records, partial final lines and duplicate targets. It does not
compare current values to the original transaction's output. Changes on
unrelated targets remain intact. The restore itself gets a new backup and
history entry, so the caller can restore that transaction too.
