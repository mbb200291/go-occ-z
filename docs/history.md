# Restoring a transaction by ID

Enable history with a caller-owned store. Each process keeps its own persistent
working directory. Give all services that manage the same targets access to
the same logical archive and use consistent target names and serialization.

```go
// store implements occ.HistoryStore. cmds is a []occ.Command.
m, err := occ.NewManager(adapter, occ.Config{History: store})
if err != nil {
    return err
}
r, err := m.RunWithResult(cmds)
if err != nil {
    return err // reconcile uncertain outcomes before considering a retry
}
if r.HistoryErr != nil {
    log.Printf("committed %s, check history: %v", r.TxnID, r.HistoryErr)
    // Retry the archive separately. Do not replay the commands.
} else if r.HistoryRecorded {
    log.Printf("archived %s", r.TxnID)
}
```

With Redis, pass the same config to either existing constructor. Both return
an occ.Manager whose dynamic type implements occ.HistoryManager.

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
log.Printf("restore transaction %s, history error: %v", restored.TxnID, restored.HistoryErr)
```

## Store contract

```go
type HistoryStore interface {
    Write(txn occ.TransactionInfo, data io.Reader) error
    Read(txnID string) (io.ReadCloser, error)
    Delete(txnID string) error
}
```

- Write receives the final attempt ID and sorted ReadSet and WriteSet snapshots.
  Use them to route by project, tenant or other application rules. One journal
  covers the whole transaction. Persist any index needed to look up its ID.
  Redis holds no permanent history index. Ensure Read can resolve the ID from
  other processes and after restarts. Isolate datasets and authorize restores.
- Consume the opaque stream before returning. Publish the entire record
  durably and atomically. A repeated Write for the same ID and identical bytes
  must succeed, including after a lost reply. Reject different bytes for an
  existing ID. Return an error if publication is incomplete. Set I/O timeouts
  in the implementation. Allow concurrent calls and out-of-order delivery.
- Read returns the exact archived bytes or an error. OCC closes the reader.
  The store owns retention and Delete. OCC never deletes remote history.
  Protect the records like the original data. Checksums detect corruption
  but do not authenticate a malicious store.
- History is off by default. Use keyed Config literals. Older positional
  literals such as occ.Config{&retry} need occ.Config{Retry: &retry}.

## Commit and recovery

A writer syncs all original values to .occ/&lt;id&gt;.jsonl before changing
targets. With history enabled, it reads back each change, appends a versioned
footer with routing metadata, existence flags and SHA-256 digests, syncs the
file, renames it to &lt;id&gt;.committed in the same directory and syncs that
directory. Use a filesystem that supports atomic same-directory rename.
Existing adapter and platform durability limitations still apply.

| File in .occ | Startup action |
| --- | --- |
| &lt;id&gt;.jsonl | Undo the interrupted write, even if its footer is complete. |
| &lt;id&gt;.committed | Retry publication to the configured store. Never undo this file. |
| Both for one ID | Stop and investigate the ambiguous state. |

Publication runs synchronously after the coordinator's Finish attempt and
after releasing the manager lock. A successful Write permits local removal.
A crash before cleanup can deliver the same bytes again. Keep the original
working directory and store configuration. A missing store with pending
journals blocks startup. Startup retries each committed journal once.
Monitor PendingHistory() and local disk usage. Call RetryHistory() to retry
pending records without executing commands. Losing the sole local copy
before archival loses the history. There is no background delivery service.

RunWithResult and RunExclusiveWithResult report the last attempt. Check the
transaction error first. HistoryRecorded means the local storage commit
produced a journal. HistoryErr reports publication or cleanup failures
separately. The original Run and RunExclusive keep their outcome and error
signatures. Use the result methods for per-call archive diagnostics.
Read-only calls, deletion of absent targets alone and rolled-back attempts
produce no archive.

A committed journal can exist even when Redis Finish is unconfirmed.
History records the storage commit only. Follow the
[Redis recovery procedure](../redisocc/README.md#interrupted-processes)
on ErrFinish. Do not use an archive as proof that Redis coordination
succeeded or that another operation is safe.

## Restore semantics

RestoreBefore validates a complete snapshot and executes a new transaction
over the original changes. For each attempt it compares current presence
and the digest of the current serialized value against the recorded
post-write state. A mismatch returns ErrHistoryChanged before any write.
An invalid archive returns ErrHistoryCorrupt. Use errors.Is for wrapped errors.

The adapter must serialize equivalent values deterministically across
processes. Changes that subsequently return to the same bytes are
indistinguishable. This is a content check, not a version counter.
A successful restore has its own ID and can itself be restored. Normal
validation, conflict retry, commit and rollback apply. Direct external
readers may observe intermediate writes. Restore loads the original values
into memory. It does not rewind unrelated targets or merge later edits.

Before downgrading, stop submissions, resolve interruptions and drain pending
journals with this version. Older versions cannot consume history footers
or committed journals.
