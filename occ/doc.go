// Package occ provides optimistic transactions over storage targets.
//
// A manager executes commands against a private Context, validates their read
// and write dependencies, and commits staged changes with a disk undo backup.
// Only the outcomes of the successful attempt are returned. Commands must not
// publish external side effects because validation can trigger re-execution.
//
// NewManager locks .occ in the current working directory for the process lifetime
// and completes recovery before returning. Keep that directory associated with
// the same storage and adapter serialization format. Managers in different working
// directories do not coordinate, even if their adapters access the same data.
//
// Adapters must be concurrency-safe and return independent mutable values.
// Transactions can create, update, or delete targets. A successful read of an
// absent target is tracked. Reads outside the manager may see intermediate writes.
//
// If backup preparation fails, the manager discards the partial backup before
// any target changes. If a write, delete, or final backup removal returns an
// error, the manager attempts rollback. If removal succeeds but directory sync
// fails, the commit outcome is uncertain.
//
// Failed backup cleanup, failed rollback, an uncertain commit, or an adapter
// panic during commit or rollback causes a panic and stops new attempts.
// Restart with the same working directory, adapter, and storage to recover
// pending backups. Adapter writes and deletes must be safe to replay.
package occ
