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
// Commit failures trigger rollback. Failed rollback or uncertain commit state
// panics and marks the manager as needing recovery. Restart with the same
// adapter and storage to recover pending JSONL backups. Adapter writes and
// deletes must be idempotent so startup can replay an interrupted rollback.
package occ
