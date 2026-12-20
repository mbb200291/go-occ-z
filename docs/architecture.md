# OCC architecture

The diagrams follow the current `dev` implementation. The observer extension is
published separately as `v0.1.0-observe.1`.

![OCC overview](assets/architecture.svg)

The overview groups two ordered containers under Transaction Container. Reading
and computation are shown separately for clarity. Commands load data on demand
through Context. Registration in Active occurs before reads, and registration in
History occurs before validation.

## Components

```mermaid
flowchart LR
    subgraph app[Application]
        caller[Caller]
        cmd[Command.Execute]
        adapter[TargetAdapter]
        storage[(Target storage)]
    end

    subgraph api[occ]
        coord[Memory coordinator]
        ongoing[ongoingTxn: ordered by ReadTime]
        previous[prevTxn: ordered by ValidateTime]
    end

    subgraph impl[internal]
        manager[Manager: Run / RunExclusive]
        startup[NewManager: lock and recovery]
        txn[Transaction: ID and timestamps]
        ctx[Context: private values and dependency sets]
    end

    subgraph core[internal/core]
        process[Process / RetryProcess]
        validate[Validate]
        commit[Commit / Withdraw]
        recovery[Recovery]
    end

    journal[(.occ: lock and JSONL backups)]

    caller --> startup
    startup --> manager
    startup --> recovery
    startup -->|process-lifetime lock| journal
    caller --> manager
    manager -->|fresh attempt| txn
    manager -->|fresh attempt| ctx
    manager --> process
    process -->|Execute in command order| cmd
    cmd -->|ReadData / SetData / DeleteData| ctx
    ctx -->|read on cache miss| adapter
    txn -->|read and write sets| ctx
    process --> coord
    coord -->|register / remove| ongoing
    coord -->|register before validation| previous
    coord --> validate
    validate -->|compare and purge history| previous
    coord -->|GetMin for purge threshold| ongoing
    process --> commit
    commit -->|staged values| txn
    commit -->|read, serialize, write, restore| adapter
    commit --> journal
    recovery -->|Withdraw each transaction| commit
    adapter --> storage
```

- `ReadData` caches successful storage reads, including absent targets, and
  records their keys in the read set. `SetData` stages creation or replacement.
  `DeleteData` stages absence. Both update the write set.
- `ongoingTxn` contains attempts from ReadTime registration until `Process` exits.
  `prevTxn` contains validating attempts and retained completed history. A conflict
  removes its own entry. Validation purges visited entries whose WriteTime is
  earlier than every ongoing ReadTime.
- `RunMu.RLock` lets ordinary `Run` calls overlap, including their retries.
  `RunExclusive` uses `RunMu.Lock` for one attempt. The short `muR` and `muV`
  critical sections protect timestamp allocation and registration. Validation
  and commit run after those locks are released.

## Transaction flow

```mermaid
flowchart TD
    run[Run: acquire shared runMu lock] --> fresh
    exclusive[RunExclusive: acquire exclusive runMu lock] --> fresh
    fresh[Create fresh Transaction and Context] --> init{Valid commands?}
    init -->|No| initerr[Return ErrIniTxn]
    init -->|Yes| read[Set ReadTime and register in ongoingTxn]
    read --> execute[Execute commands against private Context]
    execute -->|Command or read error| execerr[Return ErrExecute with underlying error]
    execute -->|Success| stamp[Set ValidateTime and register in prevTxn]
    stamp --> validate{Validate against earlier transactions}
    validate -->|Conflict| remove[Remove from prevTxn and ongoingTxn]
    remove --> mode{Attempt mode}
    mode -->|Ordinary, retries remain| delay[Exponential backoff with optional jitter]
    delay --> fresh
    mode -->|Ordinary, retries exhausted| unlock[Release shared runMu lock]
    unlock --> exclusive
    mode -->|Exclusive| conflict[Return ErrConflict]

    validate -->|Pass| writes{Write set empty?}
    writes -->|Yes| success[Set WriteTime and return outcomes]
    writes -->|No| backup[Save all original states and sync the backup once]
    backup --> write[Adapter.Write or Adapter.Delete]
    write -->|All targets changed| unlink[Remove backup]
    unlink -->|Success| sync[Sync backup directory]
    sync -->|Success| success
    sync -->|Error| uncertain[Panic with ErrCommitUncertain]

    backup -->|Error| discard[Discard incomplete backup]
    discard -->|Success| failed
    discard -->|Error| cleanupPanic[Panic with ErrBackupCleanup]
    write -->|Error| rollback[Withdraw: validate and replay backup]
    unlink -->|Error| rollback
    rollback -->|Success| failed[Set WriteTime and return ErrCommit]
    rollback -->|Error| panicnode[Panic with ErrRollback]
```

Each attempt removes itself from `ongoingTxn` when `Process` exits, including
error and panic paths. The diagram shows that removal explicitly on the retry
path. Returning or panicking also releases the manager's run lock.

ReadTime marks the start of the attempt, before storage reads. ValidateTime is set
after private execution. WriteTime stays at a sentinel value until writes or
rollback finish. Read-only success also sets WriteTime.

Only a bare `ErrConflict` triggers retry. The same Command objects execute again
with fresh transaction state. The exclusive fallback executes once. Successful
outcomes are returned in command order.

### Backups and recovery

Each transaction stores its original target states in `.occ/<txnID>.jsonl`.
Commit records each target's original state, then syncs the complete backup
before the first adapter write or delete. It skips deletions of absent targets.
Commit removes the backup after the last change.

`Withdraw` validates all complete JSONL records before restoring any target.
It then reads the file again, writing back original values or deleting targets
that were originally absent. The last partial line is ignored. The backup is
kept if a restore operation fails. On the next attempt, restore starts from
the beginning, so adapter writes and deletes must be idempotent.

`NewManager` acquires the `.occ` lock and runs `Recovery` before serving
transactions. A fatal storage panic marks the manager as needing recovery.
Restart with the same adapter, working directory, and storage. The old
journal format is unsupported.

The core syncs backup files. Power-loss recovery also depends on directory
sync support and on the adapter persisting its changes. Windows skips directory
sync and supports process restart recovery only.

## Source

- [Memory manager entry point](../occ/main.go)
- [Shared manager](../internal/manager.go) and [configuration](../internal/config.go)
- [Private Context](../internal/context.go)
- [Transaction state](../internal/transaction.go)
- [Execution and retries](../internal/core/process.go)
- [In-memory timestamps and registration](../occ/coordinator.go)
- [Validation and history cleanup](../internal/core/validate.go)
- [Commit, rollback, and recovery](../internal/core/commit.go)
- [Directory ownership lock](../internal/lock.go)
