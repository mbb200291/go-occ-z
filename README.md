[![Unit tests](https://github.com/mbb200291/go-occ-z/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/mbb200291/go-occ-z/actions/workflows/test.yml)
[![Go 1.25+](https://img.shields.io/badge/Go-1.25%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![Go Reference](https://pkg.go.dev/badge/github.com/mbb200291/go-occ-z/occ.svg)](https://pkg.go.dev/github.com/mbb200291/go-occ-z/occ)
[![Release](https://img.shields.io/github/v/release/mbb200291/go-occ-z)](https://github.com/mbb200291/go-occ-z/releases)
[![MIT License](https://img.shields.io/badge/License-MIT-blue)](LICENSE)
[![Coverage snapshot 90.8%](https://img.shields.io/badge/Coverage%20snapshot-90.8%25-brightgreen)](.github/workflows/test.yml)

# go-occ-z

A lightweight transaction manager for Go. It uses optimistic concurrency control
to avoid transaction conflicts before commit and journal file machanism to ensure commit atomicity.
It provides
[repeatable read](https://en.wikipedia.org/wiki/Isolation_(database_systems)#Repeatable_reads)
isolation for transactions through the same manager.

## Features

- Supports custom create, update, and delete operations on application objects.
- Allows transactions to run concurrently with automatic conflict retries.
- Leverage journal file machanism to preserve atomicity when a commit fails.

![OCC architecture](docs/assets/architecture.svg)

The in-memory manager uses a concurrent skip list to keep transactions in timestamp order ([skipmap](https://github.com/zhangyunhao116/skipmap/tree/v0.10.1)).

[Architecture details](docs/architecture.md) · [CMU OCC lecture](https://15445.courses.cs.cmu.edu/fall2024/schedule.html)

## Conflict check

Before committing, a transaction checks its target keys against each writer
that entered validation before it. A writer finishes when its commit or rollback completes.

| When did the earlier writer finish? | When does the current transaction pass this check? |
| --- | --- |
| Before the current transaction began reading | Always. The transactions can use the same keys. |
| During the current transaction’s read phase, by the time it enters validation | The current transaction’s read set is disjoint from the earlier writer’s write set. |
| Still active when the current transaction enters validation | Both the current transaction’s read set and its write set are disjoint from the earlier writer’s write set. |

Each row below the current transaction shows a different possible timeline for
the earlier writer. `R` marks the start of reading, `V` validation, and `F` completion.

```text
                        time ->
Earlier writer, case 1  V------F
Earlier writer, case 2        V--------------F
Earlier writer, case 3                    V-------------F
Current transaction                 R---------------V------F
```

For example, if both transactions increment the same counter, the second must
retry if it read the counter while the first was still writing it.

## Quick start

```sh
go get github.com/mbb200291/go-occ-z/occ
```

Create one manager at startup with your storage adapter and share it across
goroutines. A call to `Run` executes its commands in order as one transaction.

This example shows a command that creates a missing counter with a value of 1
or increments an existing `int` counter. It uses a storage adapter you provide.

```go
import (
    "fmt"

    "github.com/mbb200291/go-occ-z/occ"
)

type Increment struct{ Target string }

func (c Increment) Execute(ctx occ.Context) (any, error) {
    value, exists, err := ctx.ReadData(c.Target)
    if err != nil {
        return nil, err
    }

    count := 0
    if exists {
        var ok bool
        count, ok = value.(int)
        if !ok {
            return nil, fmt.Errorf("target %q: expected an int counter", c.Target)
        }
    }

    count++
    if err := ctx.SetData(c.Target, count); err != nil {
        return nil, err
    }
    return count, nil
}

func runExample(adapter occ.TargetAdapter) (any, error) {
    manager, err := occ.NewManager(adapter)
    if err != nil {
        return nil, err
    }
    outcomes, err := manager.Run([]occ.Command{Increment{Target: "counter"}})
    if err != nil {
        return nil, err
    }
    return outcomes[0], nil
}
```

## Transaction history

Set `occ.Config{History: store}` to archive committed writes in your own
`occ.HistoryStore`. Use `RunWithResult` to obtain the transaction ID and
`RestoreBefore` to restore its original values in a new checked transaction.
See [history and recovery](docs/history.md) for store routing, retries and Redis.

## Redis coordination (experimental)

Use `occ.NewManager` for goroutines in one process. Use `redisocc.NewManager`
when several services update the same storage through their adapters.

```sh
go get github.com/mbb200291/go-occ-z/redisocc
```

```go
// Import github.com/redis/go-redis/v9 and github.com/mbb200291/go-occ-z/redisocc.
client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
defer client.Close() // Keep the client open for the service lifetime.

manager, err := redisocc.NewManager(adapter, "occ:vm", client)
if err != nil {
    return err
}
```

For Redis Cluster, pass a `*redis.ClusterClient` to
[`redisocc.NewClusterManager(adapter, "occ:vm", client)`](redisocc/README.md#redis-cluster).
The manager tags all coordination keys for one namespace into one slot.
Use the same deployment, mode, database, namespace and target names across
services accessing the same storage. Standalone keys stay unchanged.
Disable eviction. Give each process its own working directory for undo backups.
Redis coordinates transactions while the adapter stores the actual data.

Recovery across services is manual. Automatic failover is unsupported.
If `errors.Is(err, redisocc.ErrFinish)` is true, stop submissions and check
the storage before retrying. See [Redis recovery](redisocc/README.md#interrupted-processes).

## How to integrate

- Implement `occ.Command`. Its `Execute(ctx occ.Context) (any, error)` method
  defines one operation and returns its result.
- Implement `occ.TargetAdapter`. Its `Read`, `Write`, and `Delete` methods
  access storage. `Serialize` and `UnSerialize` convert values for backup and recovery.
- Use the `occ.Context` passed to `Execute` to read and stage changes.
- Call `occ.NewManager(adapter)` at startup. Use `Run` for concurrent
  transactions or `RunExclusive` to run a transaction on its own.

### Context

- `ReadData(key)` returns `(value, exists, error)`. Propagate any read error before
  checking `exists`. OCC tracks reads of missing keys too.
- `SetData(key, value)` creates or replaces the value at commit. To update only
  an existing key, call `ReadData` in the same transaction and call `SetData` only if `exists` is true.
- `DeleteData(key)` stages a deletion. Deleting a missing key succeeds.

Commands in the same transaction see each other's staged changes. Use Context
only during `Execute`. A conflict can cause OCC to rerun a command with a fresh
Context, so avoid external side effects in `Execute`. `Run` returns successful
outcomes in command order. If `Execute` returns an error, the attempt ends before
conflict validation. An error such as “already exists” can reflect an uncommitted write.

### Storage adapter

```go
type TargetAdapter interface {
    Read(key string) (any, bool, error)
    Write(key string, value any) error
    Delete(key string) error
    Serialize(value any) ([]byte, error)
    UnSerialize(data []byte) (any, error)
}
```

- `Read` must see completed writes and deletions. Return `(nil, false, nil)` only
  when the key is absent. Return an error if the read fails. A false report of
  absence during backup can cause rollback to delete an existing value.
  Return an independent copy of mutable values.
- OCC compares key strings. Use one key per target across all commands
  (for example, normalize `a` and `./a` before calling Context methods).
  Adapter writes and deletes can run concurrently and must preserve unrelated targets.
- If a decision depends on which items belong to a collection, read a shared
  index key. Update that key in every transaction that adds or removes a member.
- `Write` creates or replaces a value. `Delete` succeeds if it is already absent.
  Both must be safe to repeat because recovery can replay an interrupted rollback.
- Keep the serialization format readable across restarts. For power-loss recovery,
  the adapter must persist changes before returning success.

## Retries and recovery

`Run` retries conflicts, then tries once exclusively. Use `RunExclusive` to
start exclusively. The default is 32 retries with delays from 1 ms to 100 ms
and no jitter. Override these with `occ.Config{Retry: &options}` if needed.

`NewManager` holds the working directory's `.occ` lock until process exit
and restores pending `.occ/<txnID>.jsonl` backups before returning. Keep the
working directory, `.occ`, storage, and adapter together. See the
[release notes](CHANGELOG.md) for API and backup format compatibility.

If backup preparation fails, OCC discards the incomplete backup before returning
`ErrCommit`. A cleanup failure raises `ErrBackupCleanup` and requires a restart.
The targets are still unchanged. If a write fails but rollback succeeds, `Run` returns `ErrCommit`. A panic
with `ErrRollback` or `ErrCommitUncertain` calls for a restart with the same
storage and working directory. If an adapter panics during commit or rollback, the manager raises a
`*occ.StoragePanicError` with the phase and original panic value and requires a restart. The manager rejects later attempts with
`ErrRecoveryRequired`. External readers can see intermediate writes.
On Windows, OCC skips directory sync, so power-loss durability is unavailable.

### When a commit result is uncertain

1. Stop accepting transactions and let in-flight requests finish. Keep the
   original error, request ID if available, storage, and `.occ` backups.
2. Resolve the storage error, then restart with the same working directory
   and adapter. Resume only after startup recovery succeeds.
3. Check the affected targets against the request and any application records.
   Resubmit only if you can confirm the operation was not applied. If the
   result is still unclear, reconcile it before retrying.

[Recovery validation](docs/recovery-validation.md)

## Demo and benchmark

The [matrix lifecycle demo](https://github.com/mbb200291/go-occ-z-usecase/tree/main/matrix-lifecycle)
compares OCC and direct writes using the same parallel create/delete workload.
Each cell is hit three times and should return to empty. Direct writes can lose
hits when transactions overlap. From the demo directory, run:

```sh
go run . -n 2 -workers 12
go run . -n 2 -workers 12 -no-occ
```

[JSONL benchmarks](docs/benchmarks.md) cover sequential versus parallel OCC
and the added latency of the undo backup.

[Release notes](CHANGELOG.md) · [MIT license](LICENSE)
