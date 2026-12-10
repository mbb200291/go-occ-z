[![Unit tests](https://github.com/mbb200291/go-occ-z/actions/workflows/test.yml/badge.svg?branch=dev)](https://github.com/mbb200291/go-occ-z/actions/workflows/test.yml)

# go-occ-z

- Optimistic concurrency control for Go, using backward validation.
  Based on [CMU Lecture #18](https://15445.courses.cs.cmu.edu/fall2024/schedule.html).
- JSONL backups support transaction rollback and recovery.

Early release. Production use requires further validation.

## How it works

![OCC architecture](docs/assets/architecture.svg)

Transactions read data, compute private changes, check for conflicts, and commit.
The containers track active attempts and earlier transactions. Reads happen on
demand during computation. Conflicts retry with fresh state.

[Architecture details](docs/architecture.md)

## Quick start

```sh
go get github.com/mbb200291/go-occ-z/occ
```

Requires Go 1.25 or newer.

Implement a `TargetAdapter` for storage and a `Command` for each operation.
Share one manager across goroutines. Each `Run` executes its commands as one transaction.

This example runs two XOR commands concurrently on an existing `bit` target.
The adapter stores it as a `uint8`, initially `0`. After both transactions succeed,
its value is `0 ^ 1 ^ 1 = 0`.

```go
import (
    "errors"
    "fmt"

    "github.com/mbb200291/go-occ-z/occ"
)

type XOR struct {
    Target string
    Mask   uint8
}

func (c XOR) Execute(ctx occ.Context) (any, error) {
    data, exists, err := ctx.ReadData(c.Target)
    if err != nil {
        return nil, err
    }
    value, ok := data.(uint8)
    if !exists || !ok {
        return nil, fmt.Errorf("target %q: expected uint8", c.Target)
    }
    value ^= c.Mask
    if err := ctx.SetData(c.Target, value); err != nil {
        return nil, err
    }
    return value, nil
}

func xorTwice(adapter occ.TargetAdapter) error {
    manager, err := occ.NewManager(adapter)
    if err != nil {
        return err
    }
    done := make(chan error, 2)
    for range 2 {
        go func() {
            _, err := manager.Run([]occ.Command{XOR{Target: "bit", Mask: 1}})
            done <- err
        }()
    }
    return errors.Join(<-done, <-done) // Wait for both transactions.
}
```

Each goroutine starts a separate transaction. If they conflict, OCC retries.
Commands passed together to a single `Run` execute sequentially in one transaction.

### Context during execution

- `ReadData(target)` returns `(value, exists, error)`. If the target
  is missing, it returns `(nil, false, nil)`. OCC also tracks reads
  that find a target missing.
- `SetData(target, value)` saves the new value in the transaction.
  At commit, OCC creates the target or replaces its value.
- `DeleteData(target)` marks the target for deletion. At commit, if
  the target is already missing, OCC skips it and saves no backup for it.

Commands in one transaction share the staged values. After `DeleteData`,
`ReadData` reports that the target is absent. A later `SetData` makes it present
again. Changes reach storage during commit after validation.

## Implement Command

Implement `Execute`, as shown by `XOR` above:

```go
type Command interface {
    Execute(ctx occ.Context) (any, error)
}

var _ occ.Command = XOR{}
```

- Return an outcome or `nil`. `Run` returns successful outcomes in command order.
- Propagate errors. Commands may retry, so keep transaction data in Context
  and avoid external side effects.
- Shared command instances must be safe for concurrent use.

## Implement TargetAdapter

```go
type TargetAdapter interface {
    Read(target string) (any, bool, error)
    Write(target string, value any) error
    Delete(target string) error
    Serialize(value any) ([]byte, error)
    UnSerialize(data []byte) (any, error)
}
```

- Use the same target key for the same data. `Read` returns `(nil, false, nil)`
  for an absent target and returns independent copies of mutable data.
- Adapter methods may run concurrently and must preserve unrelated targets.
- `Write` and `Delete` must be idempotent. If rollback is interrupted, recovery
  starts from the beginning of the backup and may repeat either operation.
  Writing the same value again must leave the target in the same state.
  Deleting an already absent target must succeed.
- For recovery after power loss, sync storage changes before returning success.
  For file storage, sync file contents when writing and the parent directory
  when creating or deleting files.
- Serialization must preserve the original value for restoration after a restart.

## Options

Validation conflicts retry automatically, then fall back to one exclusive attempt.
Command and storage errors are returned without retrying. Use `manager.RunExclusive(commands)`
to wait for active calls and execute exclusively from the start.

Defaults: 32 retries, 1ms initial delay, 100ms maximum delay, jitter off.
To override them, pass an optional config (import `time`):

```go
manager, err := occ.NewManager(adapter, occ.Config{
    Retry: &occ.RetryOptions{
        MaxRetries: 5,
        BaseDelay:  time.Millisecond,
        MaxDelay:   100 * time.Millisecond,
        Jitter:     true,
    },
})
```

Provide all numeric fields when overriding. `MaxRetries: 0` goes straight to the
exclusive attempt after the first conflict. Delays require `0 < BaseDelay <= MaxDelay`.

## Create and delete demo

The [matrix lifecycle demo](https://github.com/mbb200291/go-occ-z-usecase/tree/main/matrix-lifecycle)
drops points onto a matrix. Each hit advances a cell through
`absent → 1 → 0 → absent`. It shuffles exactly three hits per cell, runs
them in parallel, and checks the matrix against the expected state after
each round. With OCC, conflicting attempts retry and the final matrix is empty.

From `.worktrees/go-occ-z-usecase/matrix-lifecycle`, compare the same workload:

```sh
go run . -n 2 -workers 12
go run . -n 2 -workers 12 -no-occ
```

The direct mode can lose hits when concurrent requests read the same state.
Its result can vary with scheduling. The demo uses the local OCC checkout
with create and delete support.

## Notes

- Commands may run more than once. Use Context for transaction data, propagate read
  errors, and avoid external side effects. Do not retain the context, modify its
  dependency sets, or call the same manager recursively from a command.
- Startup restores pending transactions from `.occ/<txnID>.jsonl`. Keep
  `.occ` in the same working directory and tied to the same storage.
- A panic with `ErrCommitUncertain` or `ErrRollback` marks the manager as
  needing recovery. Later transaction attempts return `ErrRecoveryRequired`.
  Transactions already in progress may finish. Restart for startup recovery.
- One manager owns each `.occ` directory until process exit; another gets
  `ErrDirectoryInUse`. Separate directories have separate locks, so prevent other
  managers or applications from independently modifying the same data.
## Errors and recovery

Use `errors.Is` for public errors and the underlying adapter/command error.
`ErrIniManager` covers configuration, directory locking, and startup recovery.
`ErrIniTxn` covers empty command lists and nil commands. Adapters and commands
must have non-nil values, including their underlying pointers.

Command errors return `ErrExecute` without commit. Read errors propagated from
`Context.ReadData` also carry `ErrRead`. Commit failures with a successful
rollback return `ErrCommit`. Rollback failure panics with `ErrRollback`.
If backup removal succeeds but directory sync fails, the commit outcome is
uncertain and OCC panics with `ErrCommitUncertain`.

Keep the pending JSONL files for recovery. External readers may see intermediate
writes. Power-loss recovery also requires the adapter to persist its changes.
On Windows, OCC syncs backup files but skips directory sync. Power-loss
durability is unavailable there.

### Handling a recovery panic

On a recovery panic, exit and let your service manager restart the process.
`NewManager` runs recovery at startup. Preserve `.occ`, the working directory,
storage, and adapter serialization format. The old manager holds its lock until exit.

```go
// Imports: errors, log, os, and github.com/mbb200291/go-occ-z/occ.
func runOrExit(mgr occ.Manager, cmds []occ.Command) ([]any, error) {
    defer func() {
        if p := recover(); p != nil {
            if err, ok := p.(error); ok &&
                (errors.Is(err, occ.ErrRollback) || errors.Is(err, occ.ErrCommitUncertain)) {
                log.Printf("Storage failure. Exiting for startup recovery: %v", err)
                os.Exit(1)
            }
            panic(p)
        }
    }()
    return mgr.Run(cmds)
}

func start(adapter occ.TargetAdapter, cmds []occ.Command) ([]any, error) {
    // Call once at startup. NewManager completes recovery before returning.
    mgr, err := occ.NewManager(adapter)
    if err != nil {
        return nil, err
    }
    return runOrExit(mgr, cmds)
}
```

Call `runOrExit` in each transaction goroutine. `os.Exit` stops the process and
skips deferred functions. Ordinary errors return to the caller, who also decides
whether to resubmit requests after recovery.

## Tests

```sh
go test -race -count=1 -timeout=5m ./...
go vet ./...
```

## Benchmark

![File-backed OCC speedup across read/write ratios and target coverage](https://raw.githubusercontent.com/mbb200291/go-occ-z-usecase/main/matrix-demo/benchmark-results/2026-10-31-delay100ms-workers20/file.svg)

An 8 × 8 matrix, one file per target, 20 requests, 20 workers, and a simulated
100ms wait per attempt. X shows the read/write ratio. Y shows target coverage per
request. Values are median sequential time / median parallel time across five runs.
Above 1 means faster. The baseline uses the same OCC Manager with one worker.

[Results, raw data, and configuration](https://github.com/mbb200291/go-occ-z-usecase/tree/main/matrix-demo/benchmark-results/2026-10-31-delay100ms-workers20).

[Architecture](docs/architecture.md) · [Release notes](CHANGELOG.md) · [MIT license](LICENSE)
