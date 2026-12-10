<!-- pohw-badges:start -->
[![PoHW Editing Evidence Score](https://raw.githubusercontent.com/mbb200291/go-occ-z/pohw-badges/editing.svg)](https://github.com/mbb200291/go-occ-z/blob/pohw-badges/REPORT.md) [![PoHW Monitored Coverage](https://raw.githubusercontent.com/mbb200291/go-occ-z/pohw-badges/coverage.svg)](https://github.com/mbb200291/go-occ-z/blob/pohw-badges/REPORT.md)
<!-- pohw-badges:end -->

# go-occ-z

Optimistic concurrency control for Go, using backward validation.
Based on [CMU Lecture #18](https://15445.courses.cs.cmu.edu/fall2024/schedule.html).

Under development. Not ready for production.

## Quick start

Implement a `TargetAdapter` for your storage, then share one manager across goroutines.
Each `Run` executes its commands as one transaction. Commands read and write through
Context and return their result directly.

This command increments an `int64` counter. A missing counter starts at zero.

```go
import (
    "fmt"

    "github.com/mbb200291/go-occ-z/occ"
)

type Increment struct{ Target string }

func (c Increment) Execute(ctx occ.Context) (any, error) {
    data, exists, err := ctx.ReadData(c.Target)
    if err != nil {
        return nil, err
    }
    var value int64
    if exists {
        var ok bool
        value, ok = data.(int64)
        if !ok || value == int64(1<<63-1) {
            return nil, fmt.Errorf("target %q: invalid counter or overflow", c.Target)
        }
    }
    if err := ctx.SetData(c.Target, value+1); err != nil {
        return nil, err
    }
    return value + 1, nil
}

func incrementCounter(adapter occ.TargetAdapter) error {
    manager, err := occ.NewManager(adapter)
    if err != nil {
        return err
    }
    outcomes, err := manager.Run([]occ.Command{Increment{Target: "counter"}})
    if err != nil {
        return err
    }
    fmt.Println(outcomes[0])
    return nil
}
```

Create the manager once and reuse it. Results follow command order. Return
`nil, nil` when a command has no result.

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
Command and storage errors are returned without retrying. Use `manager.ExcRun(commands)`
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
