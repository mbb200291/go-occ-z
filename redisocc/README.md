# Redis transaction container

Services that operate on the same targets use one Redis primary and the same
key prefix. Each process keeps its own working directory and undo backups.
The target adapter controls the storage format and location.

Pass a [go-redis/v9](https://github.com/redis/go-redis) client connected to the primary.
Keep it open until all transactions have finished.

```go
client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
defer client.Close()

manager, err := redisocc.NewManager(adapter, "occ:vm", client)
if err != nil {
    return err
}
```

The manager runs its Lua commands with automatic retries disabled. Other
commands on the same client keep their configured retry policy.

Each attempt has a hash at `<prefix>:txn:<id>` with `readTime`, `validateTime`,
`writeTime` and `writeSet`. Fields appear as the attempt progresses. The write set
is a JSON array of base64-encoded target names. The `ongoing` sorted set orders
attempts by read time so cleanup can find the oldest reader. The `previous`
set holds writer IDs. Lua checks earlier writers and publishes a new writer
in the same script, so iteration order does not affect the decision.
Validation returns only the timestamp and `pass` or `conflict`. Comparison
stops at the first conflict, though `SMEMBERS` loads all writer IDs up front.

The previous prototype used a sorted set for `previous`. Before switching
formats, stop all clients and resolve pending transactions. Restart all
services together with a fresh shared prefix.

`RunExclusive` reserves admission for the prefix, waits for admitted attempts
to finish, and runs one fresh attempt. `Run` uses the same path after its last
validation conflict. New readers and writers wait while the reservation is held.

## Interrupted processes

Coordination keys have no TTL. An interrupted attempt can therefore keep a
later exclusive request waiting, which also blocks new attempts for that prefix.
This includes a process that dies while holding the exclusive reservation.

If the manager cannot confirm `Finish`, it returns `redisocc.ErrFinish` with
the attempt ID and underlying error. Check with `errors.Is`. Storage processing
has already ended. A successful write can be visible even though `Run` returned
an error. If commit also failed, the returned error includes `occ.ErrCommit`.
The affected manager rejects new attempts with `occ.ErrRecoveryRequired`.
Other processes and already admitted attempts can still be active.

1. Stop submissions across the prefix. Record the attempt ID, application
   request ID and error. Preserve every service's working directory.
2. Quiesce all writers, including outstanding adapter requests. Confirm that
   no old process can resume writes. A timeout alone is insufficient.
3. Restore Redis connectivity and storage. Run startup recovery with each
   original adapter and working directory while traffic stays paused.
4. Check the affected targets against application records. Redis history can
   be purged, so a missing transaction hash alone cannot prove rollback.
5. After reconciliation, retire stale coordination state and restart all
   services together on a fresh shared prefix. Retry a request only after
   confirming it had no effect.

Automatic failover and automatic takeover of abandoned attempts are unsupported.

An adapter that times out must ensure its old request cannot overwrite a later
rollback. A lost reply after commit requires reconciliation before resubmission.

Use a dedicated prefix on a single primary with eviction disabled. Loss of Redis
state or failover to a replica missing an acknowledged write can invalidate
coordination while services are running.

## Test

On macOS or Linux, point `OCC_REDIS_BIN` to a directory containing `redis-server`. The tests start a temporary server on a private Unix socket.

```sh
OCC_REDIS_BIN="$(dirname "$(command -v redis-server)")" go test -race -v -count=1 ./redisocc
```
