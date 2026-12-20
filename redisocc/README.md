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
For manual recovery, stop the services, establish that old writes have stopped,
restore outstanding backups with their original adapter and working directories,
and reconcile the targets before clearing stale Redis state and resuming service.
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
