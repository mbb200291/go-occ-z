# Redis transaction container

Each process keeps its own working directory and undo backups. The target
adapter controls the storage format and location. Keep the caller-owned
[go-redis/v9](https://github.com/redis/go-redis) client open until all
transactions have finished.

## Standalone Redis

Services that operate on the same targets must use the same Redis primary,
database, prefix and target names. Existing v0.3.0 clients and keys need no
changes.

```go
client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
defer client.Close()

manager, err := redisocc.NewManager(adapter, "occ:vm", client)
if err != nil {
    return err
}
```

## Redis Cluster

```go
client := redis.NewClusterClient(&redis.ClusterOptions{
    Addrs: []string{"127.0.0.1:7000", "127.0.0.1:7001", "127.0.0.1:7002"},
})
defer client.Close()

manager, err := redisocc.NewClusterManager(adapter, "occ:vm", client)
if err != nil {
    return err
}
```

Use a nonempty namespace without `{` or `}`. The manager adds the hash tag.
All services that can touch the same targets must share the cluster,
namespace and target names. Different namespaces do not detect each other's
conflicts, even if Redis assigns them to the same slot.

| Purpose | Standalone prefix `occ:vm` | Cluster namespace `occ:vm` |
| --- | --- | --- |
| Logical clock | `occ:vm:clock` | `{occ:vm}:clock` |
| Active attempts | `occ:vm:ongoing` | `{occ:vm}:ongoing` |
| Writers | `occ:vm:previous` | `{occ:vm}:previous` |
| Exclusive admission | `occ:vm:exclusive` | `{occ:vm}:exclusive` |
| Attempt records | `occ:vm:txn:<id>` | `{occ:vm}:txns` |

Each Cluster script declares all five keys in one slot. A shared hash holds
fields such as `<id>:readTime` and `<id>:writeSet`. Cleanup removes only the
selected attempt's fields. One primary handles the entire namespace. To
spread load across primaries, use separate namespaces only for independent
sets of targets. Cross-slot transactions are unsupported.

**Switching modes** requires a coordinated cutover. Stop all services, drain
active transactions and resolve interrupted attempts before switching every
service to the new layout together. The two layouts do not coordinate with
each other, even when you pass the same string to both constructors.

## Coordination

The manager disables transport retries for its Lua commands. Cluster clients
can follow `MOVED` and `ASK` redirects. A partially migrated slot may return
`TRYAGAIN` for a multi-key script. Do not assume live resharding will be
uninterrupted. Handle an unconfirmed Finish as described below. Other commands
on the same client keep their configured retry policy.

Standalone stores each attempt at `<prefix>:txn:<id>`. Both modes track
`readTime`, `validateTime`, `writeTime` and `writeSet`. Fields appear as the attempt progresses. The write set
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
Cluster routing does not protect against a promoted replica missing coordination
state. Quiesce all writers and reconcile before resuming after state loss.

An adapter that times out must ensure its old request cannot overwrite a later
rollback. A lost reply after commit requires reconciliation before resubmission.

Use a dedicated prefix or namespace and disable eviction on every node. Loss of Redis
state or failover to a replica missing an acknowledged write can invalidate
coordination while services are running.

## Test

On Linux or macOS, set either variable or both. Standalone tests start a
temporary Redis server on a private Unix socket. Cluster tests need
`redis-server` and `redis-cli` (Redis 7 or later) in the same directory.
They start three disposable primaries on loopback and migrate one test slot.
No existing cluster is required.

```sh
bin="$(dirname "$(command -v redis-server)")"
OCC_REDIS_BIN="$bin" OCC_REDIS_CLUSTER_BIN="$bin" go test -race -v -count=1 ./redisocc
```
