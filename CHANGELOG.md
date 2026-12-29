# Changelog

## Unreleased

- Add opt-in transaction history, publication retries and checked
  `RestoreBefore` for memory and Redis managers. Use keyed `occ.Config`
  literals when upgrading. Drain pending journals before downgrading.
  See [transaction history](docs/history.md).

- Add experimental [Redis Cluster coordination](redisocc/README.md#redis-cluster)
  via `redisocc.NewClusterManager`. Each namespace uses a single hash slot.
  Automatic failover and cross-slot transactions remain unsupported.
- Preserve the standalone `redisocc.NewManager` API and v0.3.0 Redis key format.
  Stop and reconcile all services before switching coordination modes.

## v0.3.0

- Add experimental [Redis coordination](redisocc/README.md) for multiple
  Go processes sharing target storage. Lua validates read and write sets
  and coordinates exclusive attempts on a single primary.
- Keep the in-memory `occ.NewManager` API and the v0.2.0 backup format.
  Each service needs its own persistent working directory.
- Return `redisocc.ErrFinish` when Redis completion cannot be confirmed.
  The affected manager rejects subsequent attempts until restart.
  Reconcile storage before resubmission. Cross-service recovery is manual.

## v0.2.0

- `Context.ReadData(key)` replaces `GetData` and returns `(value, exists, error)`.
  Reads of missing keys participate in conflict validation. `SetData` returns an
  error and stages a create or update. `DeleteData` stages a deletion.
- Adapters must update `Read` to report existence and implement `Delete`.
  `Write` creates or replaces a target. Both `Write` and `Delete` must be safe
  to replay during recovery. Deleting an absent target succeeds.
- Each transaction saves the original target states in one JSONL backup and
  syncs it once before the first storage change. Removing the backup commits
  the transaction. This format is incompatible with the v0.1.0 journal.
- An adapter panic during commit or rollback raises `*occ.StoragePanicError`
  with the phase and original panic value. After a storage panic, a failed
  rollback, or an uncertain commit, the manager rejects new attempts with
  `ErrRecoveryRequired`. Restart with the same storage and working directory.

### Upgrading from v0.1.0

Stop accepting transactions and let active transactions finish. Restart v0.1.0
with the same working directory and storage to run recovery. Once recovery
succeeds, confirm that no `.occ/<txnID>/journal` files remain, then stop the
old process and start v0.2.0.
