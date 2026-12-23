# Scaling RedDB: Primary + Read Replicas

PLAN.md Phase 11.1. The first production-grade topology is **single writer + N async read replicas**. Synchronous quorum is opt-in (`ack_n`) once chaos-tested.

## Topology

```
                   ┌──────────────┐
   writes  ───────▶│   primary    │
                   │  (leases)    │──┐
                   └──────┬───────┘  │ remote backend
                          │          │ (S3, R2, FS, HTTP)
            WAL pull RPC  │          ▼
       ┌──────────────────┼─────────────────────────┐
       ▼                  ▼                          ▼
  ┌──────────┐      ┌──────────┐               ┌──────────┐
  │ replica1 │      │ replica2 │     ...       │ replicaN │
  └──────────┘      └──────────┘               └──────────┘
       ▲                                            ▲
       └────────── stale reads ──── load balancer ─┘
```

Exactly one primary holds the writer lease (PLAN.md Phase 5.2 / 11.2). Replicas pull WAL records via the gRPC `pull_wal_records` RPC and ack via `ack_replica_lsn`.

## Read semantics

| Path | Guarantee |
|------|-----------|
| Read on primary | Read-your-writes (linearizable). |
| Read on replica | Stale (eventual consistency). Replicas may serve data that's milliseconds-to-seconds behind primary. |
| Read on replica with `applied_lsn >= required_lsn` check | Read-your-writes when the client passes `required_lsn` (Phase 11.1 readiness contract; client SDK helper). |

Every response can carry an `observed_lsn` for clients that need to wait for catch-up.

## When to add a replica

| Symptom | Diagnosis | Action |
|---------|-----------|--------|
| Read CPU saturating primary | Read fan-out exceeds primary capacity | Add a replica behind a read-only DNS / load balancer. |
| Backup window stretches into peak hours | Primary's I/O competes with reads | Move scheduled exports to a replica. |
| Need cross-region read latency | Replica close to readers | Deploy replica in target region with `region` field in handshake. |
| Need DR posture | Survive primary loss | At least 2 replicas in distinct failure domains. |

**Do you run a single server now?** Its database can't be started with `--role primary`.
First [move the rows to a primary](../reference/limitations.md#known-issues), see
"A database created by a single server can't be started as a primary".

## When NOT to add a replica

- Write-heavy workload — replicas don't help; they increase WAL fanout cost on primary.
- Sub-second consistency requirement — async replication can drift. Use primary directly or wait on `applied_lsn`.
- Strong durability required — set `RED_PRIMARY_COMMIT_POLICY=ack_n=N` so commits block until N replicas durable. **Increases write latency**; budget accordingly.

## Lag monitoring

Per-replica metrics on the primary:

```
reddb_replica_count
reddb_replica_ack_lsn{replica_id="..."}
reddb_replica_lag_records{replica_id="..."}     # current_lsn - last_acked_lsn
reddb_replica_lag_seconds{replica_id="..."}     # now - last_seen_at
reddb_replica_apply_errors_total{kind="gap|divergence|apply|decode"}
```

Alert thresholds (suggested, tune per workload):

| Metric | Warn | Crit |
|--------|------|------|
| `reddb_replica_lag_records` | 1000 | 100000 |
| `reddb_replica_lag_seconds` | 30s | 300s |
| `reddb_replica_apply_errors_total{kind="divergence"}` | 0 (any) | 0 (any) — page immediately |

Replica-side `apply_health` is in `/admin/status` under `replica.apply_health`. Possible values: `healthy`, `connecting`, `stalled_gap`, `divergence`, `apply_error`.

## Bootstrapping a new replica

**Only with up to 700 MB of rows on the primary.** With more rows, we don't advise building a new replica until this is fixed. Don't copy the primary's data folder to make a replica: deleted rows can come back on it, without an error.

1. Provision the volume. Check that the primary has free memory of about 11 times the size of the rows. If it doesn't, the operating system can stop it.
2. Set `REDDB_GRPC_MAX_MESSAGE_BYTES=4000000000` on the primary and on the new replica, and restart the primary once. Without it, a new replica can't start when the primary has about 10 MB of rows or more. See [Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).
3. Set the role and the address of the primary, with the options or with the variables:

   ```bash
   red replica --primary-addr http://<primary>:55055 --path /data/data.rdb
   # or
   REDDB_NODE_ROLE=replica REDDB_PRIMARY_ADDR=http://<primary>:55055 \
     red server --path /data/data.rdb
   ```

   Other names, such as `RED_REPLICATION_MODE` or `RED_PRIMARY_ADDR`, are ignored: the
   server then starts alone, with an empty database, and accepts writes.
4. Boot with an empty folder. Watch `replica.apply_health` in `/admin/status` until it says `healthy`. If the field is missing, the server isn't a replica.
5. Add to the read load balancer once it is `healthy` and `lag_seconds < threshold`.

## Commit policies

Set via `RED_PRIMARY_COMMIT_POLICY` (default: `local`):

| Policy | Behavior |
|--------|----------|
| `local` | Commit returns after local WAL fsync. Default. No replica blocking. |
| `remote_wal` | Rejected before mutation: remote WAL acknowledgement is not implemented. |
| `ack_n=N` | Waits for N distinct replicas to acknowledge the committed logical LSN. `RED_REPLICATION_ACK_TIMEOUT_MS` defaults to 5000 ms. A missed threshold always returns an error; `RED_COMMIT_FAIL_ON_TIMEOUT` no longer permits success. `N=0` is equivalent to `local`. |
| `quorum` | Requires a primary with a synchronous quorum configuration and waits for its commit watermark. An asynchronous configuration is rejected before mutation. |

SQL requests through the shared query executor wait for their own commit position. An explicit transaction retains its requested durability and waits at `COMMIT`; staging DML does not wait. A later request cannot weaken that requirement. `AckN` and `Quorum` are not interchangeable and cannot be mixed within a transaction or used to replace one another as the configured floor.

A timeout returns `commit_uncertain` with the local LSN (HTTP 504, gRPC `DEADLINE_EXCEEDED`, SQLSTATE `08007`). The source commit is already durable; this is not a rollback. Check the committed outcome or use application idempotency before retrying. Rust consumers matching `RedDBError` exhaustively must handle the new `CommitUncertain` variant.

**Don't claim "synchronous replication" in marketing until `ack_n` is wired into every public mutation surface and chaos-tested.**

## Region awareness

Replicas declare their region at handshake (`region` field). Tracked per-replica in `/admin/status`. Future quorum policies can require N-of-M from distinct regions; today this is informational.

## Failover

See [`runbook.md` §3](runbook.md#3-failover-and-promotion). RedDB v1 ships **manual** promotion only. Automatic promotion needs:

- A consensus layer (or accepted leader-election service like etcd / Consul).
- Proven safety contracts under partition and clock-skew chaos.

Both planned post-v1.0.
