# Scaling RedDB: Primary + Read Replicas

One server accepts the writes, and any number of replicas serve reads. By default, a write
doesn't wait for the replicas. You can change that with a [commit policy](#commit-policies).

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

Replicas pull WAL records via the gRPC `pull_wal_records` RPC and ack via `ack_replica_lsn`.

## Read semantics

| Path | Guarantee |
|------|-----------|
| Read on the primary | You see your own writes. |
| Read on a replica | The newest changes can be missing for a moment. In our test, 4 of 40 reads directly after a write didn't find the new row. |
| gRPC call `QueryCausal` on a replica, with the `bookmark` of the write | You see your own writes. The replica waits until it has this write, or returns `DEADLINE_EXCEEDED`. In the same test, all 40 reads found the row. |

The answer to a write over HTTP `/query` contains the `bookmark`. See
[`QueryCausal`](../api/grpc.md) for its parameters. HTTP has no such read.

## When to add a replica

| Symptom | Diagnosis | Action |
|---------|-----------|--------|
| Read CPU saturating primary | Read fan-out exceeds primary capacity | Add a replica behind a read-only DNS / load balancer. |
| Exports slow down the primary | They compete with reads for the disk | Export outside your busy hours. Don't export from a replica: [a read of a large table can miss rows there](../reference/limitations.md#known-issues). |
| Need cross-region read latency | Replica close to readers | Run a replica in that region. |
| Need DR posture | Survive primary loss | At least 2 replicas in distinct failure domains. |

**Do you run a single server now?** Its database can't be started with `--role primary`.
First [move the rows to a primary](../reference/limitations.md#known-issues), see
"A database created by a single server can't be started as a primary".

## When NOT to add a replica

- Write-heavy workload — replicas don't help; they increase WAL fanout cost on primary.
- Sub-second consistency requirement — async replication can drift. Use primary directly or wait on `applied_lsn`.
- A write must be on several servers before you get the answer — set `RED_PRIMARY_COMMIT_POLICY=ack_n=N`. Each write then takes longer. Check [which writes wait](../deployment/replication.md#which-writes-wait).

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
   server then starts alone, with an empty database, and accepts writes. After v1.62.26,
   the server names these two in a warning when it starts.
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

Not every write waits: see [Which writes wait](../deployment/replication.md#which-writes-wait). SQL requests wait for their own commit position. An explicit transaction retains its requested durability and waits at `COMMIT`; staging DML does not wait. A later request cannot weaken that requirement. `AckN` and `Quorum` are not interchangeable and cannot be mixed within a transaction or used to replace one another as the configured floor.

A timeout returns `commit_uncertain` with the local LSN (HTTP 504, gRPC `DEADLINE_EXCEEDED`, SQLSTATE `08007`). The source commit is already durable; this is not a rollback. Check the committed outcome or use application idempotency before retrying. Rust consumers matching `RedDBError` exhaustively must handle the new `CommitUncertain` variant.

## Failover

See [`runbook.md` §3](runbook.md#3-failover-and-promotion). You promote a replica by hand.
