# Replication

> [!WARNING]
> Replication is now wired for snapshot bootstrap plus incremental
> logical WAL replay, but it is still an early implementation.
> Treat the primary as the only writer, keep snapshot/WAL retention
> enabled, and validate failover/recovery in staging before calling
> this production-grade multi-writer infrastructure.

> [!IMPORTANT]
> Upgrade from v1.62.23 to v1.62.24 in this order:
>
> 1. Update the replicas. They keep following the v1.62.23 primary.
> 2. Update the primary.
> 3. Copy every replica again, one at a time: stop it, and start it with an
>    empty data directory. A replica made with an older version misses earlier
>    changes of users, rights, definitions and settings, and drops. They are
>    not sent again.
>
> A v1.62.23 replica stops following as soon as a v1.62.24 primary starts. It
> still answers reads, with old data. `/health/ready` answers `503` with the
> reason `replica_apply_error`, and `/replication/status` shows `apply_error`
> and "invalid ChangeRecord binary operation byte 10". Its server log shows
> nothing. Update the replica, then copy it again.

RedDB supports primary-replica replication for read scaling and high availability.

## Architecture

```mermaid
flowchart LR
    W[Write Client] --> P[Primary]
    P -->|WAL Records| R1[Replica 1]
    P -->|WAL Records| R2[Replica 2]
    R1 --> RC1[Read Client]
    R2 --> RC2[Read Client]
```

## Setting Up

### Primary

```bash
red server \
  --path ./data/primary.rdb \
  --role primary \
  --grpc-bind 0.0.0.0:55055 \
  --http-bind 0.0.0.0:5000
```

**Use an empty folder, or one that a primary created.** A database that a single server
created with v1.60.6 or later can't be started with `--role primary`. Its rows aren't lost.
See [how to move them to a primary](../reference/limitations.md#known-issues),
"A database created by a single server can't be started as a primary".

### Before you start a new replica

**Only do this with up to 700 MB of rows on the primary.** With more rows, we don't
advise building a new replica until this is fixed.

To estimate the size, multiply the number of rows by the usual size of the values in one
row. All rows in our tests had about 1,000 characters. We didn't test many small rows, and
the limit can be lower with them.

> **Don't copy the primary's data folder to make a replica.** Rows that were deleted can
> come back on it, without an error. This is only about replicas: a
> [stopped copy](../operations/backup.md) is still the right backup of a single server.

**Check the free memory first.** While the primary sends the copy, it needs about 11
times the size of the rows. If it doesn't have that much free memory, the operating
system can stop it. We measured this with v1.62.23 on Windows, with both servers on one
computer:

| Rows | Time | Peak memory, primary | Peak memory, new replica |
|------|------|----------------------|--------------------------|
| 200 MB | 19 s | 2.3 GB | 1.5 GB |
| 400 MB | 26 s | 4.5 GB | 2.4 GB |
| 700 MB | 46 s | 7.5 GB | 4.2 GB |
| 900 MB | 77 s | 9.7 GB | 5.1 GB |

**Then set this on the primary and on the new replica:**

```bash
REDDB_GRPC_MAX_MESSAGE_BYTES=4000000000
```

If the primary is already running, restart it once with this setting. Then start the
replica.

A new replica gets the whole database from the primary in one message. By default, a
message can have 32 MiB. This message is about twice as large as the data. Don't go by
the size of `data.rdb`: the newest rows can still be in the files next to it.

Without the setting, a new replica of v1.62.23 started with up to 8 MB of rows on the
primary. With 10 MB or more, it stopped with this error:

```text
encoded message length too large: found … bytes, the limit is: 33554432 bytes
```

**Both servers need the setting.** If only the primary has it, the replica stops with
`decoded message length too large`.

With the setting, it worked in our tests with up to 900 MB of rows. With 1 GB it failed in
2 of 2 tries, with `h2 protocol error: error reading a body from connection`. The setting
also raises the limit for [a single row or document](#binary-wal-data-plane).

### Replica

```bash
red replica \
  --primary-addr http://primary-host:55055 \
  --path ./data/replica.rdb \
  --grpc-bind 0.0.0.0:55055 \
  --http-bind 0.0.0.0:5000
```

Recommended topology:

- Primary exposes gRPC for replica streaming and HTTP for ops endpoints
- Replicas expose gRPC for service clients and HTTP for health, query, and observability
- All writes go to the primary

### Authenticated replication

For authenticated primaries, create a dedicated platform principal with only
`cluster:replication:stream` and `cluster:replication:ack` on
`cluster:replication`. Supply its API key and principal name to the replica with
`REDDB_REPLICATION_API_KEY` and `REDDB_REPLICATION_USERNAME`, or the corresponding
`_FILE` variables. Set both values; do not set an inline value and its file
alternative together. These credentials authenticate outbound snapshot, WAL
pull and acknowledgment RPCs. They are separate from client credentials on the
replica and are never inferred from its local login settings.

The principal is also the stable replica ID used for acknowledgments. Use a
distinct principal for each follower, and keep it stable across restarts. An
existing persisted replica ID must agree with this principal; an identity
conflict stops replication and reports `auth_error` rather than forging an ack.

To cut off a replica, delete or disable its principal, or revoke its API key.
That ends its open WAL stream at once. Taking away only
`cluster:replication:stream` stops new streams, but not one that is open.

A fresh replica requires a successful snapshot, including when authentication
is disabled. A successful snapshot persists its WAL position before the
background follower starts, so snapshot rows are not replayed twice.

When upgrading a deployment that replicated KV replacements on 1.46.1,
compare the value and live row count for a frequently updated key on each
replica against the primary. A caught-up replica can contain duplicates from
the older logical WAL. Bootstrap a replacement replica from a fresh primary
snapshot if they differ. Upgrade replicas before the primary so keyed reads
recognize rows superseded by a replicated transaction.

Snapshot and WAL clients use the same bounded gRPC message size as the server
(`REDDB_GRPC_MAX_MESSAGE_BYTES`, default 32 MiB). Physical snapshot hex encoding
increases response size; stores exceeding that limit need an explicitly sized
limit on both ends or an independently validated recovery path. Raising the
limit does not replace recovery, restart and failover verification.

### Users and access rules

Replicas follow the primary's users, API keys, rights, policies, secrets and
vaults, and the column masks, row policies and tenancy of each table. A change
reaches a replica in order with the data. When a user is removed, disabled or
gets another password or role, its sessions end and its open PostgreSQL and
RedWire connections and gRPC streams are closed, on the primary and on every
replica that has received the change.

- Run the same RedDB version on the primary and its replicas.
- Give each replica the vault certificate or passphrase of the primary. Without
  it, a replica cannot read the users. A replica that runs without a vault has
  its own users, and they disappear when it restarts.
- Change users and access rules on the primary. A replica refuses such changes.
- Vault values are sent encrypted, as they are stored. Their keys and tags are
  not encrypted.
- Users, rights and secrets are sent encrypted, as one record. Together they
  can take about 30 MiB, the same limit as for one row. A primary refuses a
  change that would exceed this.
- A replica that cannot apply a change stops following and reports
  `503` on `/health/ready`. Do not send reads to it.

### `DROP` and `TRUNCATE`

`DROP` and `TRUNCATE` reach the replicas in order with the data, for every kind
of collection. A row that was still waiting in an open transaction when its
collection was dropped is not sent.

### Definitions and settings

The complete definition of a collection reaches the replicas, also while the
collection is empty: its columns, options, retention, versioning, events, queue
mode and materialized view. A replica shows the rows of the last `REFRESH` on
the primary, and does not refresh a view itself.

Settings changed with `SET CONFIG`, the HTTP API or the AI provider endpoints
reach the replicas too. The ones that can hold a key or a password (`ai`,
`auth`, `iam`, `acl` and `secret`) are sent encrypted. Without a vault they are
not sent, and the primary logs a warning.

- Settings that belong to one server stay there. These are the keys that start
  with `backup`, `cache`, `cluster`, `grpc`, `http`, `logging`, `redwire`,
  `replication`, `routing`, `runtime`, `storage`, `system`, `timeline` or `wal`.
- A replica uses changed login limits at once. Other settings that are read at
  the start need a restart of the replica.
- These do not reach the replicas: normal views, SQL functions, sequences,
  metrics collections, analytics sources, checkpoints and branches. Create them
  again after a failover.
- A restore from the archived log cannot read encrypted settings. It skips
  the ones that start with `ai`, `auth`, `iam`, `acl` or `secret` and logs a
  warning. Set them again after such a restore.
- If the primary stops between a change of a definition and sending it, the
  replicas get the definition with its next change. Masks, row policies and
  tenancy are sent again at every start.

### Binary WAL data plane

Native replicas use the versioned `StreamWalRecords` gRPC stream. WAL payloads
are protobuf `bytes`, not JSON hex. The primary fills each message up to the
replica's requested chunk limit (1 MiB by default) and keeps the existing
record-count limit. A single logical record is never split, which preserves its
atomic envelope: one that is larger than the chunk limit is sent alone, up to
the server's gRPC message ceiling.

A primary refuses a row, document, key or message that would not fit in one gRPC
message, before it saves it. By default that is about 30 MiB for each item, with
or without a connected replica. To store larger items, raise
`REDDB_GRPC_MAX_MESSAGE_BYTES` on the primary and on every replica. If you lower
it later and the log still holds a larger record, the primary answers
`RESOURCE_EXHAUSTED` with the size it needs, and the replica logs that answer.

The producer has a capacity-one channel, so a slow or disconnected replica
cannot make the server accumulate an entire catch-up response in memory. The
replica applies one bounded chunk, persists its cursor, then acknowledges the
durable LSN before requesting more. During rolling upgrades it falls back to
the legacy JSON pull only when the primary reports `UNIMPLEMENTED`; permission,
authentication, corruption, and size failures never trigger a downgrade. WAL
acknowledgments and control messages retain their existing JSON contracts.
The [native process-cycle integration test][native-cycle-test] automatically
verifies bounded batches, relay and cursor durability, a crash before
acknowledgment, restart reconciliation, and catch-up after offline update,
delete, and insert mutations. It also verifies that a replica refuses to
publish a durable cursor beyond the connected primary's current WAL head.

[native-cycle-test]: ../../crates/reddb-server/tests/binary_wal_replication_cycles.rs

## How It Works

1. Writes go to the primary
2. Primary records changes in the local physical WAL and emits logical WAL records
3. Replicas bootstrap from a snapshot, then pull logical WAL records from the primary
4. Replicas apply logical WAL records to their local copy
5. Reads can be served from any replica

## Persisted Artifacts

The replication path is built around a timeline, not a single file:

- `data.rdb` or versioned snapshots for bootstrap
- a local logical WAL spool beside the data file, currently `data.rdb.logical.wal`
- archived logical WAL segments for incremental catch-up
- replication metadata such as `last_applied_lsn`
- a remote `head` manifest that points to the latest durable snapshot and WAL frontier

That is the stepping stone toward a more Turso-like design later. The
current architecture still runs the database locally per instance and
uses remote storage for snapshot/WAL persistence and replay.

## Monitoring

### Replication Status

```bash
# From primary
curl http://primary:5000/replication/status

# Via CLI
red status --bind primary:5000
```

Replica status includes operational fields beyond role and LSN:

- `state`: `idle`, `connecting`, `healthy`, `stalled_gap`, or `apply_error`
- `last_error`: latest replication failure reason, when present
- `last_seen_primary_lsn` and `last_seen_oldest_lsn`: the last frontier advertised by the primary

### A replica reports `stalled_gap`

**A replica that reports `stalled_gap` has stopped.** Check `GET /replication/status` on
each replica. A replica in this state gets no more changes, and it can miss changes that the
primary confirmed. The primary keeps them all. **Don't promote this replica.** Do this, in
this order:

1. Make sure that the primary has free disk space.
2. Restart the primary.
3. Build every replica again from an empty folder. See
   [Before you start a new replica](#before-you-start-a-new-replica).

### Size of the replication log

A primary keeps every change that a replica still needs, also when that replica is stopped.
The setting `storage.replication_log.max_bytes` limits the disk space for this. It is 4 GB by
default and counts both copies of the log: `data.rdb.logical.wal` and the segment files.
`0` turns the limit off.

```sql
SET CONFIG storage.replication_log.max_bytes = 17179869184
```

- **A replica that needs more than the limit loses its place.** It gets a new copy of all data
  when it connects again. The primary logs this with the name of the replica. Choose a higher
  limit when your replicas can be away for a long time, or when a new copy takes long.
- **PostgreSQL replication slots, forks and online backups are not limited.** They keep the log
  for as long as they need it. Remove a slot or a fork that you no longer use.
- **A primary that knows no replica, slot or fork** keeps at most 256 MB. After a failover, the
  other replicas can continue with this part.
- Shortly before a cleanup the log can be larger than the limit, and the cleanup itself needs
  free disk space for the part that stays.

`GET /cluster/status` (in `wal`) and `GET /replication/status` show the log of a primary:

```json
"replication_log": {
  "bytes": 3650722201,
  "max_bytes": 4294967296,
  "needed_bytes": 3521873182,
  "near_limit": true,
  "held_by": { "kind": "replica", "name": "replica-2", "since_lsn": 81234 }
}
```

`held_by` is the reader that is furthest behind, and `needed_bytes` is the part of the log that
it still needs. At 80% of the limit `near_limit` is `true`, and the primary logs a warning with
the same name.

### Replication Snapshot

Get a full snapshot for bootstrapping a new replica:

```bash
grpcurl -plaintext 127.0.0.1:55055 reddb.v1.RedDb/ReplicationSnapshot
```

## Commit Policy

The primary chooses how durable a write must be **before** acking the
client. Set globally via `RED_PRIMARY_COMMIT_POLICY` (or per-request
in the gRPC bulk RPCs). Default is `local`.

| Policy | Acks the client when… | Use it for |
|--------|----------------------|------------|
| `local` | the WAL fsync on the primary returns | latency-sensitive, replicas catch up async |
| `ack_n=N` | at least N replicas have acked the LSN durable | synchronous group commit |
| `quorum` | a majority of registered replicas have acked the LSN durable | the safe synchronous default |

`remote_wal` (acknowledge only after the WAL reached object storage) is
**not available**: the policy name parses, but the engine rejects it with
`remote_wal commit acknowledgement is not implemented`. For an
object-storage recovery point without replicas, run a lease-fenced
serverless writer instead. It acknowledges on the local WAL fsync and
archives the WAL to the bucket in batches at least every 4 seconds, so the
recovery point is bounded (RPO ≤ 5 s, upload included) rather than zero.
See [Serverless Mode → WAL archive and RPO](serverless.md#wal-archive-and-rpo).

`ack_n` and `quorum` go through the `CommitWaiter` primitive
(`src/replication/commit_waiter.rs`). Replicas durably-ack via the
`AckReplicaLsn` gRPC, which records `last_seen / last_sent /
last_durable` per replica on the primary.

```bash
# Wait for two replicas, at most 750 ms
export RED_PRIMARY_COMMIT_POLICY=ack_n=2
export RED_REPLICATION_ACK_TIMEOUT_MS=750
```

Always write the number: with `ack_n` alone, every SQL write over HTTP fails with
`invalid RED_PRIMARY_COMMIT_POLICY: ack_n`. Without `RED_REPLICATION_ACK_TIMEOUT_MS`,
the server waits 5 seconds. It doesn't read `RED_PRIMARY_COMMIT_ACK_N` or
`RED_PRIMARY_COMMIT_DEADLINE_MS`, which earlier versions of this page named.

**If the time runs out, the write is stored on the primary, but the replicas haven't
confirmed it.** It isn't rolled back. The answer is the error `commit_uncertain`
(HTTP `504`, gRPC `DEADLINE_EXCEEDED`), and the metric
`reddb_commit_wait_total{outcome="timed_out"}` goes up. Check whether the row is there
before you send the write again.

### Which writes wait

With `ack_n` or `quorum`, these writes wait for the replicas:

- SQL `INSERT`, `UPDATE`, `DELETE` and `COMMIT` over HTTP `/query`, RedWire and gRPC
- `CREATE TABLE` over HTTP `/query`
- the REST API
- the gRPC calls that create or delete
- Prometheus remote write
- typed and binary bulk inserts over RedWire
- over the Postgres protocol, only `INSERT`, `UPDATE` and `DELETE` with separately sent
  values (`$1`)

These writes do **not** wait yet. Success means that the primary has stored them:

- statements sent as plain text over the Postgres protocol, for example from `psql`, and
  its `COPY` and `COMMIT`
- HTTP calls that write to a collection without SQL, and `/streams/input`
- gRPC `PatchEntity`
- the `insert`, `delete` and queue calls of the drivers over RedWire
- `DROP`, `ALTER` and `TRUNCATE`
- users, rights and settings
- the embedded library and MCP

## Replica apply state machine

The replica drives a `LogicalChangeApplier` that tracks LSN
contiguity. Three failure modes are surfaced as typed errors and as
`reddb_replica_apply_errors_total{kind=…}`:

- `gap` — incoming LSN is greater than `last_applied + 1`. The replica
  stops and reports `stalled_gap`. See
  [what to do](#a-replica-reports-stalled_gap).
- `divergence` — same LSN with a different payload than recorded.
  This is page-the-operator immediately: split-brain or corruption.
  Apply stops and the replica refuses promotion.
- `apply` / `decode` — a record reached the apply path but the
  storage layer rejected it (schema mismatch, decode error). The
  replica goes `apply_error`, surfacing in `/replication/status`.

## Writer lease (split-brain prevention)

A single CAS-based writer lease lives on the configured remote
backend. Acquiring it is a precondition for entering write mode;
holding it is a precondition for keeping mutations open. Heartbeat
loss → lease expiry → the runtime fails closed and rejects every
public write boundary with `lease_not_held`.

| Backend | Lease semantics |
|---------|-----------------|
| Local filesystem | content-hash CAS + exclusive flock |
| S3-compatible | ETag + `If-Match` on PUT/DELETE |
| Generic HTTP | requires `RED_HTTP_CONDITIONAL_WRITES=true` and an ETag-aware service |
| Turso / D1 | n/a — single-writer by construction |

Set `RED_LEASE_REQUIRED=true` in serverless deployments and on the primary,
but not on a server that you start with `red replica`: it can refuse to
start, or take an expired lease from the primary. The lease
[doesn't stop every former primary](../operations/runbook.md#what-the-writer-lease-protects).
A misconfigured backend that doesn't support conditional writes
refuses to acquire the lease and the writer gate stays closed by
design. Detail: [Operator Runbook §1](../operations/runbook.md#writer-lease-backend-matrix).

## Consistency Model

| Property | Guarantee |
|:---------|:---------|
| Write consistency | Primary-only (strong); commit policy drives ack durability |
| Read consistency | Eventual on replicas; `local` policy may ack before any replica has the record |
| `ack_n` / `quorum` | Linearizable across the acking set; reads from those replicas observe the committed LSN |
| Lag | Typically sub-second; `reddb_replica_lag_seconds` exposes per-replica wall-clock lag |
| SLO budget | `reddb_slo_lag_budget_remaining_seconds` = `RED_SLO_REPLICA_LAG_BUDGET_SECONDS` minus measured lag; negative = SLO breach |

A Rust runtime client can pass the bookmark returned by a write to a
replica's `CausalSession`. The session waits before opening the snapshot
for a `SELECT` or `WITH ... SELECT`. It requires a fresh snapshot, as in
autocommit or a Read Committed transaction.

The replica must have replayed the WAL range containing the bookmark's
commit LSN in the same term. A cursor restored from a backup or carried
over from an older RedDB version may lack a verified range. Replaying new
WAL establishes a range for new bookmarks. After promotion, reads with
bookmarks from an earlier term fail when the new history cannot establish
that the old write survived.

## Docker Compose Example

See [Docker Deployment](/deployment/docker.md) for a complete primary + replica Docker Compose setup.
For a terminal-first walkthrough, see [Read Replica Tutorial](/guides/read-replica-tutorial.md).

> [!NOTE]
> Multi-region replication and automatic failover are planned for a future release. Currently, replication is single-region with manual failover: follow [the promotion steps](../operations/runbook.md#3-failover-and-promotion), because every other server then needs an empty folder and the new term. Don't set `REDDB_SUPERVISOR_PEERS`: it turns on an automatic failover that [can lose confirmed rows](../reference/limitations.md#known-issues).
