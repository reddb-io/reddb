# Serverless Mode

Serverless mode targets edge / function workloads where the database
process has a finite lifecycle — the runtime spins up cold, attaches
to remote storage, serves traffic, and tears down on a signal. Since
the v1.0 release the serverless surface is a first-class deployment
shape with explicit lifecycle, resource limits, and CAS-based writer
fencing.

## Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Cold
    Cold --> Restoring: RED_AUTO_RESTORE=true
    Cold --> Attaching: ServerlessAttach
    Restoring --> Attaching: snapshot + WAL applied
    Attaching --> Warm: ServerlessWarmup
    Warm --> Serving: requests
    Serving --> Reclaiming: ServerlessReclaim / SIGTERM
    Reclaiming --> Backing_up: RED_BACKUP_ON_SHUTDOWN=true
    Reclaiming --> Cold: resources freed
    Backing_up --> Cold: backup uploaded
```

Cold-start phases (`restore`, `wal_replay`, `index_warmup`) are
recorded in `reddb_cold_start_phase_seconds{phase}` so dashboards
can see exactly where the boot budget was spent.

## Required environment

| Variable | Purpose |
|----------|---------|
| `RED_BACKEND` | `s3`, `nfs` (alias `efs`), `fs`, `http`, or `none`. See [backends.md](backends.md). |
| `RED_AUTO_RESTORE` | `true` to rebuild the local data file from the latest manifest on cold boot. |
| `RED_BACKUP_ON_SHUTDOWN` | `true` to take a final backup on SIGTERM before exit. |
| `RED_LEASE_REQUIRED` | `true` to demand a CAS-backed writer lease. Multi-replica deployments must set this. |
| `REDDB_HTTP_BIND_ADDR` | data-plane bind, e.g. `0.0.0.0:5000`. |
| `RED_ADMIN_BIND`, `RED_METRICS_BIND` (opt) | an additional address for `/admin/*`, and one for `/metrics`. See [Server surfaces](#server-surfaces). |

Sensitive values support the `_FILE` companion convention (e.g.
`RED_S3_SECRET_KEY_FILE=/run/secrets/s3-secret`). See
[Auth & Security Overview](../security/overview.md#security-features).

## Resource limits

Operators pin instance budgets via `RED_MAX_*`. Each cap maps to a
gauge that tooling can read out of `/admin/status` or `/metrics`.

| Variable | Cap | Metric |
|----------|-----|--------|
| `RED_MAX_DB_SIZE_BYTES` | Primary DB file size (enforced on write; above it an `INSERT` answers 507) | `reddb_limit_db_size_bytes` |
| `RED_MAX_CONNECTIONS` | Concurrent connections per binary listener (RedWire, PG-wire); `REDDB_WIRE_MAX_CONNECTIONS` overrides it for the wire listeners only | `reddb_limit_connections` |
| `RED_MAX_QPS` | Advertised per-instance QPS budget. Exported as a gauge for autoscalers; not enforced by the server — use `RED_MAX_QPS_PER_CALLER` for enforcement | `reddb_limit_qps` |
| `RED_MAX_QPS_PER_CALLER` | Per-caller token-bucket QPS over HTTP, gRPC, PostgreSQL and RedWire (keyed by `bearer:<sha256-prefix>`, `user:<sha256-prefix>` or `anon`); `RED_QPS_BURST` sets the burst | `reddb_quota_rejected_total{principal}` |
| `RED_MAX_BATCH_SIZE` | Rows per bulk DML batch (enforced; above it an `INSERT` answers 413) | `reddb_limit_batch_size` |
| `RED_DISK_RESERVE_BYTES` | Free disk space that statements leave alone (default 64 MB, at most a tenth of the disk). Below it writes answer 507, and `DELETE` and `DROP` go on until half of it is left; `0` turns the check off | — |
| `RED_MAX_MEMORY_MB` | Soft RSS budget in MiB; honoured against the cgroup memory hint when present | `reddb_limit_memory_bytes` |
| `RED_MAX_QUERY_DURATION_MS` | Cooperative materialized-read deadline at work checkpoints | — |
| `RED_MAX_CONCURRENT_QUERIES` | Concurrent materialized reads/output streams per runtime; rejects saturation with 429 | `/admin/status` limits |
| `RED_MAX_RESULT_BYTES` | Compact-JSON core read payload / final HTTP JSON / cumulative classified-stream payload ceiling; over-limit buffered output returns 413 | — |
| `REDDB_WIRE_HANDSHAKE_TIMEOUT_SECS` | Window for TLS + protocol handshake on the wire listeners (default 15) | — |
| `REDDB_GRPC_MAX_MESSAGE_BYTES` | Largest gRPC message accepted or produced (default 32 MiB) | — |

Every `RED_*` name also accepts the `REDDB_*` spelling.

**Write limits as plain numbers, without a unit:** `RED_MAX_QUERY_DURATION_MS=500`, not
`500ms`. A value that isn't a plain number is ignored, and then there is no limit.

Unset/zero query budgets leave that dimension unbounded. Budgeted table, graph,
join, path, vector and hybrid reads share cooperative checkpoints; a deadline
returns 504, not a successful partial result. Blocking I/O, parsing, native sort
or other operators without checkpoints, and work on other threads are not
forcibly interrupted. This is not a hard CPU or per-query heap quota. Keep the
existing materialization row ceiling and deployment/cgroup memory boundaries.

Enabling the duration/concurrent-read budget routes point lookups and cached
results through normal typed execution rather than the ultra-fast/result-cache
shortcuts. Output-only ceilings keep those shortcuts. Measure the resulting
latency/throughput on staging before enabling execution budgets. Row-by-row
output accounting and bounded JSON encoding avoid constructing an unbounded
second serialized buffer, but they do not cap all intermediate executor storage
or one typed value conversion.

The engine accounts the transport-neutral core payload (query text, columns and
canonical records) row by row. Buffered HTTP reads additionally bound the complete
response envelope, including descriptors and request-selected metadata. NDJSON/SELECT/SSE
output streams for classified reads retain their budget for the stream lifetime and charge payload
bytes before buffering them (HTTP chunk framing is excluded). If a limit fires
after headers, the stream must fail without a successful end frame; clients must
require that end frame, reject any error frame, and treat early connection closure
as failure. Executor errors can retain the existing NDJSON error-then-end contract;
an end frame alone does not establish success. Read budgets
exclude mutation acknowledgements and NDJSON input-stream acknowledgements so a
committed mutation is not subsequently presented as a read-limit failure.

Hot-path enforcement applies before request dispatch — once the cap
is hit the surface returns `429` with a `Retry-After` header, while
the engine keeps serving in-flight work.

## Server surfaces

Three logical surfaces live on the HTTP transport. The public address
serves all of them:

- **Public** (`/collections/*`, `/query`, `/auth/*`) — the data
  plane that customer traffic hits.
- **Admin** (`/admin/*`) — backup, restore, promote, openapi,
  encryption status, dynamic readonly toggle. Audit-logged.
- **Metrics** (`/metrics`, `/health/*`, `/ready/*`) — Prometheus
  scrape + readiness probes.

```bash
export REDDB_HTTP_BIND_ADDR=0.0.0.0:5000      # public
export RED_ADMIN_BIND=127.0.0.1:55555        # additional address for admin
export RED_METRICS_BIND=127.0.0.1:9090       # additional address for metrics, or one in your monitoring network
```

`RED_ADMIN_BIND` and `RED_METRICS_BIND` add an address. **`/admin/*` and
`/metrics` also stay reachable on the public one, so block them in your
proxy.** An additional address serves only a part of the routes: `/query` and
`/collections/*` answer `404` there, and `/metrics` answers `404` on the admin
address. Without these variables, no additional address opens.

The metrics address serves only `/metrics`, `/health/*` and `/ready/*`, so nobody can read or
write data there. The API for metric samples (`/api/v1/query`, `/api/v1/query_range` and
`/api/v1/write`) answers only on the public address. `/metrics` still names your collections:
open the port only to your monitoring network, or set `RED_ADMIN_TOKEN`.

## Operations

### Attach

Connect a serverless instance to its storage:

```bash
grpcurl -plaintext \
  -d '{"payloadJson": "{\"path\":\"/data/reddb.rdb\"}"}' \
  127.0.0.1:55055 reddb.v1.RedDb/ServerlessAttach
```

### Warmup

Pre-load indexes and hot data:

```bash
grpcurl -plaintext \
  -d '{"payloadJson": "{}"}' \
  127.0.0.1:55055 reddb.v1.RedDb/ServerlessWarmup
```

### Reclaim

Release resources when the instance is no longer needed:

```bash
grpcurl -plaintext \
  -d '{"payloadJson": "{}"}' \
  127.0.0.1:55055 reddb.v1.RedDb/ServerlessReclaim
```

When you need platform-level hooks (or external workflows), call:

```bash
curl -X POST http://127.0.0.1:5000/tick \
  -H 'content-type: application/json' \
  -d '{"operations":["maintenance","retention","checkpoint"],"dry_run":false}'
```

`/tick` is equivalent to `/serverless/reclaim` for serverless reclaim
semantics. Call both while no updates are running, or leave out `checkpoint`.

On a server with users, these routes need a login, also without `--require-auth`:
add `-H "Authorization: Bearer $TOKEN"`. On a server started without
authentication, anyone who can reach it can call them.

### Dynamic read-only toggle

Flip the writer gate without restarting:

```bash
curl -X POST http://127.0.0.1:5000/admin/readonly \
  -H "Authorization: Bearer $RED_ADMIN_TOKEN" \
  -d '{"enabled": true}'
```

The toggle is the safe step before forced restore, manual promotion,
or blue/green flips.

## Readiness

```bash
curl http://127.0.0.1:5000/ready/serverless
```

This checks query, write, and repair readiness gates specific to the
serverless profile. Pair with `red doctor` for an end-to-end probe
that maps the same gates onto exit codes.

## Lifecycle hooks

| Signal | Behavior |
|--------|----------|
| `SIGTERM` | Drain in-flight requests, take final backup if `RED_BACKUP_ON_SHUTDOWN=true`, release writer lease, exit `0`. |
| `POST /admin/shutdown` | Leaves the process running on purpose. Send `SIGTERM` to end it. Stop your applications first: the server still accepts writes until its process ends. |
| `SIGINT` | Same as SIGTERM; intended for local dev. |
| `SIGHUP` | The server keeps running and writes an audit event. It loads no new storage credentials and no new TLS certificate: these need a restart. |

Don't send `SIGUSR1`: the server doesn't handle it, and the operating system then stops
the process. For a checkpoint, call `POST /checkpoint` while no updates are running.

## Reference deployment manifests

The examples live in `examples/`. Those with `RED_BACKEND=s3` set
`RED_LEASE_REQUIRED=true` and need your own image with the Cargo feature
`backend-s3`: the official images don't include S3 and don't start with these
settings.

App Runner and Cloud Run have no volume, so only the copy in the bucket survives a
restart. Read the warning at the top of these two files first.

| Platform | Manifest |
|----------|----------|
| AWS ECS Fargate | `examples/aws-ecs/task-definition.json` |
| AWS App Runner | `examples/aws-app-runner/apprunner.yaml` |
| AWS Lambda + EFS (read replica) | `examples/aws-lambda-efs/README.md` |
| Azure Container Apps | `examples/azure-container-apps/containerapp.yaml` |
| Fly Machines | `examples/fly/fly.toml` |
| Google Cloud Run | `examples/google-cloud-run/service.yaml` |
| HashiCorp Nomad | `examples/nomad/reddb.nomad.hcl` |
| Kubernetes (StatefulSet + PVC) | `examples/kubernetes/reddb.yaml` |

The published server uses glibc. For local comparisons, stage a static release
binary and build the [experimental musl image](../../../docker/README.md).

## Remote Backends

Serverless mode pairs with any remote backend. Most production
deployments use S3-compatible storage so the writer lease has a
home. See [Remote Backends](backends.md) for the full matrix and
the conditional-write contract.

## Storage profile

### Lease-fenced snapshot publication

With `RED_LEASE_REQUIRED=true`, remote state lives under
`<database-key>.serverless/` and a canonical `<database-key>.serverless/HEAD.json`
that every writer claims and advances with backend CAS. Boot observes this head,
hydrates exactly what it names, acquires the writer lease, and conditionally
claims the observed head before admitting writes. If the head changed during
hydration, boot fails and must restart from the newer head. An old writer can
finish uploading a payload after takeover, but cannot replace a head claimed by
its successor.

**Local files or remote copy.** The remote copy is as new as the last checkpoint,
flush or clean stop, or a few seconds old with `RED_SERVERLESS_WAL_ARCHIVE=true`.
So the local disk can hold newer confirmed rows. Every claim has a random id, stored in `HEAD.json` and in
`<data>.lease.json` next to the data file. At a start:

- **Nobody else has claimed the store since:** the server uses its local files.
- **Another server has claimed it,** even if it has stopped again or published
  nothing: the server loads the remote copy. If its own files can have changes
  that were never published, it first moves them to
  `<data>.set-aside-<sequence>-<time>`.
- **The local disk is empty:** the server loads the remote copy.

One line on standard error names the copy that is used, the reason, and the
set-aside folder with its size. RedDB never deletes that folder. To read it, copy
it and start a server without `RED_LEASE_REQUIRED` on the copy. Loading a remote
copy needs disk space for both copies. If there isn't enough, or if the data
folder can't be written:

- **`embedded` or no preset:** the start stops and the local files stay as they
  are.
- **`serverless`, and every start with `RED_SERVERLESS_WAL_ARCHIVE=true`:** the
  server starts with the remote copy in a temporary folder.
  Confirmed rows that were never published are then not shown, but they stay in
  the data folder. The line on standard error says so, and so do
  `newer_rows_not_shown` in `GET /admin/status` and
  `writer_lease.newer_rows_not_shown` in the health report.

If another process has the data folder open, a start waits for its end, at most
`RED_LEASE_TTL_SECS`, and then stops.

By default every store publishes one immutable `.rdb` snapshot per flush,
checkpoint, and graceful shutdown (head format 1). With
`RED_SERVERLESS_WAL_ARCHIVE=true`, paged stores — including the vault store
`red server --vault true` creates — use the generation + WAL archive protocol
below (head format 2). The switch is opt-in and **one-way**: the first boot
with it publishes a full generation and rewrites `HEAD.json` to format 2.
Binaries that only understand format 1, and boots without the variable, refuse
a format-2 head instead of hydrating the data file without its WAL.

### WAL archive and RPO

Data and WAL live together on the node's local disk while it runs. A commit
fsyncs the local WAL and is acknowledged; it never waits for object storage. The
bucket holds recovery copies only:

| Object | Written | Purpose |
|--------|---------|---------|
| `wal/<epoch>/<first>-<last>.seg` | at most once per archive window (4 s), only when new WAL exists | immutable batch of logical WAL frames, numbered by a monotonic stream LSN, SHA-256 trailer, linked to the previous segment's digest |
| `generations/<epoch>/<seq>-<nonce>/files/…` + `MANIFEST.json` | on first boot, periodically, on checkpoint/flush, after auth vault changes | checkpoint-consistent copy of every file needed to reopen the store (data file, support directory, operational directory, WAL tail) with sizes and SHA-256 digests |
| `HEAD.json` | on claim and on each generation (CAS) | current generation, the stream LSN it includes, and which writer epoch owns each later stream range |

**Recovery point.** WAL captured from the local disk is sealed and uploaded no
later than one archive window (`RED_WAL_ARCHIVE_INTERVAL_MS`, default 4 s) after
the oldest frame in the batch was captured. With an upload that takes less than
1 s, losing a node without a graceful shutdown loses at most the writes
acknowledged in the last ~5 s: **RPO ≤ 5 s** (the window plus the upload in
flight). There is no per-commit remote acknowledgement
(`remote_wal` is not available; see [Replication](replication.md#commit-policy)).
A graceful shutdown (SIGTERM) loses nothing: after draining in-flight
requests the writer flushes, uploads every captured frame, verifies the archive
reached the captured stream LSN, and only then releases the lease. The verified
WAL makes the shutdown lossless, so the full-store generation upload is skipped
unless the flush failed, an auth vault change is not yet in a generation, or
more than 8 writer claims accumulated in `HEAD.json`. A background generation
that is still uploading yields between files instead of delaying the shutdown.

A successor restores before it holds the lease. Once it holds the lease, it
lists the previous writer's segments again. If that writer archived more WAL
after the restore (for example, it shut down in between), the successor refuses
the claim and the boot restarts from the bucket.

**Cost.** An idle database issues no WAL or generation PUTs. Under steady writes
the archive issues at most one segment PUT per window (900 per hour at the 4 s
default), plus one more whenever a batch reaches
`RED_WAL_ARCHIVE_MAX_SEGMENT_BYTES`. Lease renewal is separate: one conditional
PUT every `RED_LEASE_TTL_SECS / 3` — 180 per hour at the 60 s default, 36 per
hour at 300 s. To save requests, set `RED_LEASE_TTL_SECS=300`. The trade-off: after a
crash (not a graceful shutdown), a successor waits up to the TTL before it can take
over.

**Restart on the same disk.** The local files are used if nobody else has claimed
the store, as described above. After a clean stop the archive continues where it
ended, and nothing is uploaded or downloaded. After a crash the local files can be
newer than the archive, so the start first uploads them as a new generation. This
takes as long as uploading the whole database. The line on standard error also
says how old the remote copy is.

**Restore.** Otherwise a booting node reads `HEAD.json`, downloads the generation
to a folder next to the data file, verifies every file's size and digest, lists the WAL
segments owned by each epoch after the generation's stream LSN, and appends
their frames to the restored WAL in order. Then it moves the files to their place.
Normal crash recovery replays the frames when the store opens. Restore fails closed — the node refuses to boot — on a
missing middle segment (gap), a checksum mismatch, a broken digest link, a
segment from a foreign epoch, or a generation file that does not match its
manifest. A segment missing from the very end of the stream cannot be told
apart from one that was never uploaded; that is the RPO window above. Restoring
the same head twice produces byte-identical files; restore refuses a directory
that already holds a restore instead of applying frames twice.

The vault certificate (`REDDB_CERTIFICATE_FILE`) is never uploaded. A new node
needs it from its own secret store to unseal the restored vault.

**Fencing.** Each claim bumps the head's publication sequence and records it as
the writer's epoch together with the first stream LSN it owns. Segment keys are
namespaced by epoch, so a stale writer cannot overwrite a successor's segments,
and restore ignores any segment a stale epoch uploads past its successor's start.
A stale writer's generation fails the head CAS. WAL and generation uploads run
on their own threads and never hold the lease transition lock, so a slow upload
cannot delay lease renewal or cost the writer its lease.

**Backpressure and alerts.** When the archive falls behind — for example the
bucket is unreachable — captured WAL stays queued locally and is retried. The
`reddb_serverless_wal_archive_over_bound` gauge turns `1` (and a warning is
logged) when the lag exceeds the RPO bound (window + 1 s = 5 s by default). When the lag exceeds
`RED_WAL_ARCHIVE_PAUSE_ON_LAG_SECS` (default 30 s), the writer refuses writes
with a read-only error until the archive catches up, which caps the worst-case
loss during an object-store outage. Set it to `0` to keep accepting writes with
an unbounded RPO during outages.

| Variable | Default | Meaning |
|----------|---------|---------|
| `RED_WAL_ARCHIVE_INTERVAL_MS` | `4000` | archive window; the RPO bound is this plus 1 s |
| `RED_WAL_ARCHIVE_MAX_SEGMENT_BYTES` | `16777216` | seal a batch early at this size |
| `RED_WAL_ARCHIVE_PAUSE_ON_LAG_SECS` | `30` | refuse writes past this lag; `0` disables |
| `RED_SERVERLESS_GENERATION_WAL_BYTES` | `268435456` | publish a generation after this much archived WAL; `0` disables |
| `RED_SERVERLESS_GENERATION_INTERVAL_SECS` | `21600` | publish a generation after this long if WAL was archived; `0` disables |
| `RED_SERVERLESS_WAL_ARCHIVE` | `false` | `true` opts paged stores into the generation + WAL archive protocol (one-way: a format-2 head needs it on every later boot) |
| `RED_LEASE_TTL_SECS` | `60` | writer lease TTL; `300` saves requests |

| Metric | Type | Meaning |
|--------|------|---------|
| `reddb_serverless_wal_archive_lag_seconds` | gauge | age of the oldest committed frame not yet in the bucket |
| `reddb_serverless_wal_archive_lag_bytes` | gauge | captured WAL bytes not yet in the bucket |
| `reddb_serverless_wal_archive_lag_bound_seconds` | gauge | the RPO bound the alert uses |
| `reddb_serverless_wal_archive_over_bound` | gauge | `1` while the lag exceeds the bound |
| `reddb_serverless_wal_archive_last_lsn` | gauge | last stream LSN durable in the bucket |
| `reddb_serverless_wal_archive_captured_lsn` | gauge | last stream LSN captured from the local WAL |
| `reddb_serverless_wal_archive_upload_errors_total` | counter | failed (retried) segment uploads |
| `reddb_serverless_object_put_requests_total` | counter | object-store PUTs (R2 Class A) by archive and generations |
| `reddb_serverless_generations_published_total` | counter | generations made current |
| `reddb_serverless_restore_duration_seconds` | gauge | download + WAL assembly time at boot |

The protocol uses only S3 API calls — `PUT` with `If-None-Match: *` or
`If-Match`, `GET`, `HEAD`, `DELETE`, and paginated `ListObjectsV2` — and no
provider-specific API. It needs a store that enforces those conditional
headers: Cloudflare R2, AWS S3, and MinIO do. OCI Object Storage's S3
Compatibility API ignores `If-Match` (every writer wins), so it must not back
`RED_LEASE_REQUIRED=true`. Boot enforces this: with the lease required, the
writer first runs a self-test on `<lease-prefix><database-key>.cas-probe`. It
advances the sentinel, then retries the write with the superseded `If-Match` and
with `If-None-Match: *`. If either write is accepted instead of refused with
412, startup fails. A `401`/`403` on any read is an authorization error, never
"object absent".

Auth vault pages are written to the data file outside the WAL. A vault change
therefore requests a generation. Segments that may depend on the change wait
for that generation, while segments that end before it keep uploading.

Uploads stream the file from disk and hash it as a stream. Every request has a
connect timeout and aborts when the transfer stalls below 1 KiB/s for a minute.

Current limits: a generation is a full copy of the store (no incremental
generations yet), each object is a single PUT with a 5 GiB limit (no multipart
yet, so do not enable the archive for stores near that size), boot always
restores into a fresh cache instead of reusing a local copy, and `TMPDIR` must
hold the database plus a staged generation. After a new generation is
published, a writer that still holds the lease deletes generations strictly
older than the one it replaced and the WAL segments only they needed.

### Segment packaging

The serverless artifact remains a single canonical `.rdb`. The target serverless
profile additionally lets a runtime export and hydrate a derived *segment pack* —
a manifest plus immutable parts and delta WAL segments — to support object-storage
caching, multipart copy, and faster cold boot, while round-tripping back to the
same `.rdb` logical state. That packaging is proposed, not shipped; see
[Operational Storage Profiles](/engine/operational-storage-profiles.md).

## See also

- [Backends](backends.md) — `RED_BACKEND` matrix, CAS contract
- [Operational Storage Profiles](/engine/operational-storage-profiles.md) — target storage layouts
- [Replication](replication.md) — commit policy, writer lease
- [Operator Runbook](../operations/runbook.md) — full deploy / DR playbook
- [Metrics Spec](../spec/metrics.md) — every gauge / counter named above
- [Admin API](../spec/admin-api.openapi.yaml) — every `/admin/*` endpoint
