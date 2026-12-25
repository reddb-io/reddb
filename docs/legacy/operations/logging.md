# RedDB Logging Operator Guide

Practical reference for the telemetry channels that RedDB writes to in
production. Pairs with:

- [`docs/operations/runbook.md`](runbook.md) — deployment playbook.
- [`docs/deployment/replication.md`](../deployment/replication.md) — how to set up a replica.
- [`docs/operations/blob-cache-dashboards.md`](blob-cache-dashboards.md) — Grafana dashboard reference.
- [`docs/operations/blob-cache-backup-restore.md`](blob-cache-backup-restore.md) — backup and restore procedures.
- [`.red/adr/0006-tiered-blob-cache.md`](../../../.red/adr/0006-tiered-blob-cache.md) — tiered cache design rationale.
- [`.red/adr/0008-topology-advertisement-security.md`](../../../.red/adr/0008-topology-advertisement-security.md) — auth and identity security model.

---

## 1. Telemetry channels

RedDB splits observability output into separate channels,
each with a different audience, volume profile, and durability requirement.

| Channel | Audience | Volume | Sink | Purpose |
|---------|----------|--------|------|---------|
| **Operator-grade events** | On-call, SRE, incident commander | Very low (tens/day) | Tamper-evident audit log + developer log | High-severity conditions that require human action. Never silent. |
| **Slow-query log** | DBA, performance engineer | Low-medium (sampled) | stderr | Queries that exceeded the configured threshold; drives index and schema tuning. |
| **Admin intent journal** | DBA, incident commander, replication ops | Very low (~50 KB/day) | `<name>.rebootstrap.intent.jsonl` | Recovery trail when a replica copies the whole database from its primary again. |
| **Developer signal** | Developer, debugger | High (can be noisy) | Log file and stderr | `DEBUG`/`INFO`/`TRACE` spans from `tracing`; useful in development, filtered down in production. |

### Why more than one channel

A single log stream forces the operator to filter signal from noise under
pressure. During an incident the operator needs operator-grade events to surface
immediately and unconditionally. Slow-query lines would bury them in a
high-traffic deployment. Conversely, developer `DEBUG` traces are invaluable
during a schema migration but are harmful noise in an on-call log stream.

The separation also lets each channel have its own retention and rotation policy
without affecting the others, and makes it straightforward to ship each stream
to a different sink (Loki for the developer log, PagerDuty for operator events,
a time-series store for slow-query analysis).

PostgreSQL makes the same distinction: `log_min_messages` governs `postgresql.log`
(developer signal), `log_min_duration_statement` governs slow-query output, and
`pg_audit` is a separate extension for tamper-evident event capture.

---

## 2. Sinks

### 2.1 Audit log (operator-grade events)

| Attribute | Value |
|-----------|-------|
| **Location** | `<data>.red/logs/audit.log`, for example `/data/data.rdb.red/logs/audit.log`. On a primary or a replica: `.audit.log` in the folder of the data file. The place can't be changed. |
| **Format** | NDJSON — one JSON object per line, UTF-8, no embedded newlines |
| **Rotation** | By the server, at 64 MiB (`RED_AUDIT_MAX_BYTES`). The old file is compressed to `audit.log.<time>.zst`. Don't use `logrotate`. |
| **Retention** | The server keeps the newest 16 archives and removes older ones. `RED_AUDIT_MAX_ARCHIVES=0` keeps all of them. |
| **Durability** | A background thread writes the lines and flushes them about every 250 ms. With `RED_AUDIT_FSYNC=every`, it does so after each line. |
| **Copy to another system** | `RED_AUDIT_STREAM_URL=<url>` sends each line with `POST` to this address too. The server doesn't repeat a failed request. |

Each audit line contains:

```json
{
  "ts":        1746614400000,
  "ts_iso":    "2025-05-07T10:40:00.000Z",
  "event_id":  "01MAJ3GTP734JQCD5ZXQPNZRWC",
  "action":    "admin/readonly",
  "resource":  "instance",
  "principal": "operator",
  "source":    "password",
  "outcome":   "success",
  "detail":    { "enabled": true, "previous": false },
  "prev_hash":"0d62b779b06d6f39b3f22f005e0c9b6875d6eced69709df11ea5d9f3b02e1fd2"
}
```

`prev_hash` is the SHA-256 of the line before, so a changed or missing line shows.

Adversarial bytes (CRLF, NUL, `"`, `\`) in caller-controlled fields are
JSON-escaped at the serialization boundary (ADR 0010). A log-injection attack
cannot splice a fake audit line.

### 2.2 Slow-query log

| Attribute | Value |
|-----------|-------|
| **Location** | The error output (stderr) of `red server`, next to the developer log. `--log-dir` doesn't change that. With systemd, read it with `journalctl -u reddb`, with Docker with `docker logs`. |
| **Format** | NDJSON — one JSON object per line |
| **Rotation** | None by the server. Your service manager or container runtime rotates its log. |
| **Retention** | Typically 30–90 days; can be shorter in high-traffic deployments. |
| **Durability** | Non-blocking — lines are queued to a background writer thread (65 536-entry buffer, lossy on overflow). A handful of slow-query lines may be dropped during extreme log bursts. |

Each slow-query line contains:

```json
{
  "ts_ms":       1746614401234,
  "kind":        "select",
  "duration_ms": 312,
  "sql":         "SELECT * FROM orders WHERE tenant_id = ?",
  "tenant":      "acme",
  "identity":    "api-service"
}
```

`sql` contains the statement text passed by the caller. Ensure secrets are
redacted by your application layer before passing SQL to RedDB.

### 2.3 Admin intent journal

**Linux-first:** atomicity of concurrent writers relies on `O_APPEND` with POSIX-guaranteed atomic writes up to `PIPE_BUF`. On Linux this is 4096 bytes for regular files. On macOS `PIPE_BUF` is 512 bytes; multi-process concurrent writes are safe only if you run a single RedDB process per node (which is the standard deployment). All records are capped at 3 KiB to stay under the Linux limit.

| Attribute | Value |
|-----------|-------|
| **Location** | `<name>.rebootstrap.intent.jsonl` in the folder of the data file, for example `/data/data.rebootstrap.intent.jsonl`. Only a replica that copies the whole database from its primary again writes it. |
| **Format** | NDJSON — one JSON object per line, UTF-8, no embedded newlines |
| **Rotation** | None by default. Rotate externally with `logrotate` + `copytruncate`. |
| **Retention** | Keep for at least 30 days; forensic value after incidents. |
| **Durability** | `fsync` on `begin` only. Checkpoint / complete / abort writes are buffered. A crash between `begin` and the terminal phase leaves a "dangling" record which `scan_and_report` surfaces at next startup. |
| **Expected volume** | ~50 KB/day under normal replication activity. |

#### Purpose

The admin intent journal is a control-plane recovery mechanism that complements the audit log (tamper-evident, high-severity events) and the slow-query log (query performance). Its audience is crash-recovery and replication ops: it records every long-running admin operation from `begin` through optional checkpoints to `complete` or `abort`, providing enough state to resume an interrupted operation after a crash.

It does **not** replace the audit log. The audit log is the source of truth for security and compliance events. The intent journal is a resumability aid — it may contain partial or aborted records that were never security-relevant.

#### JSON line schema

Every record is a single JSON object on one line. Fields:

| Field | Type | Always present | Description |
|-------|------|---------------|-------------|
| `id` | string (UUID v7) | Yes | Unique intent identifier. Stable across all records for the same operation. |
| `op` | string | Yes | Operation type. Currently: `replica_bootstrap`. |
| `phase` | string | Yes | Lifecycle phase: `running`, `checkpoint_N` (N ≥ 1), `completed`, `aborted`. |
| `ts` | number | Yes | Unix timestamp in milliseconds (UTC). |
| `actor` | string | Yes | Identity of the initiating process or user. |
| `args` | object | Yes | Operation-specific arguments. Sensitive keys (`password`, `secret`, `token`, `key`, `credential`, `auth`) are redacted to `***REDACTED***`. |
| `progress` | object | No | Attached to `checkpoint_N` records. Operation-specific progress state (e.g. `last_applied_lsn`, `batches_applied`). |
| `summary` | object | No | Attached to `completed` records. Operation-specific outcome (e.g. `total_records`, `duration_ms`). |

Example — full lifecycle for `replica_bootstrap`:

```json
{"id":"018f1a2b-3c4d-7e8f-9a0b-1c2d3e4f5a6b","op":"replica_bootstrap","phase":"running","ts":1746614400000,"actor":"replica-2","args":{"replica_id":"replica-2","source_lsn":4096,"target_lsn_hint":8192}}
{"id":"018f1a2b-3c4d-7e8f-9a0b-1c2d3e4f5a6b","op":"replica_bootstrap","phase":"checkpoint_1","ts":1746614410000,"actor":"replica-2","args":{"replica_id":"replica-2","source_lsn":4096,"target_lsn_hint":8192},"progress":{"last_applied_lsn":6144,"batches_applied":8}}
{"id":"018f1a2b-3c4d-7e8f-9a0b-1c2d3e4f5a6b","op":"replica_bootstrap","phase":"completed","ts":1746614420000,"actor":"replica-2","args":{"replica_id":"replica-2","source_lsn":4096,"target_lsn_hint":8192},"summary":{"total_records":1024,"duration_ms":20000}}
```

Example — intent that was never completed (crash between `begin` and `complete`):

```json
{"id":"018f1a2b-dead-7e8f-0000-000000000001","op":"replica_bootstrap","phase":"running","ts":1746614400000,"actor":"replica-3","args":{"replica_id":"replica-3","source_lsn":0,"target_lsn_hint":8192}}
```

#### Inspecting with `jq`

```sh
# List all begin records (phase=running)
jq 'select(.phase == "running") | {id, op, ts, actor}' data.rebootstrap.intent.jsonl

# List all intents that never reached a terminal phase (dangling)
jq -s '
  group_by(.id) |
  map({
    id: .[0].id,
    op: .[0].op,
    last_phase: (map(.phase) | last)
  }) |
  map(select(.last_phase | test("running|checkpoint_")))[]
' data.rebootstrap.intent.jsonl

# Count completed intents by operation type
jq 'select(.phase == "completed") | .op' data.rebootstrap.intent.jsonl | sort | uniq -c | sort -rn

# Show all checkpoints for a specific intent id
jq --arg id "018f1a2b-3c4d-7e8f-9a0b-1c2d3e4f5a6b" \
  'select(.id == $id)' data.rebootstrap.intent.jsonl
```

### 2.4 Developer log

| Attribute | Value |
|-----------|-------|
| **Location** | stderr (always) + `reddb.log.YYYY-MM-DD` in the folder `logs` next to the data file. `--log-dir` sets another folder, `--no-log-file` turns the file off. |
| **Format** | `pretty` (the default) or `json` (NDJSON), with `--log-format` |
| **Rotation** | A new file each day, with the date (UTC) in its name. |
| **Retention** | `--log-keep-days` (default: 14). A background janitor thread removes files older than the threshold every hour. |
| **Durability** | Non-blocking — 1 000 000-entry buffer, lossy on overflow. Prefer the audit log for anything that must survive. |

For an embedded single-file database, enable
`RUST_LOG=info,reddb::storage::startup=debug,reddb::embedded_checkpoint=debug`.
Startup events time snapshot validation and reading, snapshot decoding, and WAL
replay. The first event also reports the snapshot length and live WAL bytes.
After a flush or drop, the checkpoint event records the selected snapshot's
length, offset and generation, plus the time spent serializing and publishing
it. An unchanged generation and offset indicate reuse of the published image.
Embedded applications that install their own tracing subscriber can enable
the same targets in its filter.

---

## 3. Configuration Knobs

| Option or variable | Default | Description |
|-----------------------|---------|-------------|
| `RUST_LOG` | `info` | `tracing`-style filter for the developer log. Example: `info,reddb::wire=debug`. Wins over `--log-level`. |
| `--log-level`, stored setting `logging.level` | `info` | `trace`, `debug`, `info`, `warn`, `error` or a `RUST_LOG` filter. |
| `--log-format`, stored setting `logging.format` | `pretty` | `pretty` (human-readable) or `json` (NDJSON for aggregators). |
| `--log-dir` | `logs` next to the data file | Folder for the log files. |
| `--log-keep-days`, stored setting `logging.keep_days` | `14` | Days of log files to keep. |
| `--no-log-file` | off | Write only to stderr. |
| `RED_AUDIT_MAX_BYTES` | `67108864` | Size at which the audit log rotates. |
| `RED_AUDIT_MAX_ARCHIVES` | `16` | Audit archives to keep. `0` keeps all. |
| `RED_AUDIT_FSYNC` | `periodic` | `every` flushes after each audit line, `off` leaves it to the operating system. |
| `RED_AUDIT_STREAM_URL` | *(none)* | Also send each audit line to this address. |
| `RED_SLOW_QUERY_THRESHOLD_MS` | `1000` | Environment variable, read at the start. Emit a slow-query line for any query at or above this duration (ms). Set to `0` to log every query (not recommended in production). |
| `RED_SLOW_QUERY_SAMPLE_PCT` | `100` | Environment variable, read at the start. Percentage of above-threshold queries to emit, 0–100. Deterministic counter-based sampler; `100` = emit all. |

The `pretty` / `json` selector also applies to the rotating file sink — both
sinks use the same format so log-shipping agents do not need to handle mixed
formats from the same process.

The stored settings `logging.level`, `logging.format`, `logging.keep_days`, `logging.dir` and
`logging.file_prefix` count from the next start, for example after
`SET CONFIG logging.format = 'json'`. An option of the start wins over the stored setting.
Up to v1.62.26, `logging.level`, `logging.format` and `logging.keep_days` have no effect: use
the options.

---

## 4. OperatorEvent Variants

Search the audit log for an `action` that starts with `operator/`. These events need your
attention:

| Variant | Audit action | When it fires |
|---------|-------------|---------------|
| `ReplicationBroken` | `operator/replication_broken` | A replication stream to a follower/replica dropped unexpectedly (TCP reset, auth failure, etc.). |
| `Divergence` | `operator/divergence` | The follower's committed LSN or data checksum disagrees with the leader's. Data safety may be compromised. |
| `WalFsyncFailed` | `operator/wal_fsync_failed` | An `fsync(2)` call on the WAL file returned an error. In-flight writes may not be durable. |
| `DiskSpaceCritical` | `operator/disk_space_critical` | Available disk space fell below the configured critical threshold. Writes will fail if not addressed. |
| `AuthBypass` | `operator/auth_bypass` | The auth gate returned `allow` for a request that should have been rejected — a security invariant violation. |
| `AdminCapabilityGranted` | `operator/admin_capability_granted` | An admin capability was granted to a principal at runtime. Audit trail for privilege escalation. |
| `SecretRotationFailed` | `operator/secret_rotation_failed` | A secret rotation attempt failed; the running instance may be holding a stale credential. |
| `ConfigChanged` | `operator/config_changed` | A runtime configuration key was changed on a live instance (e.g. readonly flag). |
| `StartupFailed` | `operator/startup_failed` | The server process failed to complete a startup phase (WAL recovery, schema load, etc.). |
| `ShutdownForced` | `operator/shutdown_forced` | The process was forcibly shut down (OOM killer, SIGKILL, unrecoverable internal error). |
| `SchemaCorruption` | `operator/schema_corruption` | On-disk schema metadata for a collection is corrupt or internally inconsistent. |
| `CheckpointFailed` | `operator/checkpoint_failed` | A scheduled or manually triggered checkpoint failed to complete. |
| `DanglingAdminIntent` | `operator/dangling_admin_intent` | An admin operation was started but never reached a terminal phase (completed / aborted). Emitted at startup by `AdminIntentLog::scan_and_report`. Severity: **forensic only** — no immediate action required unless the op was a destructive migration or schema change. Expected after a crash mid-bootstrap; verify the replica caught up cleanly before dismissing. |
| `ConfigChangeRequiresRestart` | `operator/config_change_requires_restart` | A config-file change was detected but one or more changed fields require a full server restart to take effect. The change was NOT applied. |

Every variant sets `"source": "system"` and `"outcome": "error"` in the audit
line. These cannot be overridden by caller input.

There are more events, which also start with `operator/`: `failover_profile_changed`,
`subscription_schema_change`, `outbox_dlq_activated`, `queue_dlq_promoted`,
`ownership_fenced`, `cooperative_lease_handoff` and `replica_authority_divergence`.

### 4.1 Get an alert

The server writes each event to the audit log and to the developer log. It can't send them
to PagerDuty or another alert service by itself, and there is no setting for that. Two ways
to get an alert:

- Let your log collector follow the audit log and alert on `"action":"operator/`.
- Set `RED_AUDIT_STREAM_URL` to a small service of your own. It gets **every** audit line,
  one per request, and passes on the ones that you want.

---

## 5. Slow-Query Sampling

The sampler uses a deterministic round-robin counter, not a random number
generator. This has two useful properties:

1. **Reproducibility** — given the same sequence of above-threshold queries the
   same subset is always emitted. Useful for regression testing.
2. **Exact rate** — over any window of ≥ 100 above-threshold queries the
   emitted fraction equals `sample_pct / 100` within ±1 query. No random
   outliers.

`sample_pct = 0` disables slow-query output entirely without shutting down the
logger. `sample_pct = 100` (default) emits every above-threshold query.

Below-threshold queries pay only one relaxed atomic load (`threshold_ms`) and
return immediately. No allocation, no mutex, no counter increment.

---

## 6. PostgreSQL Comparison

Operators familiar with PostgreSQL will find direct analogues for each RedDB
telemetry mechanism.

| PostgreSQL | RedDB equivalent | Notes |
|------------|-----------------|-------|
| `logging_collector = on` + `log_directory` | `--log-dir`, a new file each day | Both use a background writer thread to avoid blocking query execution. |
| `log_filename` | `logging.file_prefix` in `red.config` | Prefix only; RedDB appends the date automatically. |
| `log_rotation_age` / `log_rotation_size` | Daily rotation (age only; no size trigger today) | PG supports both age and size; RedDB rotates daily. |
| `log_min_messages` | `RUST_LOG` | Same semantics: controls the minimum severity emitted to the developer log. |
| `log_min_duration_statement` | `RED_SLOW_QUERY_THRESHOLD_MS` | PG emits at or above; RedDB uses the same `>=` semantics. |
| `log_min_duration_sample` + `log_statement_sample_rate` | `RED_SLOW_QUERY_SAMPLE_PCT` | PG uses a float rate (0.0–1.0); RedDB uses an integer percentage. |
| `pg_audit` extension | `OperatorEvent::emit` → audit log | Both produce tamper-evident structured records of high-severity events. |
| `log_autovacuum_min_duration` | `OperatorEvent::CheckpointFailed` | Both surface background-maintenance failures to the operator. |

Key difference: PG concentrates everything in one `postgresql.log` stream and
relies on `log_min_messages` to filter. RedDB uses separate sinks so that
operator-grade events are never co-mingled with developer `DEBUG` output,
regardless of the level setting.

---

## 7. Cross-References

- **Backup and restore** — the [audit log](#21-audit-log-operator-grade-events) is *not*
  included in the default backup archive (it is an append-only side-channel,
  not part of the database state). If compliance requires audit-log archival,
  copy it separately before taking a backup snapshot. See
  [`blob-cache-backup-restore.md`](blob-cache-backup-restore.md) for backup
  procedure details.
- **Dashboards** — the Grafana dashboards documented in
  [`blob-cache-dashboards.md`](blob-cache-dashboards.md) expose slow-query
  rate and p99 duration as panel metrics derived from the slow-query lines. The `RED_SLOW_QUERY_SAMPLE_PCT` variable affects those panel values —
  lower sampling rates reduce dashboard fidelity.
- **Security model** — `OperatorEvent::AuthBypass` and
  `OperatorEvent::AdminCapabilityGranted` are the audit hooks for the
  threat model described in
  [ADR 0008](../../../.red/adr/0008-topology-advertisement-security.md). Any auth
  invariant violation surfaces here before it surfaces anywhere else.
- **Cache ADR** — [ADR 0006](../../../.red/adr/0006-tiered-blob-cache.md) documents why
  the blob cache is derived state: it is not included in backups by default,
  and operator-grade cache events (e.g. namespace corruption) map to
  `SchemaCorruption` in the audit log.
- **Replication** — [Replication](../deployment/replication.md) explains how to set up a
  replica and when it copies the whole database again.
