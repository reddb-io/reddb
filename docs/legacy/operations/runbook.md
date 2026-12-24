# RedDB Operator Runbook

Practical playbook for running RedDB in production. Pairs with:

- [`docs/spec/admin-api.openapi.yaml`](../spec/admin-api.openapi.yaml) — endpoint reference.
- [`docs/spec/manifest-format.md`](../spec/manifest-format.md) — backup catalog format.
- [`docs/spec/wal-format.md`](../spec/wal-format.md) — WAL on-disk + archived format.
- [`examples/`](../../../examples/) — Kubernetes, Docker Compose, Fly Machines, systemd manifests.

---

## 1. Deploy

### Single-node (smallest viable)

Pick any one of the reference manifests:

```bash
docker compose -f examples/docker-compose.universal.yml up -d
# or
fly deploy --config examples/fly/fly.toml
# or
kubectl apply -f examples/kubernetes/reddb.yaml
```

Required env minimum:

| Variable | Purpose |
|----------|---------|
| `REDDB_HTTP_BIND_ADDR` | data-plane bind, e.g. `0.0.0.0:5000` |
| `RED_BACKEND` | `fs`, `nfs`, `http` or `none`; `s3` only in your own build with `backend-s3` |
| `RED_BACKEND` keys | `RED_S3_*` / `RED_FS_PATH` / `RED_HTTP_BACKEND_URL` per backend |
| `RED_AUTO_RESTORE` | `true` to fetch the newest [online backup](backup.md#online-backup) into an empty volume |
| `RED_RESTORE_INCOMPLETE` | `true` to start even if [a part of that backup is missing](backup.md#if-a-part-of-the-backup-is-missing) |
| `RED_BACKUP_ON_SHUTDOWN` | `true` to take a final online backup on SIGTERM, where the setup supports it |

Sensitive values use the `_FILE` companion convention (Kubernetes Secret, Docker secrets, systemd `LoadCredential`):

```yaml
env:
  - name: RED_S3_SECRET_KEY_FILE
    value: /run/secrets/s3-secret
  - name: RED_ADMIN_TOKEN_FILE
    value: /run/secrets/admin-token
```

Set either the variable or its `_FILE` companion. For the admin token, the certificate and
the first administrator's login, the server doesn't start with both.

### Server capacity on small nodes

RedDB separates cheap async request admission from synchronous engine
execution. `REDDB_HTTP_MAX_HANDLERS` still bounds admitted non-health HTTP
requests, but `REDDB_HTTP_EXECUTION_WORKERS` configures the runtime-wide engine
slots shared by HTTP, HTTPS, gRPC, RedWire and PG-wire on the same
`RedDBRuntime`. It defaults to the detected CPU count and is clamped to the HTTP
request envelope. The remaining admitted operations wait FIFO in one bounded
queue; queue time consumes the existing handler deadline.

For a one-CPU pod, the defaults are one execution worker and an eight-request
envelope. Do not raise execution workers merely to hide queueing: first inspect
`reddb_execution_active`, `reddb_execution_queued` and
`http_execution_queue_wait_seconds`. Sustained `active == workers` with a rising
queue identifies engine/storage saturation. A `server at capacity` response
means the request envelope was exhausted; it is not, by itself, evidence of an
out-of-memory condition.

HTTP 503 capacity refusals retain the legacy `error: "server at capacity"` field and add a
stable `error_code`, `stage`, `resource`, live limit/current values, an execution
snapshot, `incident_id`, `retryable`, and both second/millisecond retry hints.
Use the code, never the prose:

| `error_code` | Meaning | Operator action |
|--------------|---------|-----------------|
| `global_inflight_exhausted` | HTTP request envelope is full. | Honor `Retry-After`; inspect active/queued gauges. |
| `health_reserve_exhausted` | The separately bounded health reserve is full. | Check probe rate and stuck health handlers. |
| `execution_queue_full` | Runtime-wide active slots plus FIFO queue are full. | Reduce offered concurrency; inspect slow queries/storage latency. |
| `execution_queue_timeout` | Deadline expired before an execution slot opened. | Inspect queue p99 and lower upstream concurrency. |
| `handler_deadline_exceeded` | Execution started but exceeded the total handler deadline. | Trace the `incident_id`; inspect query plan, locks and storage. |
| `principal_inflight_exhausted` | One caller exhausted its share. | Back off that principal; do not scale the whole node from this signal alone. |

gRPC maps full/expired execution admission to `RESOURCE_EXHAUSTED` /
`DEADLINE_EXCEEDED`. RedWire includes the same stable code in its Error frame;
PG-wire uses SQLSTATE `53000` and keeps the stable code in the message.

### Writer lease backend matrix

Use `RED_LEASE_REQUIRED=true` only with a backend that supports conditional writes. S3-compatible stores use ETag + `If-Match`; filesystem uses a content-hash token plus an exclusive local lock. Generic HTTP is eligible only when the service implements ETag and precondition headers and the operator sets `RED_HTTP_CONDITIONAL_WRITES=true`.

| Runtime | fs lease | s3 lease | Notes |
|---------|----------|----------|-------|
| K8s + PVC RWO | ✅ recommended | ✅ | PVC must be mounted by one writer at a time. |
| Fly Machines + volume | ✅ recommended | ✅ | Volume follows the machine. |
| ECS + EBS | ✅ recommended | ✅ | Avoid shared EFS for writer lease. |
| Lambda + EFS (NFS) | ❌ flaky locks | ✅ required | Use S3-compatible CAS for fencing. |
| Nomad + host volume | ✅ | ✅ | Host volume must be pinned to the allocation. |
| Cloud Run | ❌ ephemeral | ✅ required | No durable fs lease. |
| App Runner | ❌ ephemeral | ✅ required | No durable fs lease. |
| Container Apps | ❌ ephemeral | ✅ required | No durable fs lease. |
| Generic HTTP backend | ❌ unless local durable disk | ✅ via backend service | Requires `RED_HTTP_CONDITIONAL_WRITES=true`. |

If the chosen backend cannot enforce conditional writes, RedDB refuses to acquire the lease and keeps the writer gate closed. That is intentional: a failed boot is safer than split-brain.

### Verify the deploy

```bash
red doctor --bind <host>:<port> --json
curl -s http://<host>:<port>/admin/status -H "Authorization: Bearer $RED_ADMIN_TOKEN" | jq
curl -s http://<host>:<port>/metrics -H "Authorization: Bearer $RED_ADMIN_TOKEN" | head
```

`red doctor` exits with 0 (healthy), 1 (warning) or 2 (critical). **Without a successful online
backup it exits with 1 at best,** also when you make your backups as stopped copies. A script
should then treat only 2 as a failure. On a replica it exits with 1 at best too, because a
replica is read-only.

**If the server requires a login and uses policies,** leave `RED_ADMIN_TOKEN` unset. Use the login
token or an API key of an administrator without a tenant in these three commands. For
`red doctor`, give it with `--token`. Otherwise `/admin/status` and `/metrics`
[answer `401`](../reference/limitations.md#known-issues), and `red doctor` exits with 2.

---

## 2. Backup and Restore

**Stop the server and copy its whole data folder.** See
[Back up and restore](backup.md) for the commands, how to check a backup, and
which setups support an online backup.

### Trigger an online backup

This only works for a database in a single file, without a vault, and with a
remote store. The official builds have no S3. Make it while no updates are running.

```bash
curl -X POST http://<host>:<port>/admin/backup \
  -H "Authorization: Bearer $RED_ADMIN_TOKEN"
```

Check that the answer has `"uploaded": true`. With a folder as the store, also
[check where your online backups are](backup.md#check-where-your-online-backups-are).

### Restore an online backup

Start the server with an empty data folder, `RED_AUTO_RESTORE=true` and the same
store settings. It fetches the newest backup.

Don't use `POST /admin/restore` on a server that is in use. It writes to the
database file that this server has open.

---

## 3. Failover and Promotion

You promote a replica by hand.

> [!WARNING]
> **Rows that only the old primary had are not on the promoted server.** Copy the
> folder of the old primary before you empty it (step 4).
>
> **After a crash of the primary, a replica can also have old or deleted rows,** and its
> status doesn't show it. If the primary can start again, build the replicas again before
> you promote one. See the [known issue](../reference/limitations.md#known-issues).

### Promote a replica

**Not tested: Kubernetes, a lease on S3, and choosing between several replicas (step 2).** We
tested the other steps with the lease on a local folder (`RED_BACKEND=fs`): with v1.62.23 on
servers without a login, and with v1.62.24 on servers with a login and a vault. We tested the
comparison in step 1 only twice: with an open connection and with a cut one.

**Which token to use:**

| Your servers | `GET /replication/status` | `POST /admin/failover/promote` |
|---|---|---|
| No login | none | `RED_ADMIN_TOKEN`, if it is set |
| A login, `RED_ADMIN_TOKEN` not set | the login token of an administrator | the login token of an administrator |
| A login, `RED_ADMIN_TOKEN` set | the login token of an administrator | `RED_ADMIN_TOKEN` |

You get the login token from `POST /auth/login`. The administrators of the primary also work on
the replica. With a login, start every server with `--vault --require-auth` and
`REDDB_CERTIFICATE`, also in steps 6 and 7.

1. **Stop all writes, and wait until the replicas have caught up.** Then compare two
   numbers from `GET /replication/status`: `last_applied_lsn` on the replica and
   `wal_lsn` on the primary. The replica has caught up when they are the same. If the
   primary has failed, skip this step.

   Don't use `last_seen_primary_lsn` on the replica or `replication_lag_lsn` on the
   primary for this. When the connection was cut in our test, both looked fine while
   20 rows were missing.

2. **Choose the replica with the highest `last_applied_lsn`:**

   ```bash
   for HOST in replica-1 replica-2 replica-3; do
     echo -n "$HOST: "
     curl -sf "http://$HOST:5000/replication/status" \
       -H "Authorization: Bearer $RED_ADMIN_TOKEN" \
       | jq '.last_applied_lsn'
   done
   ```

3. **Stop the old primary.** It must not accept writes any more. Make sure that
   nothing starts it again, such as a service manager.

4. **Copy the folder of the old primary to a safe place.** See
   [Make a backup](backup.md#make-a-backup).

5. **Promote the chosen replica:**

   ```bash
   PROMOTION=$(curl -fsS -X POST http://<chosen>:5000/admin/failover/promote \
     -H "Authorization: Bearer $RED_ADMIN_TOKEN" \
     -d '{"holder_id": "promoter-runbook", "ttl_ms": 60000}')
   echo "$PROMOTION" | jq .
   ```

   **It accepts writes at once**, without a restart, although `next_step` in the
   answer says to restart it first. Note the `term` in the answer, for example `2`.
   You need it in the next two steps.

6. **Restart the promoted server now, before you allow writes again.** Until this
   restart it doesn't renew its writer lease, but it still accepts writes after the
   lease has expired. The new start settings also keep it the primary after later
   restarts. Use the `term` and the `holder_id` from step 5:

   ```bash
   RED_REPLICATION_TERM=2 \
   REDDB_GRPC_MAX_MESSAGE_BYTES=4000000000 \
   RED_LEASE_REQUIRED=true \
   RED_LEASE_HOLDER_ID=promoter-runbook \
   red server --role primary --path /data/reddb.rdb
   ```

   Keep the same backend, remote key and lease prefix, and your other usual options.
   `REDDB_GRPC_MAX_MESSAGE_BYTES` is for step 7: without it, a server with an empty
   folder can't start when there are about 10 MB of rows or more. See
   [Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).

7. **Start every other server with an empty folder and the new term.** This means
   the old primary and all other replicas. Stop the server, move its old folder
   away, and start it without `RED_LEASE_REQUIRED`. Keep your other options, such as
   the bind addresses.

   **Start one server at a time, and only with up to 700 MB of rows.** For each one, the
   new primary needs free memory of about 11 times the size of the rows. See
   [Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).

   **With more than 700 MB of rows,** the promoted server runs alone until this is fixed.
   We have no tested way to add a replica.

   ```bash
   RED_REPLICATION_TERM=2 \
   REDDB_GRPC_MAX_MESSAGE_BYTES=4000000000 \
   red replica --primary-addr http://<new-primary>:<grpc-port> --path /data/reddb.rdb
   ```

   - With a login, also set `REDDB_REPLICATION_USERNAME` and `REDDB_REPLICATION_API_KEY`. The
     users and keys of the old primary are on the new one too. See
     [Authenticated replication](../deployment/replication.md#authenticated-replication).
   - With its old folder, a server can miss rows and still report `healthy`. See the
     [known issue](../reference/limitations.md#known-issues).
   - Without the new term, it gets no new rows. Its status is `connecting`, but
     `/health/ready` still answers `200`.
   - With `RED_LEASE_REQUIRED`, a replica can refuse to start with
     `acquire writer lease: … held by`. It can also take an expired lease, and then
     the promoted server can't start in step 6. Check the old primary for this setting.

8. **Compare the number of rows** in your tables on each server with the new primary.
   Don't rely on `healthy` alone. Delete the old folders only after that.

### If the promotion is refused

The handler refuses (409) when:

- The instance isn't a replica.
- The replica has not completed a successful pull, or its applied LSN is
  behind the latest primary LSN it observed. A previously synchronized replica
  may be in `connecting` after the primary disappears; its retained frontier is
  still checked before promotion.
- Another holder owns a fresh lease. If the old primary crashed or was killed, wait
  until its lease expires: 60 seconds, unless you set `RED_LEASE_TTL_SECS`. After a
  normal stop, you don't have to wait.

A 412 means no remote backend is configured (lease has nowhere to live).

### What the writer lease protects

**Don't rely on `RED_LEASE_REQUIRED` to stop an old primary after a manual promotion
yet. Stop the old primary and make sure it can't start again.** The lease stops it only
if it also has that setting and both servers use the same lease. In v1.62.23, this isn't
always the case. In our test without the setting, the old primary started, and both
servers accepted writes.

The lease holds no data. The promoted database is still the same `.rdb` file.

---

## 4. Secret Rotation

| Secret | How the new value takes effect |
|--------|--------------------------------|
| Admin token in `RED_ADMIN_TOKEN_FILE` | At once |
| Admin token in `RED_ADMIN_TOKEN` | After a restart |
| S3 and HTTP backend credentials | After a restart |
| TLS certificates and keys | After a restart |
| `REDDB_CERTIFICATE` | It can't be replaced. See [Rotation procedure](../security/vault.md#rotation-procedure). |

`SIGHUP` doesn't replace the restart: the server keeps the values that it loaded at the start.

### Admin token rotation

```bash
# Generate a new token
NEW=$(openssl rand -hex 32)
printf '%s' "$NEW" > /run/secrets/admin-token.new
mv /run/secrets/admin-token.new /run/secrets/admin-token
# No restart with RED_ADMIN_TOKEN_FILE. The old token is invalid at once.
```

---

## 5. Monitoring

### `red doctor` thresholds

```bash
red doctor \
  --bind <host>:<port> \
  --token "$RED_ADMIN_TOKEN" \
  --backup-age-warn-secs 600 \
  --backup-age-crit-secs 3600 \
  --wal-lag-warn 1000 \
  --wal-lag-crit 10000 \
  --json
```

Exit codes:

- `0` — healthy, no checks fired.
- `1` — at least one warn (backup older than warn threshold, read-only flag set, etc.).
- `2` — at least one critical (lease lost, divergence, server unreachable, sha256 mismatch).

### Key metrics to alert on

| Metric | Alert when | Why |
|--------|-----------|-----|
| `reddb_health_status` | `< 2` for 5m | Engine isn't ready. |
| `reddb_writer_lease_state{state="not_held"}` | == 1 | Split-brain risk if role is primary. |
| `reddb_backup_age_seconds` | `> 3600` | DR posture degraded. |
| `reddb_wal_archive_lag_records` | `> 10000` | Archive stuck (S3 down? credentials wrong?). |
| `reddb_checkpoint_deferred_wal_bytes` | above zero for more than three checkpoint periods | Periodic checkpoints keep leaving a table a long scan holds unpublished; its changes are only in the WAL, which is not cut. See [WAL & Recovery](../engine/wal.md#a-table-a-reader-holds). |
| `reddb_checkpoint_forced_publications_total` | rising | A periodic checkpoint found a table held by a reader with the WAL at its bound (256 MiB or a quarter of resident memory) and copied the table with writers waiting. Find the scan that does not end. |
| `reddb_replica_apply_errors_total{kind="divergence"}` | `> 0` | Corruption / split-brain — page operator now. |
| `reddb_replica_apply_errors_total{kind="gap"}` | rising | Replica is unhealthy; consider rebootstrap. |
| `reddb_replica_lag_records` | `> 100000` | Replica too far behind to be promoted safely. |
| `reddb_slo_lag_budget_remaining_seconds` | `< 0` | Replica lag exhausted `RED_SLO_REPLICA_LAG_BUDGET_SECONDS`. |
| `reddb_commit_wait_total{outcome="timed_out"}` | rising | `ack_n` policy is too tight or replicas can't keep up. |
| `reddb_quota_rejected_total{principal=...}` | sustained | Caller exceeded `RED_MAX_QPS_PER_CALLER` budget. |
| `reddb_execution_queued` | sustained `> 0` | Server work is waiting for runtime-wide synchronous engine capacity. |
| `reddb_execution_active` | equals `reddb_execution_active_limit` with a rising queue | The engine/storage lane, not socket count, is saturated. |
| `http_execution_queue_wait_seconds` | p99 rising | Engine/storage latency is consuming the request deadline. |
| `http_handler_rejected_total{reason="cap_exhausted"}` | rising | The admitted-request envelope is full; clients should honor `Retry-After`. |

### Dashboards

Standard Prometheus scrape; metrics exposition format `text/plain; version=0.0.4`. The same metrics are surfaced in `/admin/status` as JSON for systems that prefer pull-once over scrape.

---

## 6. Upgrades

### Patch versions (engine 0.x.y → 0.x.z)

[Make a backup](backup.md#make-a-backup), replace the program, and start the server again. Keep
the backup: an older version may not open a folder that a newer one has used.

### Minor versions

Read the release notes for any spec major bumps. The unified `MANIFEST.json` carries `engine_version` so an external verifier can refuse to operate on incompatible catalogs.

### Coordinated upgrade with replicas

1. Upgrade replicas first, one at a time. Wait for `replica.apply_health == healthy` after each.
2. Promote a known-good replica with all the steps in
   [Section 3](#3-failover-and-promotion). It accepts writes at once.
3. Upgrade the old primary before you start it again in step 7 of that section. Like
   every other replica, it needs an empty folder and the new term.

### Panic policy

Release binaries are built with `panic = "abort"`. RedDB treats unexpected panic as process-fatal because unwinding through write, recovery, or replication paths can leave in-memory state inconsistent with the WAL. The recovery contract is: crash fast, let the supervisor restart, replay WAL, and fail closed if WAL/hash-chain validation detects corruption.

Do not wrap engine write paths in broad `catch_unwind` as an availability shortcut. RPC/server boundaries may convert isolated request panics into 500 responses only when the mutation did not enter the storage path.

---

## 7. Common Failure Modes

| Symptom | Diagnosis | Fix |
|---------|-----------|-----|
| `restore failed: chain` | A WAL segment was deleted, replaced, or reordered. | Inspect bucket history; restore to a target_time before the break. |
| `restore failed: integrity` | sha256 mismatch on a snapshot or segment. | Check object-store-side replication / versioning; pick a different snapshot_id. |
| `lease not held — DML rejected` | Heartbeat lost contact with backend (S3 down, lease prefix wrong). | Check `RED_LEASE_PREFIX`, confirm backend reachable, restart. The instance correctly stopped writing — no data loss. |
| Replica `apply_health == divergence` | Same LSN with different payload — corruption or split-brain. | **Stop applying immediately**. Start the replica again with an empty folder, and with [the setting, limit and memory for a new replica](../deployment/replication.md#before-you-start-a-new-replica). Investigate primary integrity. |
| Replica `apply_health == stalled_gap` | The replica has stopped and can miss confirmed changes. The primary keeps them all. | **Don't promote this replica.** Make sure that the primary has free disk space, restart the primary, then build every replica again from an empty folder, in this order. See [the steps](../deployment/replication.md#a-replica-reports-stalled_gap). |
| `429 rate limited` from `/admin/*` | Per-caller quota exhausted. | Inspect `reddb_quota_rejected_total{principal=…}`; raise `RED_MAX_QPS_PER_CALLER` or shed load. |
| Cold start `>10s` | Volume is empty + restore pulling many WAL segments. | Make [online backups](backup.md#make-online-backups-regularly) more often, so that fewer WAL segments are replayed. `RED_BACKUP_INTERVAL_SECS` has no effect. |

---

## 8. Disaster Recovery Drill

Run quarterly:

1. Pick a non-prod cluster.
2. Count the rows of a few tables.
3. Stop the server and [copy its data folder](backup.md#make-a-backup).
4. Restore the copy on another machine or volume, with the same certificate.
5. Start a server on it.
6. Check that `red doctor` doesn't exit with 2, the counts are the same, and sample rows have the expected values.
7. Document the drill outcome (duration, any warns, any data loss).
