# Remote Backends (S3, R2, NFS, FS, HTTP)

RedDB supports remote storage backends for serverless / replicated
deployments. The backend stores snapshots, WAL segments, the unified
`MANIFEST.json`, and (when enabled) the writer lease.

A backend is no backup by itself. To see which setups support an online backup,
read [Back up and restore](../operations/backup.md#online-backup).

## Available Backends

**The official builds and images include `fs`, `nfs` and `http`.** S3 needs your
own build with the Cargo feature `backend-s3`.

| Backend | Feature flag | `RED_BACKEND=` | Conditional writes (CAS) |
|---------|--------------|----------------|--------------------------|
| Shared filesystem (NFS / EFS) | (always on) | `nfs` or `efs` | Exclusive lockfile creation under `RED_NFS_PATH` |
| Local filesystem | (always on) | `fs` | Content-hash + exclusive `flock` |
| S3 / R2 / Floci / DO Spaces | `backend-s3` | `s3` | ETag + `If-Match` on PUT/DELETE |
| Generic HTTP | `backend-http` | `http` | Opt-in via `RED_HTTP_CONDITIONAL_WRITES=true` |

Pick the backend at runtime via `RED_BACKEND=...`; per-backend
credentials and tuning use the `RED_<BACKEND>_*` family.

The code also has backends for Turso (`backend-turso`) and Cloudflare D1
(`backend-d1`), but `RED_BACKEND` doesn't accept them.

## Conditional-write contract

Backends that implement conditional writes power three core safety
features:

1. **Writer lease** — `RED_LEASE_REQUIRED=true` only works on a
   backend with CAS. The lease object is created/updated/released
   with a precondition; a stale heartbeat loses the race and the
   instance fails closed.
2. **Atomic manifest swap** — the unified `MANIFEST.json` is written
   with `If-Match` against the previous ETag/hash. Concurrent
   writers can never trample each other's catalog.
3. **Snapshot + WAL upload** — segments use precondition headers so
   re-uploads of the same key with different content fail loudly
   instead of overwriting silently.

`AtomicRemoteBackend` (`crates/reddb-server/src/storage/backend/mod.rs`) is the
shared trait surface. Backends that don't implement CAS still work
for plain backup/restore but cannot enforce the writer lease — set
`RED_LEASE_REQUIRED=false` (or omit it) and accept that the
operator is responsible for serialising writers.

## S3 / R2 / Floci / DO Spaces

```bash
export RED_BACKEND=s3
export RED_S3_BUCKET=reddb-prod
export RED_S3_PREFIX=us-east-1/cluster-a
export RED_S3_REGION=us-east-1
export RED_S3_ACCESS_KEY=AKIA...
export RED_S3_SECRET_KEY_FILE=/run/secrets/s3-secret
# Floci / R2: set the endpoint
export RED_S3_ENDPOINT=https://abc.r2.cloudflarestorage.com
export RED_S3_PATH_STYLE=true                  # MinIO and a few R2 setups need this
red server --path /var/lib/reddb/data.rdb --http-bind 0.0.0.0:5000
```

Compatible with AWS S3, Cloudflare R2, Floci for local AWS-compatible
testing, DigitalOcean Spaces, Backblaze B2 (with `path_style=true`),
Wasabi, and any service that honours the standard S3 ETag + `If-Match`
semantics.

A service can accept `If-Match` and still ignore it. Qualify a provider
before you set `RED_LEASE_REQUIRED=true`: run the opt-in live test
against a staging bucket.

```bash
REDDB_S3_CAS_FIXTURE=/path/to/fixture.json cargo test -p reddb-io-server \
  --features backend-s3 --test s3_conditional_writes_live -- --ignored
```

Observed in December 2026:

- Cloudflare R2 honours `If-None-Match: *` and `If-Match` on PUT, DELETE
  and `CompleteMultipartUpload`. It passes the test. Its ETag is the content
  MD5, so writing identical bytes produces the same version. Every object
  updated by CAS must therefore change on each write; the lease and snapshot
  head already carry a generation or sequence.
- The OCI Object Storage **S3 Compatibility API** honours only
  `If-None-Match: *`. A stale `If-Match` on PUT or DELETE succeeds and
  overwrites or deletes the object, so it cannot back the writer lease. OCI's
  native Object Storage API honours both headers, but RedDB has no
  native-API backend.

## Local filesystem

Use a host volume or PVC. The backend keeps a content-hash CAS file
so the writer-lease contract still works without an external service.

```bash
export RED_BACKEND=fs
export RED_FS_PATH=/var/lib/reddb/backend
export REDDB_LOCAL_BACKEND_ROOT=/
red server --path /var/lib/reddb/data.rdb --http-bind 0.0.0.0:5000
```

Without `REDDB_LOCAL_BACKEND_ROOT=/`, backups go to the wrong folder. See
[Check where your online backups are](../operations/backup.md#check-where-your-online-backups-are).

The directory needs to be writable by the RedDB process and durable
across restarts. Don't point this at NFS / EFS — POSIX advisory
locks misbehave there. (Use S3 instead for Lambda + EFS.)

## Generic HTTP backend

For appliances with a custom object-store API:

```bash
export RED_BACKEND=http
export RED_HTTP_BACKEND_URL=https://internal-store.example.com/reddb
export RED_HTTP_BACKEND_AUTH_HEADER_FILE=/run/secrets/http-auth
export RED_HTTP_CONDITIONAL_WRITES=true        # opt-in; required for lease
```

The endpoint must implement:

- `GET /<key>` returning `200` + body + `ETag`, or `404`.
- `PUT /<key>` honouring `If-Match: <etag>` and `If-None-Match: *`.
- `DELETE /<key>` honouring `If-Match: <etag>`.

Without `RED_HTTP_CONDITIONAL_WRITES=true` the backend runs in
plain-PUT mode (backup/restore only, no writer lease).

## Use Cases

| Backend | Best For |
|:--------|:---------|
| Local file | Development, single-server production with fast NVMe |
| S3 / R2 | Serverless writers, multi-region DR, the default for `RED_LEASE_REQUIRED=true` |
| Generic HTTP | On-prem appliances, custom object stores |

> [!WARNING]
> Remote backends add network latency to manifest writes and segment
> uploads, **not** to query reads (those serve from the local data
> file).

## See also

- [Replication](replication.md) — commit policy + writer lease
- [Serverless Mode](serverless.md) — `RED_BACKEND` + `RED_AUTO_RESTORE`
- [Operator Runbook §1](../operations/runbook.md#writer-lease-backend-matrix)
- [Manifest Format](../spec/manifest-format.md)
