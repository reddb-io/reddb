# Docker — Quickstart and Production

RedDB ships as a single static binary in a minimal container image. This
page covers two paths: a one-liner for local development, and a
production-secure pattern using Docker secrets + the encrypted vault.

> [!NOTE]
> Prebuilt images are published to GitHub Container Registry under
> `ghcr.io/reddb-io/*`. If `docker pull ghcr.io/reddb-io/reddb:latest`
> returns `unauthorized`, authenticate to GHCR first:
>
> ```bash
> echo "$GITHUB_TOKEN" | docker login ghcr.io -u "$GITHUB_USER" --password-stdin
> ```
>
> The Compose files in `examples/` use `build:` from your checkout and do not
> require GHCR access.

For deployment to Kubernetes, ECS, App Runner, Cloud Run, or any other
orchestrator, see the platform-specific manifests in [`examples/`](../../../examples/)
and the secret-management patterns in
[`docs/security/vault.md`](../security/vault.md).

---

## 1. Quickstart (no auth, dev only)

Using the prebuilt GHCR image:

```bash
docker run --rm \
  -e REDDB_NO_AUTH=true \
  -p 127.0.0.1:5050:5050 \
  -p 127.0.0.1:55055:55055 \
  -p 127.0.0.1:5000:5000 \
  ghcr.io/reddb-io/reddb:latest
```

If you do not have GHCR access, build locally instead:

```bash
docker build -t reddb .
docker run --rm -e REDDB_NO_AUTH=true \
  -p 127.0.0.1:5050:5050 -p 127.0.0.1:55055:55055 -p 127.0.0.1:5000:5000 reddb
```

That's it. RedDB serves RedWire on port `5050`, gRPC on `55055` and
HTTP/Web/health on `5000`, and starts an in-container ephemeral database. The
`127.0.0.1:` prefix makes the ports reachable only from your machine.

Check that the server is up:

```bash
curl http://127.0.0.1:5000/health/live
# {"phase":"ready","status":"alive"}
```

Run a query:

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query":"SELECT 1"}'
```

> [!WARNING]
> This container runs without authentication. Anyone who can reach the
> published ports can read, write, and delete data. Keep the `127.0.0.1:`
> prefix: a plain `-p 5050:5050` publishes the port on every network interface.

To persist data across container restarts, mount a volume:

```bash
docker run --rm \
  -e REDDB_NO_AUTH=true \
  -p 127.0.0.1:5050:5050 \
  -p 127.0.0.1:55055:55055 \
  -p 127.0.0.1:5000:5000 \
  -v reddb-dev-data:/data \
  ghcr.io/reddb-io/reddb:latest
```

---

The default database is `/data/red/database.rdb`. For existing volumes,
read [Persistent data path and upgrades](../deployment/docker.md#persistent-data-path-and-upgrades)
before changing the image or path.

## 2. Production-secure (vault + Docker secrets)

The file `examples/docker-compose.vault.yml` starts one server with a login. Run all steps in
the folder `examples`. **Never commit the folder `secrets`.**

### Step 1 — Create the database and the administrator

```bash
cd examples
umask 077
mkdir -p secrets
docker volume create reddb-data

# The administrator's password
openssl rand -base64 24 > secrets/admin_password.txt

docker run --rm -i -v reddb-data:/data \
  ghcr.io/reddb-io/reddb:latest \
  bootstrap --path /data/red/database.rdb --vault \
  --username admin --password-stdin --print-certificate \
  < secrets/admin_password.txt > secrets/reddb_certificate.txt
```

The administrator is `admin`, with the password in `secrets/admin_password.txt`. The
certificate has 64 characters and opens only this database.

**Copy both files to your secret manager now.** Nobody can open the database without the
certificate. See [Cloud-native secret managers](../security/vault.md#10-cloud-native-secret-managers).

### Step 2 — Let the container read the certificate

The container runs as user `65532`. With Docker Compose, it reads the file with the owner and
the rights that the file has on your computer:

```bash
docker run --rm -v "$PWD/secrets:/secrets" alpine sh -c \
  'cd /secrets && chown 65532:65532 reddb_certificate.txt && chmod 0400 reddb_certificate.txt'
```

Without this step, the server stops with `no vault credential`.

### Step 3 — Start the server

```bash
docker compose -f docker-compose.vault.yml up -d
docker compose -f docker-compose.vault.yml logs -f
```

Then log in:

```bash
jq -R '{username: "admin", password: .}' secrets/admin_password.txt |
  curl -s http://127.0.0.1:5000/auth/login -H 'content-type: application/json' -d @-
```

If the answer has a `token`, the server is ready.

---

## 3. `docker-compose.vault.yml` walkthrough

Reading the example file line by line.

```yaml
services:
  reddb:
    image: ghcr.io/reddb-io/reddb:latest
```

Use the official multi-arch image. Pin to a specific tag (`:1.2.3`) in
production rather than `:latest`.

```yaml
    ports:
      - "5000:5000"     # HTTP / admin / metrics
      - "5050:5050"     # RedWire binary protocol
      - "55055:55055"     # gRPC API / replica control plane
```

Three standard container transports. PG wire (`--pg-bind`) and an additional
admin port (via `RED_ADMIN_BIND`) are off by default; turn them on if you need
them. `/admin/*` and `/metrics` also stay reachable on port 5000, so block them
in your proxy.

```yaml
    volumes:
      - reddb-data:/data
```

Named volume — the `.rdb` file lives at `/data/red/database.rdb`. Loss of this
volume = total data loss unless you have a [backup](../operations/backup.md). It must be the
volume of step 1: the certificate opens only that database.

```yaml
    environment:
      REDDB_VAULT: "true"
      REDDB_REQUIRE_AUTH: "true"
      REDDB_CERTIFICATE_FILE: /run/secrets/reddb_certificate
```

The `*_FILE` form (preferred over inline `REDDB_CERTIFICATE=...`)
points at the secret mount. The binary expands supported `*_FILE` env vars
during boot, so the secret value is read from the mounted file instead of
being baked into the image.

```yaml
    secrets:
      - reddb_certificate
```

Names the secret bindings. Each named secret in this list is mounted at
`/run/secrets/<name>`.

```yaml
    environment:
      REDDB_VAULT: "true"
      REDDB_REQUIRE_AUTH: "true"
      REDDB_CERTIFICATE_FILE: /run/secrets/reddb_certificate
```

The official image already sets `REDDB_VAULT=true`; this explicit value keeps
the Compose contract visible. The server needs the certificate at every start.

```yaml
    healthcheck:
      test: ["CMD", "red", "health", "--http", "--bind", "127.0.0.1:5000"]
      interval: 10s
      timeout: 5s
      retries: 3
```

`red health --http` waits up to two seconds for HTTP 200 from `/health/live`.
It can succeed while RedDB is still opening the database. Wait for `/health/ready`
to return 200 before sending queries.
Compose marks the container `unhealthy` after three consecutive failures.
Adjust `interval` based on your platform's pull-image latency.

```yaml
secrets:
  reddb_certificate:
    file: ./secrets/reddb_certificate.txt
```

The file of step 1. Plain Docker Compose can only use files: it refuses an `external` secret.
With Docker Swarm, use `external: true` and create the secret with `docker secret create`. For
Kubernetes, see [vault.md §9](../security/vault.md#9-kubernetes).

```yaml
volumes:
  reddb-data:
    external: true
```

The volume of step 1. `external: true` keeps its name as it is, and `docker compose down -v`
doesn't delete it. To back it up, stop the server and copy the whole volume. See
[Back up and restore](../operations/backup.md#with-docker).

---

## 4. Restart and upgrade

### Restart in place

Users, rights and data stay. The server needs only the certificate:

```bash
docker compose -f docker-compose.vault.yml restart reddb
```

Then log in again.

### Upgrade to a new RedDB version

1. Pull the new image:

   ```bash
   echo "$GITHUB_TOKEN" | docker login ghcr.io -u "$GITHUB_USER" --password-stdin
   docker compose -f docker-compose.vault.yml pull
   ```

2. Make a backup. Stop the server and copy the whole volume:

   ```bash
   docker stop -t 60 reddb-vault
   docker run --rm --volumes-from reddb-vault:ro -v "$PWD:/backup" alpine \
     tar -C /data -czf /backup/reddb-before-upgrade.tar.gz .
   ```

   `POST /admin/backup` doesn't work here, because this database has a vault.
   [Check the backup](../operations/backup.md#check-the-backup) before you
   continue.

3. Recreate the container:

   ```bash
   docker compose -f docker-compose.vault.yml up -d
   ```

4. Check readiness. If the database is still opening, wait and try again.

   ```bash
   docker compose -f docker-compose.vault.yml exec reddb \
     red health ready --http --bind 127.0.0.1:5000
   ```

   Then log in and compare the number of rows of a few tables.

Keep the copy from step 2: an older version may not open a data folder that a newer one has
used.

---

## 5. A primary and a replica with a login

The replica needs two things: the certificate of the primary, and its own user on the primary.
Its volume stays empty: it gets the data from the primary.

**1. Create the primary's database.** Do steps 1 and 2 of [section 2](#2-production-secure-vault--docker-secrets)
with the volume `primary-data` instead of `reddb-data`. Then create the replica's volume:

```bash
docker volume create replica-data
```

**2. Save this file** as `docker-compose.replica-vault.yml` in the same folder:

```yaml
services:
  primary:
    image: ghcr.io/reddb-io/reddb:latest
    ports: [ "5050:5050", "55055:55055", "5000:5000" ]
    volumes: [ "primary-data:/data" ]
    environment:
      REDDB_TOPOLOGY: primary-replica
      REDDB_NODE_ROLE: primary
      REDDB_STORAGE_PRESET: primary-replica-production-ha
      REDDB_STORAGE_PROFILE: primary-replica
      REDDB_STORAGE_PACKAGING: operational-directory
      REDDB_REPLICA_COUNT: "1"
      REDDB_VAULT: "true"
      REDDB_REQUIRE_AUTH: "true"
      REDDB_CERTIFICATE_FILE: /run/secrets/reddb_certificate
    secrets: [ reddb_certificate ]

  replica:
    image: ghcr.io/reddb-io/reddb:latest
    ports: [ "5051:5050", "55056:55055", "5001:5000" ]
    volumes: [ "replica-data:/data" ]
    environment:
      REDDB_TOPOLOGY: primary-replica
      REDDB_NODE_ROLE: replica
      REDDB_STORAGE_PRESET: primary-replica-production-ha
      REDDB_STORAGE_PROFILE: primary-replica
      REDDB_STORAGE_PACKAGING: operational-directory
      REDDB_REPLICA_COUNT: "1"
      REDDB_PRIMARY_ADDR: http://primary:55055
      REDDB_REPLICATION_USERNAME: replica1
      REDDB_REPLICATION_API_KEY_FILE: /run/secrets/replica1_key
      REDDB_VAULT: "true"
      REDDB_REQUIRE_AUTH: "true"
      REDDB_CERTIFICATE_FILE: /run/secrets/reddb_certificate
    secrets: [ reddb_certificate, replica1_key ]

secrets:
  reddb_certificate:
    file: ./secrets/reddb_certificate.txt
  replica1_key:
    file: ./secrets/replica1_key.txt

volumes:
  primary-data:
    external: true
  replica-data:
    external: true
```

**3. Start the primary, wait a few seconds, and log in:**

```bash
docker compose -f docker-compose.replica-vault.yml up -d primary

TOKEN=$(jq -R '{username: "admin", password: .}' secrets/admin_password.txt |
  curl -s http://127.0.0.1:5000/auth/login -H 'content-type: application/json' -d @- |
  jq -r .token)
```

**4. Create the replica's user, with only the two rights for replication, and its key:**

```bash
openssl rand -base64 24 > secrets/replica1_password.txt
jq -R '{username: "replica1", password: ., role: "read"}' secrets/replica1_password.txt |
  curl -sX POST http://127.0.0.1:5000/auth/users \
    -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' -d @-

curl -sX PUT http://127.0.0.1:5000/admin/policies/replication \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"id": "replication", "version": 1, "statements": [{"effect": "allow",
       "actions": ["cluster:replication:stream", "cluster:replication:ack"],
       "resources": ["cluster:replication"]}]}'

curl -sX PUT http://127.0.0.1:5000/admin/users/replica1/policies/replication \
  -H "Authorization: Bearer $TOKEN"

curl -sX POST http://127.0.0.1:5000/auth/api-keys \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"username": "replica1", "name": "replication", "role": "read"}' \
  | jq -r .key > secrets/replica1_key.txt

docker run --rm -v "$PWD/secrets:/secrets" alpine sh -c \
  'cd /secrets && chown 65532:65532 replica1_key.txt && chmod 0400 replica1_key.txt'
```

**5. Start the replica:**

```bash
docker compose -f docker-compose.replica-vault.yml up -d replica
```

The users of the primary also work on the replica, at port 5001. Without the user and the key,
the replica stops with `authentication required`. Give every further replica its own user. See
[Authenticated replication](../deployment/replication.md#authenticated-replication), and
[Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica)
if the primary already has data.

---

## 6. Local dev shortcut

For development on your laptop, explicitly set `REDDB_NO_AUTH=true` to bypass
the image's fail-closed production bootstrap. Use this only when:

- You publish the ports on `127.0.0.1` only, as below.
- The data has no privacy implications.
- You're OK with anonymous read/write to your local DB.

```bash
docker run --rm \
  -e REDDB_NO_AUTH=true \
  -p 127.0.0.1:5050:5050 \
  -p 127.0.0.1:55055:55055 \
  -p 127.0.0.1:5000:5000 \
  ghcr.io/reddb-io/reddb:latest
```

Or, to keep data across restarts:

```bash
docker run --rm \
  -e REDDB_NO_AUTH=true \
  -p 127.0.0.1:5050:5050 \
  -p 127.0.0.1:55055:55055 \
  -p 127.0.0.1:5000:5000 \
  -v reddb-dev:/data \
  ghcr.io/reddb-io/reddb:latest
```

The image defaults to `REDDB_VAULT=true` and the `production` bootstrap preset.
`REDDB_NO_AUTH=true` is the explicit, loudly logged local-development escape
hatch. Omit it and provide bootstrap credentials plus either a vault passphrase
or an explicit certificate-output path for durable auth.

---

## 7. Image variants

| Tag                    | Base               | Size (approx) | When to use                                   |
|:-----------------------|:-------------------|:--------------|:----------------------------------------------|
| `:latest` / `:vX.Y.Z`  | `debian:bookworm-slim` | ~80 MB    | Default. Glibc-linked, broad TLS / CA support, easy `apt-get install` for debugging tools. |
| `:vX.Y.Z-musl`         | `scratch` / `gcr.io/distroless/static` | ~20 MB | Static binary (`musl`-linked), no shell, no package manager. Use for hardened deployments. |
| `:vX.Y.Z-alpine`       | `alpine:3.20`      | ~25 MB        | Alpine + apk if you prefer Alpine over Debian. |
| `ghcr.io/reddb-io/reddb:nightly` | `debian-slim` | ~80 MB | Latest `main` build. Do not use in production. |

`:musl` is recommended for production: smaller attack surface, no
shell to exploit, faster cold starts. Use `:debian-slim` if you need
to `docker exec` for debugging.

---

## 8. Healthchecks and signals

### HEALTHCHECK directive

The default image declares:

```dockerfile
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/red", "health", "--http", "--bind", "127.0.0.1:5000"]
```

This checks liveness. For traffic, use [readiness](../reference/health.md#during-recovery).

Use `red doctor` to check `/admin/status` and `/metrics` against the thresholds you set.
It exits `0`, `1` or `2` and needs a token if the server has an
administrator. Don't use it as a health check that restarts the container. See
[`docs/api/cli.md#red-doctor`](../api/cli.md#red-doctor).

### Signal handling

| Signal     | Behavior                                                         |
|:-----------|:-----------------------------------------------------------------|
| `SIGTERM`  | Graceful drain: stop accepting new connections, flush WAL, optionally take a final backup if `RED_BACKUP_ON_SHUTDOWN=true`, exit. Container orchestrators send this on stop. |
| `SIGINT`   | Same as `SIGTERM`.                                               |
| `SIGHUP`   | The server keeps running and writes an audit event. New certificates and storage credentials need a restart. |
| `SIGKILL`  | Process dies immediately. WAL replay on next start recovers any in-flight commits. |

Don't send `SIGUSR1`: the server doesn't handle it, and the operating system then stops
the process. For a checkpoint, call `POST /checkpoint` while no updates are running.

The default termination grace period in the example compose file is
30 seconds. For workloads with large WAL queues, bump it via
`stop_grace_period: 60s`.

```yaml
services:
  reddb:
    # ...
    stop_grace_period: 60s
    environment:
      RED_BACKUP_ON_SHUTDOWN: "true"
```

---

## 9. Cross-references

- [Vault — encrypted auth & secret storage](../security/vault.md) — full reference for the vault, key hierarchy, bootstrap, and recovery.
- [Secret Inventory & Operations](../operations/secrets.md) — every secret in the stack, rotation matrix, incident response.
- [Encryption at Rest](../security/encryption.md) — at-rest posture; pager vs vault scope.
- [Auth & Security Overview](../security/overview.md) — RBAC, RLS, multi-tenancy.
- [Operator Runbook](../operations/runbook.md) — day-2 operations.
- [Helm Chart README](../../../charts/reddb/README.md) — Kubernetes deployment.
- [`examples/` reference manifests](../../../examples/) — ECS, App Runner, Cloud Run, Fly Machines, Nomad, Lambda+EFS.
