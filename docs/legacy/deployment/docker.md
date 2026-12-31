# Docker Deployment

RedDB ships as a single binary that runs inside a minimal Docker container.
The same image is used for serverless, primary-replica, and cluster-shaped
deployments. Runtime shape is selected by env vars, with command args reserved
for explicit overrides; do not use topology-specific images.

The container image defaults to the standard container listener contract:

- RedWire on `0.0.0.0:5050`
- gRPC on `0.0.0.0:55055`
- HTTP/Web/health on `0.0.0.0:5000`
- optional TLS/extra listener on `0.0.0.0:55555` when enabled
- data file at `/data/red/database.rdb`

The convention is intentional: product-facing/local development ports use the
`50xx` range, while infrastructure/control-plane listeners and local infra
emulator host ports use the `55xxx` range.

## Build the Image

```bash
docker build -t reddb .
```

## Run the Default Container

```bash
docker run --rm -it \
  -p 5050:5050 \
  -p 55055:55055 \
  -p 5000:5000 \
  -v $(pwd)/data:/data \
  -v $(pwd)/secrets:/run/secrets:ro \
  -e REDDB_USERNAME_FILE=/run/secrets/reddb_username \
  -e REDDB_PASSWORD_FILE=/run/secrets/reddb_password \
  -e REDDB_VAULT_PASSPHRASE_FILE=/run/secrets/reddb_vault_passphrase \
  --name reddb \
  reddb
```

The image `CMD` is intentionally just:

```dockerfile
CMD ["server"]
```

The image env supplies `REDDB_DATA_PATH=/data/red/database.rdb`,
`REDDB_WIRE_BIND_ADDR=0.0.0.0:5050`,
`REDDB_GRPC_BIND_ADDR=0.0.0.0:55055`,
`REDDB_HTTP_BIND_ADDR=0.0.0.0:5000`, `REDDB_VAULT=true`, and
`REDDB_BOOTSTRAP_PRESET=production`. First boot therefore requires the
username, password, and vault passphrase secret files shown above. Reuse the
same vault passphrase when restarting the persisted `/data` volume.

## Persistent data path and upgrades

Mount the persistent volume at `/data`. New containers use
`/data/red/database.rdb`; when an adjacent external unified WAL is used, its
path is `/data/red/database.rdb-uwal`. Layout-specific WAL, metadata and auxiliary files
also belong on this volume. The image creates `/data/red` for its non-root
user. A bind mount hides the image directory, so prepare a writable `red`
subdirectory for the runtime UID before starting with a host directory.

An explicit `--path` or `REDDB_DATA_PATH` still selects a different database.
Before upgrading an existing volume from the previous `/data/data.rdb`
default, pin `REDDB_DATA_PATH=/data/data.rdb` to keep opening its current data.
The new default does not discover or migrate an existing database: an absent
target can initialize a new database.

To adopt the new path, first make and check a
[stopped copy](../operations/backup.md) of the whole volume, and record data,
indexes and authentication checks. Stop every writer, inventory the complete
native file family (including WAL, metadata and support directories), then
relocate it on the same volume using the engine's filename/layout contract.
A renamed main file requires matching companion names. Do not move only the
`.rdb` or infer completeness from a logical export. Keep certificates and
runtime credentials unchanged. Validate hashes before reopening, then repeat
write, checkpoint, restart, indexed-read and authentication checks. Resume
consumers only after acceptance. A rollback after new writes must preserve
those writes; never replace them with an older backup.

## Container Topology Contract

Use one image and make the topology explicit:

| Topology | Command shape | Required storage env |
|---|---|---|
| `serverless` | `CMD ["server"]` | `REDDB_TOPOLOGY=serverless`, `REDDB_NODE_ROLE=serverless`, `REDDB_STORAGE_PRESET=serverless` |
| `primary-replica` primary | `CMD ["server"]` | `REDDB_TOPOLOGY=primary-replica`, `REDDB_NODE_ROLE=primary`, `REDDB_STORAGE_PRESET=primary-replica-production-ha` |
| `primary-replica` replica | `CMD ["server"]` | same storage env plus `REDDB_NODE_ROLE=replica` and `REDDB_PRIMARY_ADDR=http://primary:55055` |
| `cluster` | `CMD ["server"]` | `REDDB_TOPOLOGY=cluster`, `REDDB_NODE_ROLE=cluster-member`, `REDDB_STORAGE_PRESET=cluster`, cluster identity/discovery env |

`embedded` is a library/local mode and is not a separate production container
topology.

The common env contract is:

```bash
REDDB_TOPOLOGY=serverless|primary-replica|cluster
REDDB_NODE_ROLE=serverless|primary|replica|cluster-member
REDDB_STORAGE_PRESET=serverless|primary-replica-production-ha|cluster
REDDB_STORAGE_PROFILE=serverless|primary-replica|cluster
REDDB_STORAGE_PACKAGING=operational-directory
REDDB_REPLICA_COUNT=3
REDDB_PRIMARY_ADDR=http://primary:55055
REDDB_CONFIG_FILE=/etc/reddb/config.json
REDDB_VAULT=false|true
```

The binary consumes `REDDB_TOPOLOGY`, `REDDB_NODE_ROLE`, and
`REDDB_PRIMARY_ADDR` as the human topology layer when explicit args are absent.
They compile into the process role, replica upstream, and storage defaults.
`REDDB_CONFIG_FILE` is resolved by the same operational bootstrap contract; the
runtime still applies the file after storage opens so write-if-absent
`red.config` semantics are preserved:

- `serverless` runs the standalone process role with serverless storage.
- `primary-replica` declares `REDDB_NODE_ROLE=primary|replica`; the rendered
  command selects the process role.
- `cluster` runs the standalone process role today with cluster storage and
  cluster discovery env. **It has no login yet, so run it only in a private
  network.** The range ownership and sharding contract is documented
  in [Cluster Sharding](../architecture/cluster-sharding.md); the container
  profile should not be treated as full production multi-writer serving yet.

`REDDB_STORAGE_*` overrides the topology-derived storage default, and
`REDDB_CLUSTER_*` remains the cluster identity/discovery contract.

## Auth First Boot

The complete first-boot contract is documented in
[First Boot Contract](./first-boot.md).

For an automatic first boot, set the production preset only on the writer
container:

```bash
REDDB_PRESET=production
REDDB_USERNAME=admin
REDDB_PASSWORD_FILE=/run/secrets/reddb_password
```

Use this on:

- the `serverless` container
- the `primary` container in `primary-replica`

Do not set these variables on `red replica` containers. A replica should receive
the replicated auth state from its primary, not create its own first admin. The
same rule applies to Docker secrets with `_FILE` variables. For `cluster`, the
Compose profile is a stable identity/discovery contract today; bootstrap cluster
admins only after a concrete writer/volume bootstrap path is selected. The
`red server` CLI rejects bootstrap env in cluster-shaped boots unless
`--no-auth` or `--dev` is explicit.

When vault is enabled, prefer `red bootstrap --vault` in a one-off container
mounted to the same data volume. If you use `REDDB_PRESET=production` for
first-start bootstrap, set `REDDB_BOOTSTRAP_CERT_OUT` to a file and copy the certificate from
there to the runtime secret before any restart.

## Persist Data

Mount a volume to `/data` to persist the database across container restarts:

```bash
mkdir -p data

docker run -d \
  -p 5050:5050 \
  -p 55055:55055 \
  -p 5000:5000 \
  -v $(pwd)/data:/data \
  --restart unless-stopped \
  --name reddb \
  reddb
```

## Override Transport Binds

Use environment variables when you want to keep the default entrypoint. The
image command includes explicit bind args, so override the command as well when
you need bind env vars to change listener addresses:

```bash
docker run --rm -it \
  -p 5050:5050 \
  -p 55055:55055 \
  -p 5000:5000 \
  -e REDDB_DATA_PATH=/data/red/database.rdb \
  -e REDDB_WIRE_BIND_ADDR=0.0.0.0:5050 \
  -e REDDB_GRPC_BIND_ADDR=0.0.0.0:55055 \
  -e REDDB_HTTP_BIND_ADDR=0.0.0.0:5000 \
  -v $(pwd)/data:/data \
  reddb server --http
```

Or override the command directly:

```bash
docker run --rm -it \
  -p 5050:5050 \
  -p 55055:55055 \
  -p 5000:5000 \
  -v $(pwd)/data:/data \
  reddb server \
    --path /data/red/database.rdb \
    --wire-bind 0.0.0.0:5050 \
    --grpc-bind 0.0.0.0:55055 \
    --http-bind 0.0.0.0:5000
```

## Docker Compose

The topology snippets below inherit the fail-closed image defaults. Add the
bootstrap and vault secret-file mounts from **With Auth Vault** before starting
them; the service intentionally will not initialize anonymously.

### Single Server

```yaml
services:
  reddb:
    build: .
    ports:
      - "5050:5050"
      - "55055:55055"
      - "5000:5000"
    volumes:
      - reddb-data:/data
    restart: unless-stopped
    environment:
      REDDB_TOPOLOGY: standalone
      REDDB_NODE_ROLE: standalone
      REDDB_STORAGE_PRESET: embedded
      REDDB_STORAGE_PROFILE: embedded
      REDDB_STORAGE_PACKAGING: single-file
      REDDB_REPLICA_COUNT: "0"
      REDDB_VAULT: "true"
      REDDB_REQUIRE_AUTH: "true"
    healthcheck:
      test: ["CMD", "red", "health", "--http", "--bind", "127.0.0.1:5000"]
      interval: 10s
      timeout: 5s
      retries: 3

volumes:
  reddb-data:
```

### Primary + Replica

```yaml
services:
  primary:
    build: .
    ports:
      - "5050:5050"
      - "55055:55055"
      - "5000:5000"
    volumes:
      - primary-data:/data
    restart: unless-stopped
    environment:
      REDDB_TOPOLOGY: primary-replica
      REDDB_NODE_ROLE: primary
      REDDB_STORAGE_PRESET: primary-replica-production-ha
      REDDB_STORAGE_PROFILE: primary-replica
      REDDB_STORAGE_PACKAGING: operational-directory
      REDDB_REPLICA_COUNT: "1"
      REDDB_VAULT: "true"
      REDDB_REQUIRE_AUTH: "true"
    healthcheck:
      test: ["CMD", "red", "health", "--http", "--bind", "127.0.0.1:5000"]
      interval: 10s
      timeout: 5s
      retries: 3

  replica:
    build: .
    ports:
      - "5051:5050"
      - "55056:55055"
      - "5001:5000"
    volumes:
      - replica-data:/data
    depends_on:
      primary:
        condition: service_healthy
    restart: unless-stopped
    environment:
      REDDB_TOPOLOGY: primary-replica
      REDDB_NODE_ROLE: replica
      REDDB_STORAGE_PRESET: primary-replica-production-ha
      REDDB_STORAGE_PROFILE: primary-replica
      REDDB_STORAGE_PACKAGING: operational-directory
      REDDB_REPLICA_COUNT: "1"
      REDDB_PRIMARY_ADDR: http://primary:55055
      REDDB_VAULT: "true"
      REDDB_REQUIRE_AUTH: "true"
    healthcheck:
      test: ["CMD", "red", "health", "--http", "--bind", "127.0.0.1:5000"]
      interval: 10s
      timeout: 5s
      retries: 3

volumes:
  primary-data:
  replica-data:
```

With a login, the replica also needs its own user on the primary:
`REDDB_REPLICATION_USERNAME` and `REDDB_REPLICATION_API_KEY_FILE`. See
[A primary and a replica with a login](../getting-started/docker.md#5-a-primary-and-a-replica-with-a-login).

For full files that can be run directly:

```bash
docker compose -f examples/docker-compose.serverless.yml up --build
docker compose -f examples/docker-compose.replica.yml up --build
docker compose -f examples/docker-compose.cluster.yml up --build
```

The cluster file is for development only. Cluster members cannot use auth yet, so
it accepts anonymous clients with full access and publishes its ports on
`127.0.0.1` only.

### With Auth Vault

Use `examples/docker-compose.vault.yml`. The steps are in
[Production-secure](../getting-started/docker.md#2-production-secure-vault--docker-secrets):
create the administrator once with `red bootstrap` in the same volume, let the container read
the certificate, and start the service.

## Environment Variables

The binary consumes these environment variables directly:

- `REDDB_DATA_PATH`
- `REDDB_TOPOLOGY`
- `REDDB_NODE_ROLE`
- `REDDB_PRIMARY_ADDR`
- `REDDB_WIRE_BIND_ADDR`
- `REDDB_GRPC_BIND_ADDR`
- `REDDB_HTTP_BIND_ADDR`
- `REDDB_VAULT`
- `REDDB_BIND_ADDR` as a legacy `--bind` fallback for the routed front door or
  old single-transport mode
- `REDDB_STORAGE_PRESET`
- `REDDB_STORAGE_PROFILE`
- `REDDB_STORAGE_PACKAGING`
- `REDDB_REPLICA_COUNT`
- `RED_BACKEND`, `RED_REMOTE_KEY`, and backend-specific `RED_S3_*`,
  `RED_FS_PATH`, or `RED_HTTP_BACKEND_*`
- `RED_AUTO_RESTORE`, `RED_BACKUP_ON_SHUTDOWN`, `RED_LEASE_REQUIRED`,
  `RED_LEASE_TTL_SECS`, and `RED_LEASE_PREFIX` for serverless writers
- `RED_PRIMARY_COMMIT_POLICY` (for example `ack_n=2`) and
  `RED_REPLICATION_ACK_TIMEOUT_MS`: which writes wait for replicas, and how long. See
  [Commit Policy](replication.md#commit-policy)

Secrets should come from orchestrator-native secret stores. For Kubernetes and
Docker secrets, either inject them with `valueFrom`/secret env vars or use the
`*_FILE` convention where supported, for example `RED_S3_SECRET_KEY_FILE` or
`REDDB_CERTIFICATE_FILE`.

## Config File Precedence

Mount JSON at `/etc/reddb/config.json` or set `REDDB_CONFIG_FILE` to another
path. The file sets the values of a new database at its first start. Later it only
fills in settings that are not stored yet.

Separate boot/topology config from runtime config:

- Boot config must stay in args/env because it is needed before the DB opens:
  role, primary address, storage preset/profile, remote backend, lease, data
  path, and secret material.
- Runtime config is stored in `red.config` after boot.

Set the durability with `REDDB_DURABILITY`, for example `REDDB_DURABILITY=sync`.
`REDDB_DURABILITY_MODE` and `durability.mode` in the config file have no effect. How
`SET CONFIG` changes it later: [Durability of the server](../getting-started/configuration.md#durability-of-the-server).

For runtime config, env overrides for matrix keys such as
`REDDB_ASK_TIMEOUT_MS` win for the current boot and are not persisted.

You can still pass flags via the Docker `command` for ad hoc overrides:

```bash
docker run -d \
  reddb server \
    --path /data/red/database.rdb \
    --vault \
    --require-auth \
    --wire-bind 0.0.0.0:5050 \
    --grpc-bind 0.0.0.0:55055 \
    --http-bind 0.0.0.0:5000
```

## Health Checks

```bash
# Does the process answer? Use this to decide about a restart
curl -f --max-time 3 http://localhost:5000/health/live

# Can it take requests? Use this to decide about traffic
curl -f --max-time 3 http://localhost:5000/health/ready
```

`/health` gives more details. It answers `503` when the server is degraded, but such a
server can still answer queries, so don't restart it because of that.

The image checks liveness on the HTTP port. This can pass during recovery. To check
readiness from inside the container, run `red health ready --http --bind 127.0.0.1:5000`.

The gRPC check asks for liveness only. During recovery it can also accept
the temporary reply on the dedicated plain gRPC port.

```bash
red health --grpc --bind localhost:55055
```

## Local Dev and CI

The repository ships several compose topologies under `examples/`:

- `examples/docker-compose.min.yml`: single local server
- `examples/docker-compose.replica.yml`: primary + one read replica
- `examples/docker-compose.full.yml`: primary + two read replicas
- `examples/docker-compose.remote.yml`: primary + replica + Floci for remote snapshot/WAL archive testing
- `examples/docker-compose.backup.yml`: single server + Floci for [online backups](../operations/backup.md#online-backup)
- `examples/docker-compose.serverless.yml`: single remote-backed serverless-style node + Floci
- `examples/docker-compose.cluster.yml`: three symmetric cluster-shape members

`examples/` is for manual usage and documentation. The automated test harness uses a separate
test-only compose tree under `tests/compose/`.

There is also a shared local harness for bringing up those test environments and validating them:

```bash
make test-env PROFILE=replica
make test-env PROFILE=remote
make test-env PROFILE=serverless
```

That test harness combines:

- shell checks for health/readiness/control-plane endpoints
- Rust integration tests from `tests/grouped/ai_local_vector/integration_external_env.rs`

To keep an environment up and iterate on the Rust tests only:

```bash
KEEP_UP=1 make test-env-shell PROFILE=replica
make test-env-rust PROFILE=replica
```

Typical local-dev loop:

```bash
docker compose -f examples/docker-compose.replica.yml up -d --build
docker compose -f examples/docker-compose.replica.yml logs -f
curl -s http://127.0.0.1:5000/health
curl -s http://127.0.0.1:5001/health
docker compose -f examples/docker-compose.replica.yml down -v
```

For a step-by-step walkthrough, see [Local Development with Docker](/guides/local-dev-docker.md).

For timeline/backup testing against an S3-compatible backend without cloud infrastructure:

```bash
docker compose -f examples/docker-compose.remote.yml up -d --build
docker compose -f examples/docker-compose.remote.yml logs -f
curl -s http://127.0.0.1:5000/replication/status
curl -s http://127.0.0.1:5001/replication/status
docker compose -f examples/docker-compose.remote.yml down -v
```

The dev topology provisions a local Floci S3 bucket and builds the RedDB image
with `backend-s3` enabled so snapshot/WAL archive flows can be exercised end-to-end.

## Resource Recommendations

| Workload | CPU | Memory | Disk |
|:---------|:----|:-------|:-----|
| Development | 1 core | 256 MB | 100 MB |
| Small production | 2 cores | 1 GB | 10 GB |
| Vector-heavy | 4+ cores | 4+ GB | 50+ GB |
| Graph analytics | 4+ cores | 8+ GB | 20+ GB |

> [!WARNING]
> Always mount a persistent volume for production workloads. Without `-v`, data is lost when the container stops.
