# Kubernetes and Helm

RedDB uses a single container image for Kubernetes. The Helm chart selects the
topology by rendering different args, env vars, StatefulSets, and Services.

## Modes

| Mode | Pods | Command | Storage preset |
|---|---:|---|---|
| `serverless` | 1 writer | `red server` | `serverless` |
| `primary-replica` | 1 primary + N replicas | primary: `red server --role primary`; replicas: `red replica` | `primary-replica-production-ha` |
| `cluster` | N symmetric members | `red server --role standalone` today, with cluster storage/discovery env | `cluster` |

`standalone` remains available for compatibility and local demos. Embedded mode
is not a Kubernetes production topology.

## Serverless

```yaml
mode: serverless

remote:
  enabled: true
  backend: s3
  key: prod/main/data.rdb
  s3:
    endpoint: https://s3.us-east-1.amazonaws.com
    bucket: reddb-prod
    region: us-east-1
    existingSecret: reddb-s3
    accessKeyKey: access-key
    secretKeyKey: secret-key

serverless:
  autoRestore: true
  backupOnShutdown: true
  lease:
    required: true
```

**The official images don't include S3** and don't start with `backend: s3`. Build your own
image with the Cargo feature `backend-s3`, and set `image.repository` and `image.tag`.

`serverless.lease.required=true` should be used when more than one runtime can
attach to the same remote key. The selected backend must support CAS/conditional
writes.

## Primary-Replica

```yaml
mode: primary-replica

replica:
  replicaCount: 3

replication:
  commitPolicy: quorum
```

For primary-only operation with the same storage profile:

```yaml
mode: primary-replica
replica:
  replicaCount: 0
```

The chart renders replicas only when `replica.replicaCount > 0`.

**Don't change `mode` from `standalone` to `primary-replica` on an existing release.** Both
modes use the same volume, and a primary can't start with the database of a single server.
Install a new release with `mode: primary-replica` instead, and
[move the rows](../reference/limitations.md#known-issues), see "A database created by a
single server can't be started as a primary". We know this from the chart's templates and
from tests without Kubernetes.

## Cluster

**A cluster with several writing servers has no login yet.** Run it only in a private network.
[See the messages](../architecture/cluster-sharding.md).

```yaml
mode: cluster
cluster:
  replicaCount: 3
```

The chart gives each pod a stable StatefulSet DNS name and sets
`REDDB_CLUSTER_PEERS`. The current binary does not expose a separate
`--role cluster`; cluster pods use `red server --role standalone` with
`REDDB_STORAGE_PRESET=cluster` and `RED_CLUSTER_HA_INTENT=declared`. The range
ownership and sharding contract is documented in
[Cluster Sharding](../architecture/cluster-sharding.md); this Helm mode should
not be treated as full production multi-writer serving yet.

In this mode the chart also sets `REDDB_SUPERVISOR_PEERS`. For a primary with
replicas, that variable [can lose confirmed rows](../reference/limitations.md#known-issues)
in a failover. We tested cluster mode only briefly: one run on v1.62.23 and one on a
test build of v1.62.24, each with one member cut off and later restarted. No confirmed
row was lost. We ran the servers directly, not on Kubernetes. We didn't test a member
that starts while it is cut off, or several failures at once. The chart doesn't set the
variable in `primary-replica` mode, so don't add it there.

## Config File

```yaml
config:
  file:
    enabled: true
    inline:
      vcs:
        default_branch: main
```

The file mounts at `/etc/reddb/config.json`, and `REDDB_CONFIG_FILE` points to
it. It sets the values of a new database at its first start. Later it only fills
in settings that are not stored yet, and the log names the others.

**Up to v1.62.26, the file doesn't set most settings.** Don't use it for backups
or the log there:
[see what to use instead](../reference/limitations.md#known-issues).

Set the log level with `config.logLevel`, and the format with an option:

```yaml
config:
  logLevel: info
  extraArgs: ["--log-format", "json"]
```

Separate boot/topology config from runtime config:

- Boot config remains args/env: topology, node role, process role, primary
  address, storage preset/profile, remote backend, lease settings, data path,
  config file path, and secrets. The human topology env layer documents the
  selected topology and keeps storage env consistent; process roles come from
  chart-rendered args, and storage env overrides mode-derived storage defaults.
- Runtime config lives in `red.config`.
- Env overrides for config-matrix keys win for the current boot and are not
  persisted.

## Secrets

The complete first-boot contract is documented in
[First Boot Contract](./first-boot.md).

Use Kubernetes Secrets for credentials:

```yaml
auth:
  enabled: true
  existingSecret: reddb-admin

remote:
  enabled: true
  backend: s3
  s3:
    existingSecret: reddb-s3
```

For secret-file workflows, mount the Secret with `extraSecretMounts` and pass the
matching `*_FILE` env var through `config.extraEnv`.

When `auth.enabled=true`, the chart renders `REDDB_PRESET=production`,
`REDDB_USERNAME`, and `REDDB_PASSWORD` only into the writer StatefulSet: the
serverless pod or the primary pod. Replica StatefulSets never receive bootstrap
credentials. `mode=cluster` rejects `auth.enabled=true`; bootstrap cluster
admins only after a concrete writer/volume bootstrap path is selected. The
`red server` CLI also rejects bootstrap env in cluster-shaped boots unless
`--no-auth` or `--dev` is explicit.

When vault is enabled, bootstrap must happen against the writer database volume
or via HTTP after the writer is running. The chart's legacy
`auth.vault.bootstrapJob` is disabled fail-closed because it bootstrapped an
`emptyDir` database unrelated to the StatefulSet PVC.
