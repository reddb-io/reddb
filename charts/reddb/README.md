# RedDB Helm Chart

Production-hardened official Helm chart for [RedDB](https://github.com/reddb-io/reddb),
installed from the source of a release.

The chart runs one unified container image (`ghcr.io/reddb-io/reddb`) and
selects any of four deployment topologies through Kubernetes values.

## Quick Start

Get the chart with the source of the release:

```bash
git clone --depth 1 --branch v1.62.24 https://github.com/reddb-io/reddb.git
cd reddb
```

Auth is on by default, so create the vault passphrase first. **Back it up:** every
restart needs the same value, and without it the vault cannot be opened.

```bash
kubectl create secret generic reddb-vault \
  --from-literal=vault-passphrase="$(openssl rand -base64 32)"

# 1. Standalone single-writer (dev/edge)
helm install reddb ./charts/reddb \
  --set auth.vaultPassphrase.existingSecret=reddb-vault

# 2. Serverless writer with bounded memory, remote backend, and lease.
#    The official images don't include S3: build one with the Cargo feature backend-s3,
#    and set image.repository and image.tag.
helm install reddb ./charts/reddb \
  --set mode=serverless \
  --set auth.vaultPassphrase.existingSecret=reddb-vault \
  --set storage.memoryBudget=256MiB \
  --set remote.enabled=true \
  --set remote.backend=s3 \
  --set remote.s3.bucket=reddb-prod \
  --set remote.s3.existingSecret=reddb-s3 \
  --set serverless.lease.required=true

# 3. Primary + configurable N read replicas (1P+NR).
#    Each pod needs its own node, so this one needs 4 nodes.
#    Then follow "Replica credentials": replica pods wait for them.
helm install reddb ./charts/reddb \
  --set mode=primary-replica \
  --set auth.vaultPassphrase.existingSecret=reddb-vault \
  --set replica.replicaCount=3 \
  --set replication.commitPolicy=quorum

# 4. 3N+ RF=3 HA cluster (required anti-affinity, PDB, NetworkPolicy, supervisor secret).
#    Clusters do not support auth yet: anyone who can reach the client Service has full access.
helm install reddb ./charts/reddb \
  --set mode=cluster \
  --set auth.enabled=false \
  --set cluster.replicaCount=3 \
  --set cluster.replicationFactor=3
```

The chart generates the admin password. With the release name `reddb`, read it with:

```bash
kubectl get secret reddb-auth -o jsonpath='{.data.password}' | base64 -d
```

## Use an existing claim for a standalone writer

Use chart **0.5.1 or newer**. Check the chart version with
`helm show chart ./charts/reddb` before restoring data. The older release
in Quick Start ignores this setting and can provision an empty volume.

Set `primary.persistence.existingClaim` to the name of a PersistentVolumeClaim
in the release namespace. The writer mounts it at `/data`. The chart leaves
creation, resizing and deletion of the claim to its owner.

```yaml
mode: standalone
primary:
  persistence:
    enabled: true
    existingClaim: restored-data
```

Leave `storageClass`, `size`, `accessModes` and `annotations` at their defaults.
Those settings configure new claims only. An empty `existingClaim` keeps the
default behavior of creating a claim from the StatefulSet template.

Before mounting a restored volume, stop the previous writer, verify the
database path (default `/data/data.rdb`) and supply the original vault key.
Keep the original admin credentials and reference their matching Secret via
`auth.existingSecret`. An initialized database skips bootstrap, so a generated
password for a fresh release will not reset the stored password.
Only one writer may use the claim. Helm cannot verify its contents or ownership.
Switching between a claim template and a named claim changes an immutable
StatefulSet field. Plan a migration with a verified backup and a new
StatefulSet before making that change.

## Replica credentials

With auth on, each replica connects to the primary as its own user, named after its
pod. Replica pods wait for a Secret that holds their API keys. After the primary is
ready, run `kubectl port-forward statefulset/reddb-primary 5000:5000` in a second
terminal, then (requires `curl` and `jq`; names assume the release name `reddb`):

```bash
URL=http://127.0.0.1:5000
PASSWORD="$(kubectl get secret reddb-auth -o jsonpath='{.data.password}' | base64 -d)"
TOKEN="$(jq -n --arg p "$PASSWORD" '{username: "admin", password: $p}' |
  curl -fsS "$URL/auth/login" -H 'Content-Type: application/json' -d @- | jq -r .token)"
post() { curl -fsS "$URL$1" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d @-; }

POLICY='{"id":"replication","version":1,"statements":[{"effect":"allow","actions":["cluster:replication:stream","cluster:replication:ack"],"resources":["cluster:replication"]}]}'
jq -n --arg q "CREATE POLICY 'replication' AS '$POLICY'" '{query: $q}' | post /query

KEYS=()
for POD in reddb-replica-0 reddb-replica-1 reddb-replica-2; do
  jq -n --arg u "$POD" --arg p "$(openssl rand -hex 24)" '{username: $u, password: $p, role: "read"}' | post /auth/users
  KEY="$(jq -n --arg u "$POD" '{username: $u, name: "replication", role: "read"}' | post /auth/api-keys | jq -r .key)"
  jq -n --arg q "ATTACH POLICY 'replication' TO USER \"$POD\"" '{query: $q}' | post /query
  KEYS+=("--from-literal=$POD=$KEY")
done

kubectl create secret generic reddb-replication "${KEYS[@]}"
```

Before you scale out, create a user and key for each new pod the same way and add the
key to the Secret. Use `replication.credentials.existingSecret` for another Secret name.

## Cluster storage

Each cluster member mounts its own persistent volume at `/data`. Set
`cluster.persistence.size` per member. With three members, the default
`20Gi` requests three separate `20Gi` claims. Set `cluster.persistence.storageClass`
to select a provisioner, or leave it empty to use the default StorageClass.
Adding a member creates a new claim. The stateless router needs no data claim.

Keep `cluster.persistence.enabled=true`. If an existing cluster uses
`emptyDir`, preserve its data before replacing any pods. Migrate to a new
persistent StatefulSet and verify the restored data before retiring the old one.
Helm cannot convert temporary data into a persistent claim during an upgrade.

Leave `storage.preset` and `storage.profile` unset to inherit the deployment
mode. Helm rejects conflicting Cluster and Serverless settings, including literal
topology, storage preset and storage profile overrides in `config.extraEnv` and
`config.extraArgs`. Helm cannot inspect values resolved at runtime.

## Upgrading from 0.4.2

- **`auth.enabled` now defaults to `true`.** An upgrade that relied on the old default
  fails to render until you set `auth.vaultPassphrase.existingSecret`, or
  `auth.enabled=false` to keep anonymous access. Clusters need `auth.enabled=false`.
- **`primary-replica` now replicates.** Before, each replica ran as a separate
  standalone database. A replica that keeps its old volume misses rows the primary
  wrote earlier. Check that the replicas hold nothing you need, then delete their
  PersistentVolumeClaims (`data-reddb-replica-N`) and pods so they start empty.

## Topologies

| `mode` | Workload Shape | Storage Preset | Anti-Affinity | PDB | Supervisor Secret |
|---|---|---|---|---|---|
| `standalone` | 1 writer StatefulSet (`role=standalone`) | `embedded` | — | — | Optional |
| `serverless` | 1 writer StatefulSet + bounded memory + fast drain/shutdown + remote backend | `serverless` | — | — | Optional |
| `primary-replica` | 1 primary StatefulSet + `N` replica StatefulSet (`replica.replicaCount`) | `primary-replica-production-ha` | Required (1 pod/node) | Default (`maxUnavailable: 1`, `N >= 2`) | Required (`Secret`) |
| `cluster` | `3N+` symmetric StatefulSet (`RF=3`) with stable pod DNS & private headless gRPC | `cluster` | Required (1 pod/node) | Default (`maxUnavailable: 1`, `N >= 2`) | Required (`Secret`) |

**Automatic failover:** in `cluster` mode the chart sets `REDDB_SUPERVISOR_PEERS`.
For a primary with replicas, that variable
[can lose confirmed rows](../../docs/legacy/reference/limitations.md#known-issues) in
a failover. We tested `cluster` mode only briefly: one run on v1.62.23 and one on a
test build of v1.62.24, each with one member cut off and later restarted. No confirmed
row was lost. We ran the servers directly, not on Kubernetes. We didn't test a member
that starts while it is cut off, or several failures at once. The chart doesn't set the
variable in `primary-replica` mode, so don't add it there.

## Stateless cluster router

Set `router.enabled=true` in `mode=cluster` to send clients through a separate
Deployment. The router has no data volume, WAL or Raft membership. Its Service
accepts HTTP on port 5000, RedWire on 5050, and optional PostgreSQL wire v3 on
port 5432 when `router.pgWire.enabled=true`. Use `routing=single-endpoint`
in clients. The public topology omits peer addresses. The router uses the
supervisor Secret to fetch topology and forward queries on private gRPC.
The data Service stays `ClusterIP` and HTTP Ingress targets the router.
Keep NetworkPolicy enabled and use a network plugin that enforces it.

```sh
helm upgrade --install my-db ./charts/reddb \
  --set auth.enabled=false \
  --set mode=cluster --set cluster.replicaCount=3 \
  --set router.enabled=true --set router.replicaCount=2
```

The default is two router pods. Set `router.autoscaling.enabled=true` to let
the HPA manage replica count between `minReplicas` and `maxReplicas`. Configure
`router.resources.requests` for the utilization targets. Readiness stays
unavailable until a topology poll succeeds. The liveness probe works while
seeds are offline.

The router accepts bearer authentication and anonymous clients when allowed
by the data nodes. Its listeners speak plaintext HTTP and RedWire. Terminate
client TLS at a trusted proxy and isolate the internal network. Use a direct
data connection for sessions that need transactions. Read-only sessions
require a healthy hot mirror by default.

Optional router operability settings:

- **`router.region`:** Sets `REDDB_ROUTER_REGION` so the router prefers local-region hot mirrors for read-only and `AS OF SYSTEM TIME` follower reads.
- **Router PGWire (`router.pgWire.enabled=true`):** Passes `--pg-bind 0.0.0.0:<router.pgWire.port>` on router pods and opens `router.service.pgPort` (default `5432`) on the router Service for PostgreSQL v3 clients and sticky multi-range transactions.
- **Internal gRPC TLS (`grpc.tls.enabled=true`):** Automatically mounts `grpc.tls.secretName` (and optional `grpc.tls.clientCa.secretName`) onto router pods and wires `REDDB_GRPC_TLS_CERT`, `REDDB_GRPC_TLS_KEY`, and `REDDB_GRPC_TLS_CLIENT_CA` to match data pods.
- **Router metrics (`GET /metrics`):** Router pods emit `prometheus.io/{scrape,port,path}` annotations (overridable via `router.podAnnotations`) and receive a dedicated router `ServiceMonitor` when `metrics.serviceMonitor.enabled=true`.

Cluster runtime controls in `values.yaml` (`mode=cluster`):

- **`cluster.distributedTxn`:** Defaults to `true` (emits `REDDB_CLUSTER_DISTRIBUTED_TXN=true` for 2PC and 1-RTT parallel commits).
- **`cluster.gossip.*`:** Bounded advisory gossip self-healing loop (enabled by default; configures `REDDB_CLUSTER_GOSSIP_*`).
- **`cluster.autonomousPlacement.*`:** Opt-in closed-loop placement reconciler (`enabled: false` by default; configures `REDDB_CLUSTER_AUTONOMOUS_PLACEMENT*`).

## Cluster witness tier

Set `cluster.witness.enabled=true` in `mode=cluster` to deploy a lightweight
quorum tie-breaker `StatefulSet` (`red server --role witness`) with a private
headless Service and optional `PodDisruptionBudget` (`cluster.witness.pdb.enabled`).
Witness pods run only the internal supervisor/control gRPC plane (no data plane
and no client HTTP/RedWire listeners) and store Raft vote/term state on a small
persistent volume (`cluster.witness.persistence.size`, default `1Gi`).

```sh
helm upgrade --install my-db ./charts/reddb \
  --set auth.enabled=false \
  --set mode=cluster \
  --set cluster.replicaCount=2 \
  --set cluster.replicationFactor=2 \
  --set cluster.region=us-east-1 \
  --set 'cluster.zones={us-east-1a,us-east-1b}' \
  --set 'cluster.voters={my-db-reddb-cluster-0,my-db-reddb-cluster-1}' \
  --set cluster.witness.enabled=true \
  --set cluster.witness.replicas=1 \
  --set cluster.witness.zone=us-east-1c
```

When enabled, the chart automatically:

- Appends witness pods to `REDDB_CLUSTER_PEERS` and `REDDB_SUPERVISOR_PEERS` with the `|witness` role suffix.
- Appends witness pod IDs to `REDDB_CLUSTER_VOTERS` when explicit `cluster.voters` is configured.
- Maps `cluster.witness.failureDomain` (or `cluster.witness.zone`) into `REDDB_CLUSTER_FAILURE_DOMAINS`.
- Isolates witness gRPC traffic in `NetworkPolicy` strictly to cluster data and witness pods.

## Observability (ServiceMonitor, PrometheusRule & Grafana Dashboard)

- **`metrics.serviceMonitor.enabled=true`:** Creates a `ServiceMonitor` for RedDB data Services (`reddb.io/service-role: client`) and, when `router.enabled=true`, a dedicated router `ServiceMonitor`, both scraping `port: http` at `/metrics` with consistent `app.kubernetes.io/{component,instance,name}` labels.
- **`monitoring.prometheusRule.enabled=true`:** Creates a `PrometheusRule` (`monitoring.coreos.com/v1`) with production alerts (`RedDBClusterLeaseLost`, `RedDBClusterNodeNotAdmitted`, `RedDBClusterDegradedRanges`, `RedDBClusterDegradedRangesCritical`, `RedDBRouterInventoryMismatch`, `RedDBClusterSnapshotThrottleSustained`, `RedDBReplicaApplyHalted`, `RedDBReplicaHighLag`, `RedDBWalArchiveLagHigh`, `RedDBVolumeSpaceLow`, `RedDBAutonomousPlacementCircuitOpen`, `RedDBOnlineSchemaChangeFailures`, `RedDBDistributedJoinErrors`, `RedDBRouterTlsReloadFailures`). Customize discovery labels via `monitoring.prometheusRule.additionalLabels`, target namespace via `monitoring.prometheusRule.namespace`, and alert windows/limits via `monitoring.prometheusRule.thresholds.*`.
- **`monitoring.grafanaDashboard.enabled=true`:** Creates a `ConfigMap` containing `reddb-cluster-overview.json` labeled `grafana_dashboard: "1"` (configurable via `monitoring.grafanaDashboard.label` / `labelValue`) and annotated `grafana_folder: "RedDB"` (configurable via `monitoring.grafanaDashboard.folderAnnotation` / `folder`) for `kube-prometheus-stack` sidecar auto-discovery.

## Strict Network Separation

The chart enforces strict separation between client-facing and internal control/replication planes across every mode:

- **Client Service (`<release>-primary`, `<release>-replica`, `<release>-cluster`):**
  - Explicit `sessionAffinity: None` for balanced multi-node routing.
  - Exposes **client ports ONLY**: RedWire (`5050`), RedWire TLS (`5051`, when `wire.tls.enabled`), HTTP (`5000`), HTTPS (`5443`, when `http.tls.enabled`), and optional PGWire (`5432`, when `pgWire.enabled`).
  - **NEVER exposes internal gRPC / supervisor / replication ports (`55055` / `55555`).**
- **Private Headless Service (`*-headless`):**
  - `clusterIP: None`, `publishNotReadyAddresses: true`.
  - Exposes **internal gRPC / supervisor / replication ports ONLY** (`55055`, plus `55555` when `grpc.tls.enabled`).
  - Used exclusively for primary-replica WAL streaming (`REDDB_PRIMARY_ADDR`) and cluster peer/supervisor RPCs (`REDDB_CLUSTER_PEERS`, `REDDB_SUPERVISOR_PEERS`).
- **Default `NetworkPolicy` (`networkPolicy.enabled: true`):**
  - Isolates internal gRPC (`55055` / `55555`) strictly to pods belonging to this RedDB release.
  - Never opens internal gRPC to `networkPolicy.ingressFrom` or external namespaces.
- **Ingress (`ingress.enabled`):**
  - Routes HTTP traffic to Client Services only; rejects internal/headless/gRPC backends fail-closed.

## Security Defaults

- **Non-root & hardened containers:** UID/GID `10001`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `seccompProfile: RuntimeDefault`, `automountServiceAccountToken: false`.
- **Supervisor shared secret (`REDDB_SUPERVISOR_SHARED_SECRET`):**
  - Automatically provisioned via Kubernetes Secret (`<release>-supervisor`, preserved across upgrades) or an operator-managed `supervisor.sharedSecret.existingSecret` in `cluster` and `primary-replica` modes.
  - Fails closed at template time if disabled when required (`cluster` mode or authenticated `primary-replica` mode).
- **Auth bootstrap & vault:**
  - `auth.enabled=true` is the default. On `standalone`, `serverless`, or `primary-replica`, only the writer pod receives `REDDB_PRESET=production`, `REDDB_USERNAME`, and `REDDB_PASSWORD`. Replica pods never receive bootstrap credentials.
  - It needs a vault key: `auth.vaultPassphrase.existingSecret`, or `REDDB_VAULT_PASSPHRASE` or `REDDB_BOOTSTRAP_CERT_OUT` in `config.extraEnv`. Without one, the chart refuses to render. The chart never generates a passphrase, because losing it would lock you out.
  - Replicas get the vault passphrase and their own replication API key, and keep auth required.
  - `auth.enabled=false` sets `REDDB_NO_AUTH=true`, which overrides the image's required auth. **Anyone who can reach the client Service then has full access.**
  - The chart does not disable auth when `config.extraEnv` or `config.extraArgs` contain auth settings, when `config.extraEnvFrom` is used, or when `auth.vault.enabled` or `config.vault` is on. To run anonymously with `extraEnvFrom`, for example for S3 credentials, add `REDDB_NO_AUTH=true` to `config.extraEnv`.
  - Vault certificates can be supplied via `auth.vault.certificate.existingSecret` (env or `fileMount`).

### Cluster bootstrap contract

Cluster members are symmetric and non-owner: no member can independently prove it is the reserved global system range owner (ADR 0058). Therefore:

- Default `cluster` values render no bootstrap credentials (`REDDB_PRESET`, `REDDB_USERNAME`, `REDDB_PASSWORD`, `REDDB_BOOTSTRAP_MANIFEST` are never rendered into cluster pods).
- Cluster members and routers run anonymously with `REDDB_NO_AUTH=true`. The runtime rejects any other first boot of a cluster member.
- `auth.enabled=true` in `mode=cluster` fails closed at render time until the reserved global system range owner path lands.
- `auth.vault.certificate.existingSecret` can still be mounted on cluster pods to unseal an already-bootstrapped encrypted store.

## Production Reliability Defaults

- **Required pod anti-affinity (`1` pod per node) & composable node pinning:** Enabled by default (`podAntiAffinityPreset: hard`) for `cluster` and `primary-replica` (ensuring primary and replicas never co-locate on the same host). Use `placement.allowedHostnames` (e.g. `["worker-03", "worker-06", "worker-07"]`), `<role>.allowedHostnames`, `<role>.nodeAffinity`, or `<role>.affinity.nodeAffinity` to target dedicated database nodes while **preserving** the default required `podAntiAffinity`. Set `podAntiAffinityPreset: soft` or `none` on single-node local clusters (`kind`, `minikube`, `k3s`).
- **`PodDisruptionBudget`:** Enabled by default (`maxUnavailable: 1`) whenever `cluster.replicaCount > 1` or `replica.replicaCount > 1`.
- **Native HTTP health probes:** `/health/startup`, `/health/live`, and `/health/ready` against the in-pod HTTP listener (`probes.type: httpGet`). The default startup probe allows about 30 minutes for local recovery. Readiness also waits for initial range copies and a quorum lease in a cluster.
- **Exec probes** (`probes.type: exec`) run `red health --http` for both startup and liveness. They can pass during recovery. Readiness runs `red health ready --http`.
- **Bounded disk residency:** Configure `storage.memoryBudget` (e.g. `"1536MiB"`, `"256MiB"` — uses `B`/`KiB`/`MiB`/`GiB` units) alongside container memory requests/limits. When unset, RedDB automatically detects the container cgroup memory limit.
- **Subsystem startup policy:** Leave `config.startupPolicy` empty to inherit the server default (`adaptive`), or set it to `adaptive`, `eager`, or `lazy` to emit `REDDB_STARTUP_POLICY` on server pods.

## Plain Kubernetes Manifests

Copy-paste-ready manifests (without Helm) for all four modes live under [`examples/kubernetes/`](../../examples/kubernetes/README.md).

## Verification

```bash
./scripts/ci/verify-helm-chart.sh
# Boot real processes with the release image ENV plus the rendered pod env:
python3 tests/system/test-helm-release-boot.py --binary target/debug/red --rounds 5
```

## Uninstall

```bash
helm uninstall reddb
```

Review retained claims separately. Delete a claim only after verifying its
owner and confirming that its data is no longer needed.
