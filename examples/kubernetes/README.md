# RedDB on Kubernetes — Official Deployment Examples

Production-hardened Kubernetes deployment manifests and Helm install recipes for
all four RedDB topologies. Every example enforces:

- **Strict network separation:** Client Services expose **HTTP / RedWire / optional PGWire ONLY** with `sessionAffinity: None`. Internal gRPC/supervisor/replication (`55055`) lives strictly on Private Headless Services and is never exposed to clients or Ingress.
- **Default `NetworkPolicy`:** Isolates port `55055` strictly to RedDB cluster/replication pods.
- **Mandatory `REDDB_SUPERVISOR_SHARED_SECRET`:** Injected via Kubernetes `Secret` in `primary-replica` and `cluster` modes.
- **Production reliability:** Required `1`-pod-per-node anti-affinity, `PodDisruptionBudget`, `/health/ready` + `/health/live` + `/health/startup` probes, bounded disk residency (`REDDB_MEMORY_BUDGET`), non-root `readOnlyRootFilesystem: true` containers.

## Topology Matrix

| Mode | Directory | Workload | Use Case |
|---|---|---|---|
| **Standalone** | [`standalone/`](./standalone/README.md) | 1 StatefulSet + PVC | Single-node edge, staging, embedded-to-server workloads |
| **Serverless** | [`serverless/`](./serverless/README.md) | Deployment + bounded RAM + fast drain | Ephemeral / scale-to-zero / remote-backed workloads |
| **Primary-Replica (`1P+NR`)** | [`primary-replica/`](./primary-replica/README.md) | 1 Primary StatefulSet + `N` Replica StatefulSet | Read-heavy scale-out with dedicated RW/RO client endpoints |
| **Cluster (`3N+ RF=3`)** | [`cluster/`](./cluster/README.md) | 3N+ Symmetric StatefulSet (`RF=3`) | High-availability sharded + replicated production clusters |

*(A legacy single-file reference manifest is preserved at [`reddb.yaml`](./reddb.yaml); prefer the mode-specific directories above for new deployments.)*

## Option A — Install with Helm (Recommended)

Install directly from the OCI registry (`oci://ghcr.io/reddb-io/charts/reddb`) or from a local checkout (`./charts/reddb`):

> **These commands pin chart `0.4.0`.** From `0.4.3`, auth is on by default: set
> `auth.vaultPassphrase.existingSecret`, or `auth.enabled=false` for a cluster. See the
> [chart README](../../charts/reddb/README.md) for the `0.4.3` commands.

### 1. Standalone

```bash
helm install reddb oci://ghcr.io/reddb-io/charts/reddb --version 0.4.0 \
  --namespace reddb --create-namespace \
  --set mode=standalone \
  --set storage.memoryBudget=1536MiB
```

### 2. Serverless

```bash
helm install reddb oci://ghcr.io/reddb-io/charts/reddb --version 0.4.0 \
  --namespace reddb --create-namespace \
  --set mode=serverless \
  --set storage.memoryBudget=256MiB \
  --set primary.resources.requests.memory=256Mi \
  --set primary.resources.limits.memory=512Mi \
  --set primary.terminationGracePeriodSeconds=20 \
  --set remote.enabled=true \
  --set remote.backend=s3 \
  --set remote.s3.bucket=reddb-serverless \
  --set remote.s3.existingSecret=reddb-s3 \
  --set serverless.lease.required=true
```

### 3. Primary + `N` Read Replicas (`1P+NR`)

> **Do not use this mode with chart `0.4.2` or earlier.** It starts these pods as separate
> standalone databases, so nothing is replicated. Use chart `0.4.3` or later, or the
> [`primary-replica/`](./primary-replica/README.md) manifest instead.

```bash
kubectl create namespace reddb
kubectl -n reddb create secret generic reddb-supervisor \
  --from-literal=shared-secret="$(openssl rand -hex 32)"

helm install reddb oci://ghcr.io/reddb-io/charts/reddb --version 0.4.0 \
  --namespace reddb \
  --set mode=primary-replica \
  --set replica.replicaCount=2 \
  --set replication.commitPolicy=quorum \
  --set supervisor.sharedSecret.existingSecret=reddb-supervisor
```

### 4. Cluster (`3N+ RF=3`)

```bash
kubectl create namespace reddb
kubectl -n reddb create secret generic reddb-supervisor \
  --from-literal=shared-secret="$(openssl rand -hex 32)"

helm install reddb oci://ghcr.io/reddb-io/charts/reddb --version 0.4.0 \
  --namespace reddb \
  --set mode=cluster \
  --set cluster.replicaCount=3 \
  --set cluster.replicationFactor=3 \
  --set supervisor.sharedSecret.existingSecret=reddb-supervisor
```

*(For single-node local dev clusters such as `kind` or `minikube`, append `--set cluster.podAntiAffinityPreset=soft` or `--set primary.podAntiAffinityPreset=soft --set replica.podAntiAffinityPreset=soft`.)*

## Option B — Apply Plain Kubernetes Manifests (`kubectl apply`)

```bash
# Standalone (create the auth secret first — see standalone/README.md)
kubectl apply -f examples/kubernetes/standalone/manifest.yaml

# Serverless (create the auth secret first — see serverless/README.md)
kubectl apply -f examples/kubernetes/serverless/manifest.yaml

# Primary-Replica (create the secrets and replication users first — see primary-replica/README.md)
kubectl apply -f examples/kubernetes/primary-replica/manifest.yaml

# Cluster 3N+ RF=3 (create the supervisor secret first — see cluster/README.md)
kubectl apply -f examples/kubernetes/cluster/manifest.yaml
```

See each mode's `README.md` for secret creation, scaling, TLS, and verification steps.
