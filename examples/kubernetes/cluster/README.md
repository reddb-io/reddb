# RedDB Cluster (`3N+ RF=3`) on Kubernetes

Symmetric 3-node (or `3N+`, e.g. 5-node) HA cluster with replication factor `3`:

- **Strict Network Separation:**
  - Client Service (`reddb-cluster`, `sessionAffinity: None`) exposes **RedWire (`5050`), HTTP (`5000`), and optional PGWire (`5432`) ONLY** — NEVER internal gRPC (`55055`).
  - Private Headless Cluster Service (`reddb-cluster-headless`, `clusterIP: None`) exposes internal gRPC / supervisor / replication (`55055`) ONLY.
- **Default `NetworkPolicy`:** Restricts port `55055` strictly to `reddb-cluster` pods.
- **Mandatory `REDDB_SUPERVISOR_SHARED_SECRET`:** Injected via Kubernetes Secret `reddb-supervisor`.
- **Production Reliability:** Required `1`-pod-per-node anti-affinity (`requiredDuringSchedulingIgnoredDuringExecution`), `PodDisruptionBudget` (`maxUnavailable: 1`), `/health/ready` readiness probes, bounded disk residency (`REDDB_MEMORY_BUDGET=1536MiB`).

> **No client authentication.** Cluster members cannot bootstrap auth yet, so this
> manifest accepts anonymous clients with full access. Its `NetworkPolicy` limits
> clients to the `reddb-cluster` namespace, but only if your CNI enforces policies.

> **Failover is not fully tested.** This manifest sets `REDDB_SUPERVISOR_PEERS`. For a
> primary with replicas, that variable
> [can lose confirmed rows](../../../docs/legacy/reference/limitations.md#known-issues)
> in a failover. We tested a cluster only briefly: one run on v1.62.23 and one on a test
> build of v1.62.24, each with one member cut off and later restarted. No confirmed row
> was lost. We ran the servers directly, not on Kubernetes. We didn't test a member that
> starts while it is cut off, or several failures at once.

## Deploy with `kubectl`

```bash
kubectl create namespace reddb-cluster

# 1. Create required supervisor shared secret out-of-band
kubectl -n reddb-cluster create secret generic reddb-supervisor \
  --from-literal=shared-secret="$(openssl rand -hex 32)"

# 2. Apply 3N+ RF=3 cluster manifests
kubectl apply -f examples/kubernetes/cluster/manifest.yaml

# 3. Verify all 3 pods spread across 3 distinct nodes and reach Ready
kubectl -n reddb-cluster get pods -o wide
```

## Deploy with Helm

Clusters need an explicit `auth.enabled=false`. The warning above applies here too.

```bash
helm install reddb ./charts/reddb \
  --namespace reddb-cluster --create-namespace \
  --set mode=cluster \
  --set auth.enabled=false \
  --set cluster.replicaCount=3 \
  --set cluster.replicationFactor=3 \
  --set storage.memoryBudget=1536MiB \
  --set supervisor.sharedSecret.existingSecret=reddb-supervisor
```

*(For single-node dev clusters such as `kind` or `minikube`, override anti-affinity with `--set cluster.podAntiAffinityPreset=soft`.)*
