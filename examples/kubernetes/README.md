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

Get the chart with the source of the release:

```bash
git clone --depth 1 --branch v1.62.24 https://github.com/reddb-io/reddb.git
cd reddb
```

Then create the Secrets and run `helm install` as described for your mode:

- [Standalone](./standalone/README.md#deploy-with-helm)
- [Serverless](./serverless/README.md#deploy-with-helm)
- [Primary with replicas](./primary-replica/README.md#deploy-with-helm)
- [Cluster](./cluster/README.md#deploy-with-helm)

All options are in the [chart README](../../charts/reddb/README.md).

*(For local clusters with one node, such as `kind` or `minikube`, add `--set cluster.podAntiAffinityPreset=soft` or `--set primary.podAntiAffinityPreset=soft --set replica.podAntiAffinityPreset=soft`.)*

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
