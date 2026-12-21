# RedDB Primary-Replica (`1P+NR`) on Kubernetes

One primary writer `StatefulSet` (`replicas: 1`) paired with a configurable
`N`-replica read-only `StatefulSet` (`replicas: 2` by default — scale freely via
`kubectl scale` or `replica.replicaCount` in Helm).

## Architecture & Security

- **Dedicated Client Services (`sessionAffinity: None`):**
  - Read-Write Client Service: `reddb-primary` (`5050` RedWire, `5000` HTTP)
  - Read-Only Client Service: `reddb-replica` (`5050` RedWire, `5000` HTTP)
  - Neither Client Service exposes internal gRPC (`55055`).
- **Private Headless Replication Service:** `reddb-primary-headless` exposes internal gRPC (`55055`) ONLY; replicas stream WAL over `http://reddb-primary-0.reddb-primary-headless.reddb-ha.svc.cluster.local:55055`.
- **Mandatory Supervisor Secret:** `REDDB_SUPERVISOR_SHARED_SECRET` is injected from Kubernetes Secret `reddb-supervisor` into both primary and replicas.
- **Reliability:** Required pod anti-affinity (`1` pod per node across primary + all replicas), `PodDisruptionBudget` (`maxUnavailable: 1`), `NetworkPolicy` isolating port `55055` strictly to primary/replica pods, `/health/ready` probes.

## Deploy with `kubectl`

```bash
kubectl create namespace reddb-ha

# 1. Create required supervisor shared secret + admin auth secret
kubectl -n reddb-ha create secret generic reddb-supervisor \
  --from-literal=shared-secret="$(openssl rand -hex 32)"

kubectl -n reddb-ha create secret generic reddb-auth \
  --from-literal=username=admin \
  --from-literal=password="$(openssl rand -base64 24)"

# 2. Apply primary + N-replica manifests
kubectl apply -f examples/kubernetes/primary-replica/manifest.yaml

# 3. Scale read replicas to any N (e.g. N=3)
kubectl -n reddb-ha scale statefulset/reddb-replica --replicas=3
```

## Deploy with Helm

```bash
helm install reddb ./charts/reddb \
  --namespace reddb-ha --create-namespace \
  --set mode=primary-replica \
  --set replica.replicaCount=2 \
  --set replication.commitPolicy=quorum \
  --set auth.enabled=true \
  --set auth.existingSecret=reddb-auth \
  --set supervisor.sharedSecret.existingSecret=reddb-supervisor
```
