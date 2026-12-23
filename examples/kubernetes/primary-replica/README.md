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
  --from-literal=password="$(openssl rand -base64 24)" \
  --from-literal=vault-passphrase="$(openssl rand -base64 32)"

# 2. Apply primary + N-replica manifests. Replica pods wait for the
#    reddb-replication Secret created below.
kubectl apply -f examples/kubernetes/primary-replica/manifest.yaml
kubectl -n reddb-ha rollout status statefulset/reddb-primary
```

Back up `vault-passphrase` before you store data. Every restart needs the same value,
and without it the vault cannot be opened.

### Give each replica its own replication user

Replicas authenticate to the primary with an API key. Each one needs its own user,
named after its pod. In a second terminal, run
`kubectl -n reddb-ha port-forward statefulset/reddb-primary 5000:5000`, then
(requires `curl` and `jq`):

```bash
URL=http://127.0.0.1:5000
PASSWORD="$(kubectl -n reddb-ha get secret reddb-auth -o jsonpath='{.data.password}' | base64 -d)"
TOKEN="$(jq -n --arg p "$PASSWORD" '{username: "admin", password: $p}' |
  curl -fsS "$URL/auth/login" -H 'Content-Type: application/json' -d @- | jq -r .token)"
post() { curl -fsS "$URL$1" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d @-; }

POLICY='{"id":"replication","version":1,"statements":[{"effect":"allow","actions":["cluster:replication:stream","cluster:replication:ack"],"resources":["cluster:replication"]}]}'
jq -n --arg q "CREATE POLICY 'replication' AS '$POLICY'" '{query: $q}' | post /query

KEYS=()
for POD in reddb-replica-0 reddb-replica-1; do
  jq -n --arg u "$POD" --arg p "$(openssl rand -hex 24)" '{username: $u, password: $p, role: "read"}' | post /auth/users
  KEY="$(jq -n --arg u "$POD" '{username: $u, name: "replication", role: "read"}' | post /auth/api-keys | jq -r .key)"
  jq -n --arg q "ATTACH POLICY 'replication' TO USER \"$POD\"" '{query: $q}' | post /query
  KEYS+=("--from-literal=$POD=$KEY")
done

kubectl -n reddb-ha create secret generic reddb-replication "${KEYS[@]}"
kubectl -n reddb-ha rollout status statefulset/reddb-replica
```

Before you scale out, create a user and key for each new pod (`reddb-replica-2`, ...)
the same way and add the key to the `reddb-replication` Secret. Then scale:

```bash
kubectl -n reddb-ha scale statefulset/reddb-replica --replicas=3
```

## Deploy with Helm

Use this instead of `kubectl apply`, and create the two Secrets from step 1 first.
Then give each replica its replication user as above.

> **Requires chart 0.4.3 or later.** Earlier charts start the primary and the replicas
> as separate standalone databases, so nothing is replicated.

```bash
helm install reddb ./charts/reddb \
  --namespace reddb-ha --create-namespace \
  --set mode=primary-replica \
  --set replica.replicaCount=2 \
  --set replication.commitPolicy=quorum \
  --set auth.existingSecret=reddb-auth \
  --set auth.vaultPassphrase.existingSecret=reddb-auth \
  --set supervisor.sharedSecret.existingSecret=reddb-supervisor
```
