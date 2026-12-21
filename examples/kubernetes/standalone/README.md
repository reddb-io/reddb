# RedDB Standalone on Kubernetes

Single-writer `StatefulSet` with persistent volume (`PVC`), bounded disk residency
(`REDDB_MEMORY_BUDGET`), client-only `Service` (`sessionAffinity: None`),
`/health/ready` probes, and default `NetworkPolicy`.

## Deploy with `kubectl`

```bash
kubectl create namespace reddb-standalone

# Create initial admin credentials out-of-band (never commit real passwords)
kubectl -n reddb-standalone create secret generic reddb-auth \
  --from-literal=username=admin \
  --from-literal=password="$(openssl rand -base64 24)"

# Apply standalone manifests
kubectl apply -f examples/kubernetes/standalone/manifest.yaml

# Wait for readiness
kubectl -n reddb-standalone rollout status statefulset/reddb-standalone
```

## Deploy with Helm

```bash
helm install reddb ./charts/reddb \
  --namespace reddb-standalone --create-namespace \
  --set mode=standalone \
  --set auth.enabled=true \
  --set auth.existingSecret=reddb-auth \
  --set storage.memoryBudget=1536MiB
```

## Connect

- **RedWire:** `red://reddb-standalone.reddb-standalone.svc.cluster.local:5050`
- **HTTP API:** `http://reddb-standalone.reddb-standalone.svc.cluster.local:5000`
- **PGWire (optional):** Uncomment `--pg-bind` + `pgwire` port in `manifest.yaml` (or pass `--set pgWire.enabled=true` in Helm).
