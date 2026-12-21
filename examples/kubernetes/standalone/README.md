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
  --from-literal=password="$(openssl rand -base64 24)" \
  --from-literal=vault-passphrase="$(openssl rand -base64 32)"

# Apply standalone manifests
kubectl apply -f examples/kubernetes/standalone/manifest.yaml

# Wait for readiness
kubectl -n reddb-standalone rollout status statefulset/reddb-standalone
```

Back up `vault-passphrase` before you store data. Every restart needs the same value,
and without it the vault cannot be opened.

## Deploy with Helm

This uses the `reddb-auth` Secret created above.

```bash
helm install reddb ./charts/reddb \
  --namespace reddb-standalone --create-namespace \
  --set mode=standalone \
  --set auth.enabled=true \
  --set auth.existingSecret=reddb-auth \
  --set-string 'config.extraEnv[0].name=REDDB_VAULT_PASSPHRASE' \
  --set-string 'config.extraEnv[0].valueFrom.secretKeyRef.name=reddb-auth' \
  --set-string 'config.extraEnv[0].valueFrom.secretKeyRef.key=vault-passphrase' \
  --set storage.memoryBudget=1536MiB
```

## Connect

- **RedWire:** `red://reddb-standalone.reddb-standalone.svc.cluster.local:5050`
- **HTTP API:** `http://reddb-standalone.reddb-standalone.svc.cluster.local:5000`
- **PGWire (optional):** Uncomment `--pg-bind` + `pgwire` port in `manifest.yaml` (or pass `--set pgWire.enabled=true` in Helm).
