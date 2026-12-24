# RedDB Serverless on Kubernetes

> [!WARNING]
> **All data is lost when Kubernetes replaces the pod.** The manifest keeps `/data` in an
> `emptyDir`, and as it is, RedDB makes no copy elsewhere. Use it only to try RedDB out.
> To keep data, use [`../standalone/`](../standalone/README.md), which has a volume.

Single-writer `Deployment` tuned for ephemeral / scale-to-zero / remote-backed
environments:

- **Bounded memory (`REDDB_MEMORY_BUDGET=256MiB`):** Explicit memory budget matching container limits (`256Mi` request / `512Mi` limit).
- **Fast shutdown:** `terminationGracePeriodSeconds: 20`.
- **Strict network separation:** Client Service (`sessionAffinity: None`) exposes HTTP and RedWire ONLY (never internal gRPC `55055`).

## Deploy with `kubectl`

```bash
kubectl create namespace reddb-serverless

# Create initial admin credentials out-of-band (never commit real passwords)
kubectl -n reddb-serverless create secret generic reddb-auth \
  --from-literal=username=admin \
  --from-literal=password="$(openssl rand -base64 24)" \
  --from-literal=vault-passphrase="$(openssl rand -base64 32)"

# Apply serverless manifests (defaults to local emptyDir + optional remote backend)
kubectl apply -f examples/kubernetes/serverless/manifest.yaml

# Wait for rollout
kubectl -n reddb-serverless rollout status deployment/reddb-serverless
```

Back up `vault-passphrase` before you store data. Every restart needs the same value,
and without it the vault cannot be opened.

For remote object storage (S3/R2/MinIO), create an S3 credentials Secret and
set `RED_BACKEND: "s3"`, `RED_S3_BUCKET`, `RED_S3_ENDPOINT`, and `RED_LEASE_REQUIRED: "true"`
in `reddb-serverless-config`.

## Deploy with Helm

This uses the `reddb-auth` Secret created above and an S3 credentials Secret named `reddb-s3`.

**The official images don't include S3** and don't start with `backend=s3`. Build your own
image with the Cargo feature `backend-s3`, and set `image.repository` and `image.tag`.

```bash
helm install reddb ./charts/reddb \
  --namespace reddb-serverless --create-namespace \
  --set mode=serverless \
  --set auth.existingSecret=reddb-auth \
  --set auth.vaultPassphrase.existingSecret=reddb-auth \
  --set storage.memoryBudget=256MiB \
  --set primary.resources.requests.memory=256Mi \
  --set primary.resources.limits.memory=512Mi \
  --set primary.terminationGracePeriodSeconds=20 \
  --set serverless.shutdownTimeoutSeconds=15 \
  --set serverless.drainTimeoutSeconds=10 \
  --set remote.enabled=true \
  --set remote.backend=s3 \
  --set remote.s3.bucket=reddb-serverless \
  --set remote.s3.existingSecret=reddb-s3 \
  --set serverless.lease.required=true
```
