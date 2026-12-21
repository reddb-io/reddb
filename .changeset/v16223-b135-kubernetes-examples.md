---
"@reddb-io/cli": patch
---

The Kubernetes example manifests and the Compose cluster example now start on official release images. The primary-replica example now replicates, with a separate replication user for each replica, and the Compose cluster members now share data. The standalone, serverless, and primary-replica examples need a new `vault-passphrase` key in the `reddb-auth` Secret. The Compose cluster now needs `REDDB_SUPERVISOR_SHARED_SECRET` to be set.
