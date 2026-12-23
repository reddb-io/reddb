---
"@reddb-io/cli": patch
---

With a file store (`RED_BACKEND=fs` or `nfs`) and an absolute path, the writer lease is now in the folder of the remote database file, for example `/mnt/shared/clusters/dev/leases/`. Before, each server looked for it below its own start folder, so two servers with `RED_LEASE_REQUIRED=true` could both accept writes. **Before you start the first of these servers with this version, stop all servers that share its store,** because an older version doesn't see the new lease. This is only for servers that use the lease with such a store. The place of the lease doesn't change for S3, for the other remote stores or for a relative path.

`POST /admin/failover/promote` now also uses `RED_LEASE_PREFIX`; before, it always used `leases/`. With `RED_LEASE_REQUIRED=true`, the promoted server also renews its lease. Before, the lease ended after 60 seconds unless you restarted the server. A replica can now start with `RED_LEASE_REQUIRED=true`: it leaves the lease to its primary and takes it when it is promoted.
