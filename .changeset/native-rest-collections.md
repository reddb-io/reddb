---
"@reddb-io/cli": minor
---

Serve opt-in collection resources at `/rest/v1` under the caller’s native session, collection policies and tenant. Read-only credentials can list and traverse published resources.

Add opt-in caching of authorized table reads and publish tenant-scoped Blob Cache namespaces as keyed REST resources.

Allow public lead submissions when an administrator publishes the collection and grants the visitor an INSERT policy. RedDB derives the tenant from the open form and returns the same empty receipt for new and repeated submissions.
