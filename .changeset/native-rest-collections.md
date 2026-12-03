---
"@reddb-io/cli": minor
---

Serve opt-in collection resources at `/rest/v1` under the caller’s native session, collection policies and tenant. Read-only credentials can list and traverse published resources.

Add opt-in caching of authorized table reads and publish tenant-scoped Blob Cache namespaces as keyed REST resources.

Allow public lead submissions when an administrator publishes the collection and grants the visitor an INSERT policy. RedDB derives the tenant from the open form and returns the same empty receipt for new and repeated submissions.

Administrators can publish tables and manage visitor access with `red rest`. Table reads support cursor pagination and related resources through `include`. Publications also support document relationships, bounded time-series reads, keyed KV reads and tenant-scoped queue deliveries. Per-database configuration controls activation, page sizes, rate limits and read caching.

Persist row policies and browser sessions across cold starts. Revoking an active login also denies its next query on an open RedWire connection in another worker. Other logins by the same user keep their own sessions.

When upgrading from a release with memory-only SQL policy definitions, reapply the application's policy migration before publishing its collections. Sessions issued by a memory-only server require a fresh login.
