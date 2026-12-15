---
"@reddb-io/cli": patch
---

Keep interrupted range snapshots fenced across restarts. Withhold promotion and backfill from incomplete cluster mirrors, route reads to healthy owners, and return a retryable error for unavailable local reads during recovery.

Preserve explicit `ON CONFLICT (shard_key) DO NOTHING` on literal multi-range inserts. In managed clusters, check owners before dispatch and retry transient failures of these keyed fragments within the admission budget. Reconfirm existing rows with the requested mirror policy. A retry can fill a partial batch and will leave existing values intact. Ordinary inserts can still have an unknown outcome if a connection fails after dispatch.
