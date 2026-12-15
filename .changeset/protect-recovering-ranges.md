---
"@reddb-io/cli": patch
---

Keep interrupted range snapshots fenced across restarts. Withhold promotion and backfill from incomplete cluster mirrors, route reads to healthy owners, and return a retryable error for unavailable local reads during recovery.
