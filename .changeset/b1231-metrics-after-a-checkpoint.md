---
"@reddb-io/cli": patch
---

After a checkpoint, metrics writes update the affected periods and series using saved points as well as recent ones. This also repairs duplicate rollups when their raw samples are still available. Retention removes expired samples from disk and keeps completed rollups, including when a late sample arrives for a retired period.

The replacement rows and the removals for one rollup tier now share a single write-ahead log batch. Range queries wait for a pending replacement to finish or roll back before reading that tier.
