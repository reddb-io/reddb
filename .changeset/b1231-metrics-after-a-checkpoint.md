---
"@reddb-io/cli": patch
---

After a checkpoint, metrics writes update the affected periods and series using saved points as well as recent ones. This also repairs duplicate rollups when their raw samples are still available. Retention removes expired samples from disk and keeps completed rollups, including when a late sample arrives for a retired period.

When a legacy summary lacks enough information to reconstruct its value, retention preserves the affected raw samples and reports an error. Other series can still expire.

Truncating a metrics collection starts a new set of summaries and write receipts. A reset that cannot fit its rollback data in memory is refused before deleting samples.

Upgrade replicas before the primary. Avoid truncating or recreating metrics collections while nodes run different versions. Older replicas cannot apply the new reset records, and an upgraded replica stops if an older primary sends an ambiguous reset. Check that replication has caught up before resuming these operations.
