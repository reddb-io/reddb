---
"@reddb-io/cli": patch
---

Prevent already-expired TTL rows from resurrecting inside open `BEGIN`/`REPEATABLE READ` snapshots after `sweep_individual_ttl_tick` unschedules the swept row (`B-95`) by tracking retained historical metadata expiries lock-free in `SegmentManager::has_any_metadata_expiry_versions()` (including across cold reopen) and gating all read, fast-path, KV list, and cluster direct-scan shortcuts on it without re-sweeping swept rows.
