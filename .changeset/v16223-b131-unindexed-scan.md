---
"@reddb-io/cli": patch
---

Set `REDDB_EXPERIMENTAL_UNIVERSAL_SCAN_ONCE=1` before startup to avoid repeating unindexed cross-collection scans during concurrent writes. This experiment is off by default because sustained reads can increase write latency. Indexed reads retain their retry checks.
