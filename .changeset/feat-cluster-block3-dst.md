---
"@reddb-io/cli": patch
---

Add 300-seed deterministic simulation testing (DST) suites in `reddb-cluster-sim` for cluster-wide HLC changefeeds (asymmetric partitions, online range splits, leader crash rehydration, pause/resume/cancel, and resolved-timestamp safety), mixed-version protocol rolling upgrades (`v3 -> v4`) and capability gating, and chaotic auto-split/merge keyspace tiling and hysteresis.
