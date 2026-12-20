---
"@reddb-io/cli": patch
---

Fix small-capacity `PageCache` sharding (`capacity` in `1..=7`): choose the largest power-of-two divisor of normalized capacity (`1 << cap.trailing_zeros()`, with `0 -> 1` normalization) instead of clamping a power-of-two shard count to non-power-of-two capacities (`3, 5, 6, 7`), eliminating unreachable shards and spurious evictions on contiguous windows while keeping `>= 8` sharding unchanged.
