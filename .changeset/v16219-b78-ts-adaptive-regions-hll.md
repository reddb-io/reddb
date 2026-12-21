---
"@reddb-io/cli": patch
---

Add opt-in TimeSeries adaptive moving-window regions (`B-78a`) and vectorized storage `HyperLogLog` merge + exact IEEE-754 bit-trick finalizer (`B-78b`):
- Default-off (`off` / `reference`), runtime-configurable (`shadow` / `opt_in` / `candidate`) 60-entry 1-minute moving-window rings with 3-of-8 recency-2 admission, bounded slot/byte LRU budgets, zero-write-overhead delta suffix-append & targeted destructive revision invalidation via `SegmentManager::checkpoint_mutations_since`, strict fail-closed fallbacks (TTL, active transactions, SSI, branches, policies/masking, non-integer/NULL inputs), and exact parity across `CREATE TIMESERIES`, `CREATE HYPERTABLE`, and mutable `CREATE TABLE`.
- Separate opt-in dense storage `HyperLogLog` window acceleration (`hll_enabled = true`, `hll_min_rows = 8192` sparse gate, never replacing exact `COUNT(DISTINCT)` or subtracting sketches), branchless byte-wise max zip merge, exact bit-trick `2^(-r)` finalizer across all 256 register values and precisions `p4..=p18`, SQL readback/control helpers (`TS_ADAPTIVE_STATS`, `TS_ADAPTIVE_RESET`, `TS_ADAPTIVE_WINDOW`, `TS_HLL_MERGE_EVAL`), and live `/metrics` export.
