# KV counter arithmetic, throughput and recovery

RedDB now preserves exact 64-bit integer steps in `KV INCR` and `KV DECR`. For ordinary, unversioned in-memory KV, the executor also reuses the row ID returned by its authorized read. File-backed KV, versioned collections, and keys without a selected row follow the existing storage path. The wider prototype was narrowed after its durable benchmarks.

## How pgrust and RedDB update a counter

| Step | pgrust | RedDB |
| --- | --- | --- |
| Arithmetic | Rust functions `int8inc` and `int8dec` check for overflow on steps of one. SQL bigint addition and subtraction use `int8pl` and `int8mi` for arbitrary steps. | Both KV commands apply checked addition to an `i64` with a signed step. Missing keys start at zero. Fractional RQL steps retain the previous rounding behavior. |
| Competing writers | In a SQL upsert, the unique index identifies the conflict. The executor locks the matching tuple and at READ COMMITTED can retry after another transaction updates or deletes it. The expression evaluates against the current locked tuple. | The engine holds the lock for the collection/key pair across its read, arithmetic and publication. Ordinary durable autocommit uses a WAL-backed replacement. Versioned KV uses its existing snapshot and publication rules. |
| Data fetched | The conflict arm uses the tuple already selected for the update. | On a resident hit, the new path obtains tags from the resident index, reads a carried TTL by the selected RID when needed, and takes the RID directly from the write. This saves a repeated key lookup and loading the newly written entity. |

[Integer functions](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/utils/adt/int8/src/lib.rs#L320-L338) · [Signed arithmetic](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/utils/adt/int8/src/lib.rs#L205-L222) · [Concurrent conflict handling](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/gravity/hosts/src/ops/modifytable/write.rs#L1284-L1322)

The source links pin upstream revision `df8a9bb4`. The public image tested identified itself as pgrust 0.4-beta build `20911cc` (PostgreSQL 18.6). Eight sessions issued 30 autocommit SQL upserts each against an initially absent key. The 240 returned values for each sign formed the expected gap-free sequence. Both signs of 9,007,199,254,740,993 were exact and both bigint overflows raised errors. With conditional updates (`WHERE n > 0` for stock, `WHERE n < 100` for quota), exactly 100 of 240 attempts succeeded per case. Performance measurements below compare two RedDB binaries on Windows.

## Final implementation versus RedDB 1.45.0

Builds used the same Ryzen 5 3600 desktop, Rust 1.100.0, the `release-fast` profile with incremental compilation disabled and two Cargo jobs. In each pair the revisions ran sequentially, reversing the order in the next pair. Reported throughput and p99 are medians of per-run measurements for each revision. Each run computes nearest-rank p99 from individual completed requests. The [raw results](../../../bench/results/kv-counter-rmw-2026-12-01.jsonl) record the final comparison under `study=resident-only` and the earlier experiments under `study=all-storage-prototype`.

### Native engine in RAM

Twelve paired rounds used 2,300 updates per case and 276,000 per revision. Each case seeded tagged counters with a ten-minute TTL in a fresh `memory_only` runtime, opened all worker threads and timed calls to the existing KV engine interface. Carry cases omitted the TTL on updates. Refresh cases supplied the full duration on every update. Every returned value was checked against the expected contiguous sequence per key.

| Command | Workers | Keys | TTL | Before, ops/s | After, ops/s | Change | Before p99, µs | After p99, µs |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| INCR | 1 | 1 | carry | 34,575.0 | 40,774.0 | +17.9% | 54.3 | 47.3 |
| DECR | 1 | 1 | carry | 37,657.7 | 41,533.0 | +10.3% | 48.0 | 44.2 |
| INCR | 8 | 1 | carry | 29,001.7 | 32,388.3 | +11.7% | 6,066.3 | 5,497.4 |
| DECR | 8 | 1 | carry | 29,704.8 | 31,919.5 | +7.5% | 5,827.2 | 5,539.2 |
| INCR | 8 | 8 | carry | 23,308.2 | 23,792.3 | +2.1% | 863.6 | 883.5 |
| DECR | 8 | 8 | carry | 23,564.4 | 23,947.5 | +1.6% | 865.0 | 856.1 |
| INCR | 32 | 1 | refresh | 29,177.1 | 30,164.7 | +3.4% | 22,511.1 | 21,239.8 |
| DECR | 32 | 1 | refresh | 29,420.3 | 30,195.5 | +2.6% | 21,195.2 | 21,829.7 |
| INCR | 32 | 32 | refresh | 22,832.6 | 23,356.5 | +2.3% | 3,976.2 | 3,882.7 |
| DECR | 32 | 32 | refresh | 22,901.2 | 23,539.3 | +2.8% | 3,859.4 | 3,920.5 |

With eight workers on a shared key, throughput improved in 10 of 12 pairs for INCR and 8 of 12 for DECR. Across all ten native scenarios, median throughput increased by 1.6% to 17.9%. Some p99 values still rose, including DECR with 32 workers refreshing a single TTL. The resident metadata probe went from 14 allocations (791 bytes) to 11 allocations (475 bytes), a 39.9% reduction in bytes allocated in this step. Peak live bytes in the probe went from 761 to 445.

### HTTP and synchronous WAL

Six paired rounds used eight warmed loopback connections to a fresh file per process and 256 requests per case, totaling 9,216 timed updates per revision. Carry cases used tagged counters. Refresh cases used an untagged hot key. Seeding, startup and recovery ran outside the timed interval.

| Command | Workers | Keys | TTL | Before, ops/s | After, ops/s | Change | Before p99, ms | After p99, ms |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| INCR | 8 | 1 | carry | 58.0 | 59.3 | +2.3% | 203.9 | 262.2 |
| DECR | 8 | 1 | carry | 57.5 | 59.4 | +3.3% | 219.5 | 233.3 |
| INCR | 8 | 1 | refresh | 53.1 | 50.6 | -4.6% | 276.9 | 280.5 |
| DECR | 8 | 1 | refresh | 58.3 | 57.4 | -1.5% | 214.2 | 303.2 |
| INCR | 8 | 8 | carry | 242.8 | 272.6 | +12.3% | 192.8 | 167.6 |
| DECR | 8 | 8 | carry | 223.9 | 218.7 | -2.3% | 211.2 | 231.7 |

With synchronous WAL, hot-key throughput with an explicit TTL changed by −4.6% for INCR and −1.5% for DECR. The latter was faster in three of six pairs. Its median p99 rose from 214.2 to 303.2 ms. The file-backed path in the final implementation carries the previous metadata and uses the ordinary full-row write result as in 1.45.0. These runs do not establish a durable speedup.

### Recovery and correctness

After each durable run the harness killed the server, reopened its file and verified the last acknowledged values and tags on all 20 measured keys. A short-lived counter expired after restart and the next increment returned 1. Overflow at both signed bounds left the stored value intact. The original parser rounded `BY 9007199254740993` to 9007199254740992. The final implementation returned and recovered the exact positive and negative values. A separate bounded-disk test checkpointed 32 tagged keys, reopened the file, updated those cold keys with alternating signs, forcibly terminated the server again and verified all 32 values and their tags.

## Why the optimization is limited to resident KV

The initial prototype reused row IDs for durable KV as well. Its first six synchronous HTTP pairs put the largest throughput loss on DECR with an explicit TTL, from 44.0 to 13.9 ops/s (−68.5%). It lost in all six pairs. Throughput on the baseline for hot INCR with a carried TTL ranged from 6.1 to 60.0 ops/s across those rounds.

To separate host variability from a repeatable slowdown, two further comparisons ran both binaries under the same name, in separate directories, with eight clients and a single untagged key refreshing its TTL. The warm test kept both servers open and alternated 12 paired blocks of 128 requests per sign. The fresh test repeated four full pairs of the six-case matrix. Each binary ran first equally often. Each run verified the returned values and recovery after forced termination.

| Prototype test | Command | Before, ops/s | Prototype, ops/s | Change | Before p99, ms | Prototype p99, ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Warm blocks | INCR | 59.8 | 59.7 | −0.1% | 181.3 | 174.9 |
| Warm blocks | DECR | 60.4 | 59.4 | −1.7% | 189.2 | 198.1 |
| Fresh files | INCR | 59.3 | 53.8 | −9.3% | 206.8 | 255.5 |
| Fresh files | DECR | 59.1 | 53.3 | −9.9% | 230.7 | 243.4 |

Warm blocks recorded the same median number of process writes (264) and written bytes (618,344) per block for both binaries and signs. These Windows counters include preparation and non-WAL I/O. Fresh-file DECR throughput was lower in all four additional pairs. This motivated retaining the released file-backed metadata and write path.

## Reproduction

Build each revision separately using `cargo build --locked --profile release-fast -j 2 --bin red --example kv_counter_bench`. The benchmark-only revision `95282fddc` contains the native runner paired with the 1.45.0 engine. Run the resulting `kv_counter_bench` executable for one native round. For one durable round, use `python bench/kv/counter_rmw.py target/release-fast/red` from this revision and supply the path to the binary under test (`red.exe` on Windows). Add `--legacy-step` for the baseline. The durable runner creates and terminates its own local server in a temporary directory.
