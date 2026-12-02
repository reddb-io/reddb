# KV counter read-modify-write comparison

## Arithmetic and publication

| Operation | pgrust 0.4-beta | RedDB |
| --- | --- | --- |
| Add or subtract | `int8inc` and `int8dec` take a 64-bit value by value and check overflow for a step of one. The `bigint` operators use `int8pl` and `int8mi` for variable steps. | `INCR` and `DECR` share checked addition of a signed step. Missing keys start at zero. The RQL parser now preserves an integer step as `i64`. Fractional steps retain the existing rounding rule. |
| Concurrent mutation | For an upsert, a unique index identifies the conflicting row. The executor locks that tuple and, at READ COMMITTED, retries on concurrent update or delete before applying the expression. | The KV path holds the key's RMW lock across its authorized read, metadata carry and write. Ordinary durable KV uses a WAL-backed replacement. Versioned KV uses its existing snapshot, publication fence and history rules. |
| Data needed for the write | The conflict arm evaluates its expressions using the locked tuple. | For a selected counter, the new path uses its RID to read the previous metadata at most once in the carry step. Resident tags still come from the tag index. Backed or versioned tags come from stored metadata under the publication fence. The ordinary write returns only the new RID to the counter. |

[Integer functions](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/utils/adt/int8/src/lib.rs#L320-L338) · [Signed arithmetic](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/utils/adt/int8/src/lib.rs#L205-L222) · [Conflict locking](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/gravity/hosts/src/ops/modifytable/write.rs#L1284-L1322)

The code links above pin upstream source revision `df8a9bb4`. The pgrust public image reported `PostgreSQL 18.6 (pgrust 0.4-beta, build 20911cc)`. Eight independent sessions issued 30 autocommit upserts each on a single BIGINT counter, starting from a missing row. All integers from 1 to 240 and from −1 to −240 were returned exactly once in their respective runs. Positive and negative steps of 9,007,199,254,740,993 were exact. Both signed overflow checks raised an error. In separate guarded updates (`WHERE stock > 0` or `WHERE used < 100`), the engine accepted exactly 100 of 240 requests in each case and the counter stopped at the bound. The RedDB commands in this comparison return the signed counter value on every successful update.

## Before and after on RedDB

Both Windows x64 binaries were built from RedDB 1.45.0 (`61e6f5cc1`) with the same `release-fast` profile, two Cargo jobs, and incremental compilation disabled. The after binary includes this patch. Runs alternated which revision went first on the same desktop (AMD Ryzen 5 3600). The native test used 12 paired rounds and HTTP used six. Tables give the median throughput and the median of per-run nearest-rank p99 latencies for each case. All per-run values are available in the [raw samples](../../bench/results/kv-counter-rmw-2026-12-01.jsonl).

### Native engine in RAM

Each case used 2,300 updates, a fresh `memory_only` runtime, pre-created tagged counters and a ten-minute TTL. Threads called the engine directly through `KvAtomicOps`. Every returned value was checked against the expected contiguous sequence per key. This exercised 276,000 writes per revision. To run one round, use `cargo run --locked --profile release-fast -j 2 --example kv_counter_bench`. The benchmark-only revision `95282fddc` includes the same runner on the baseline engine.

| Command | Workers | Keys | TTL | Before, ops/s | After, ops/s | Change | Before p99, µs | After p99, µs |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| INCR | 1 | 1 | carry | 24,861.5 | 26,093.2 | +5.0% | 91.2 | 83.8 |
| DECR | 1 | 1 | carry | 26,990.2 | 29,124.4 | +7.9% | 69.5 | 69.5 |
| INCR | 8 | 1 | carry | 20,379.3 | 23,762.1 | +16.6% | 6,944.0 | 6,413.8 |
| DECR | 8 | 1 | carry | 19,213.7 | 23,263.2 | +21.1% | 6,903.2 | 6,395.2 |
| INCR | 8 | 8 | carry | 16,657.9 | 17,604.4 | +5.7% | 1,823.3 | 1,401.3 |
| DECR | 8 | 8 | carry | 17,639.7 | 17,833.8 | +1.1% | 1,461.7 | 1,382.2 |
| INCR | 32 | 1 | refresh | 19,378.4 | 23,136.1 | +19.4% | 26,661.8 | 24,772.7 |
| DECR | 32 | 1 | refresh | 22,510.0 | 22,770.2 | +1.2% | 26,274.0 | 26,044.0 |
| INCR | 32 | 32 | refresh | 18,383.9 | 19,747.8 | +7.4% | 5,718.5 | 4,606.1 |
| DECR | 32 | 32 | refresh | 21,062.4 | 20,405.7 | -3.1% | 4,450.5 | 4,579.1 |

On one shared counter with eight workers, INCR throughput was higher in 9 of 12 pairs and DECR in 8 of 12. Their p99 latencies improved in 9 and 10 pairs respectively. With 32 workers on independent keys, DECR throughput was lower in 9 of the 12 pairs.

### File-backed HTTP with synchronous durability

Eight HTTP connections sent 256 updates per case over loopback to an isolated database in each run. Each key started at zero with a ten-minute TTL. The carry cases seeded a tag and omitted EXPIRE on each update. The refresh cases used an untagged hot key and supplied EXPIRE on every update. The run started timing when all eight connections had warmed up and reached the barrier. After each run, the server process was killed, restarted and checked against the last acknowledged value and tags on all 20 timed keys. This exercised a further 9,216 timed writes per revision. To reproduce one round, build the `red` binary with the same profile, then run `python bench/kv/counter_rmw.py target/release-fast/red` (use `red.exe` on Windows). Add `--legacy-step` for the baseline engine.

| Command | Workers | Keys | TTL | Before, ops/s | After, ops/s | Change | Before p99, ms | After p99, ms |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| INCR | 8 | 1 | refresh | 36.7 | 25.7 | -29.9% | 469.3 | 1,491.7 |
| INCR | 8 | 1 | carry | 33.3 | 33.8 | +1.4% | 2,445.6 | 991.8 |
| DECR | 8 | 1 | carry | 28.7 | 30.1 | +5.0% | 885.0 | 1,477.3 |
| DECR | 8 | 1 | refresh | 44.0 | 13.9 | -68.5% | 363.2 | 5,239.1 |
| INCR | 8 | 8 | carry | 128.4 | 126.9 | -1.2% | 294.0 | 420.0 |
| DECR | 8 | 8 | carry | 126.8 | 112.5 | -11.3% | 452.4 | 685.6 |

The baseline hot-key INCR with carried TTL alone ranged from 6.1 to 60.0 ops/s across the six rounds. A throughput increase for synchronous durable clients could not be established. For an untagged key refreshing its TTL on every DECR, the candidate had lower throughput in all six pairs and worse p99 in five. The per-round nearest-rank p99 uses 256 measured requests per case.

## Verification

The released engine rounded the RQL integer literal `9007199254740993` to `9007199254740992` before applying either sign. The updated engine returns ±9,007,199,254,740,993 and preserves each value through restart. Both revisions rejected an increment of `i64::MAX` and a decrement of `i64::MIN` and retained the counter on error. The short-lived counter expired after restart and the next increment returned 1.

The allocator probe isolated the metadata carry for one tagged key with a 60-second TTL. The previous path made 14 allocations totaling 791 bytes. Reusing the selected RID made 11 totaling 475 bytes (40% fewer bytes allocated for this step). Peak live bytes in the probe fell from 761 to 460. A separate versioned test verified the current tags and TTL after eviction of the resident tag entry and after an explicit TTL change.

A separate check seeded and checkpointed 32 tagged keys in bounded-disk mode, restarted the engine, applied alternating increments and decrements, killed the process and verified their values and tags after reopening.
