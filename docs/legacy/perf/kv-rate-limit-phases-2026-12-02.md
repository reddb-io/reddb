# Where a durable KV increment spends its time

The [original comparison](kv-rate-limit-46k-2026-12-02.md) measured the client-visible p99. This follow-up measures the admission queue, key lock, publication lock, embedded WAL append and both sync calls on the same RedDB request. Each increment refreshes a 120-second TTL. The client allows the first 100 requests per token per UTC minute. Each full run sends 46,000 attempts over the public SDK with 32 clients and one outstanding call each.

## Latency by stage

| Tokens | Matched requests | Client ms | Admission queue ms | Key lock ms | Publication lock ms | WAL frame sync ms | Superblock sync ms | Remaining ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | all-attempt p99 request | 5,971.30 | 5,735.23 | 147.75 | 0.00 | 26.47 | 58.65 | 3.20 |
| 1 | slowest successful 1% mean | 8,152.91 | 7,437.30 | 425.38 | 0.00 | 66.38 | 139.06 | 84.79 |
| 256 | all-attempt p99 request | 1,130.14 | 1,106.62 | 0.00 | 0.00 | 1.85 | 13.88 | 7.78 |
| 256 | slowest successful 1% mean | 3,609.74 | 3,269.85 | 0.00 | 4.85 | 36.60 | 75.31 | 223.12 |

The p99 row shows the actual request at the nearest-rank 99th percentile of **all** attempts, including HTTP errors in the ranking. Both selected requests returned success and have complete traces. The slowest 1% row averages the phases of the slowest 1% of successful requests. The columns are exclusive. The publication-lock column times acquisition at `write_keyed_row`. The remaining time covers routing, scheduling, client and network time, counter reads (including their own visibility checks), staging, and WAL work outside the two sync calls. The result file breaks out those residuals.

## Durable publications

| Tokens | Engine | Attempts/s | Client p99 ms | HTTP errors | Sync calls | Decisions per sync | Mean ms per sync |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | RedDB | 47.1 | 5,971.30 | 31 | 91,938 | 0.50 | 9.905 |
| 1 | Redis | 5,388.3 | 26.66 | 0 | 1,468 | 31.34 | 5.451 |
| 256 | RedDB | 126.0 | 1,130.14 | 0 | 92,000 | 0.50 | 3.795 |
| 256 | Redis | 7,088.2 | 11.35 | 0 | 1,470 | 31.29 | 4.098 |

RedDB counts file syncs matched to successful increment responses at the embedded append sites. Syncs on requests with unknown write outcomes are outside those counts. The Redis benchmark records completed process-wide `fsync` and `fdatasync` calls between the end of warm-up and the last reply. The reported sync duration is per physical call. A call may cover many clients.

The full hot-token RedDB run returned 1,700 admissions, 44,269 quota rejections and 31 HTTP 503s. Of these errors, 28 occurred waiting for an execution slot and three reached their deadline during execution. The client issued no retries. With 256 tokens, RedDB completed all 46,000 calls across multiple UTC minutes without a 503. Both Redis cases completed without errors.

## How the implementations differ

**Admission.** The RedDB HTTP edge reserves one of the four execution slots for latency-sensitive scalar queries. Up to three KV writes can execute at once with the benchmark configuration. The admission timer starts before acquiring the bulk permit. [Admission semaphore](https://github.com/reddb-io/reddb/blob/v1.46.0/crates/reddb-server/src/transport/execution_admission.rs#L68-L78) / [HTTP classification](https://github.com/reddb-io/reddb/blob/v1.46.0/crates/reddb-server/src/server/routing.rs#L317-L325)

**Counter and expiry.** RedDB locks the collection/key, reads its value, adds with checked i64 arithmetic and writes a replacement with the TTL and carried tags. The lock remains held through publication. Redis looks up the key once for INCR and checks for overflow. It can update a uniquely owned integer-encoded object in place. Otherwise it reuses the dictionary link to replace or add the value. PEXPIRE performs its own lookup, sets the expiry and propagates an absolute expiration time. The benchmark runs INCR and PEXPIRE in one Lua invocation. [RedDB INCR](https://github.com/reddb-io/reddb/blob/v1.46.0/crates/reddb-server/src/runtime/impl_kv.rs#L710-L841) / [Redis INCR](https://github.com/redis/redis/blob/60ba86f3c8b4e1ec96451171753a0a38e5c45a0c/src/t_string.c#L794-L836) / [Redis expiry](https://github.com/redis/redis/blob/60ba86f3c8b4e1ec96451171753a0a38e5c45a0c/src/expire.c#L756-L858)

**Durable acknowledgement.** On the measured embedded path, RedDB Strict holds the publication lock while appending and synchronizing WAL frames and then writing and synchronizing the alternate superblock that publishes their boundary. Strict selects a maximum batch size of one. Redis accumulates commands in its AOF buffer. With `appendfsync always`, its event loop flushes that buffer before sending pending replies. This lets multiple operations, even on the same key, share a sync while retaining execution order. [RedDB keyed publication](https://github.com/reddb-io/reddb/blob/v1.46.0/crates/reddb-server/src/storage/unified/store/keyed_write.rs#L106-L162) / [RedDB group options](https://github.com/reddb-io/reddb/blob/v1.46.0/crates/reddb-server/src/storage/unified/store/commit.rs#L2402-L2421) / [RedDB WAL publication](https://github.com/reddb-io/reddb/blob/v1.46.0/crates/reddb-file/src/embedded.rs#L1258-L1280) / [Redis AOF sync](https://github.com/redis/redis/blob/60ba86f3c8b4e1ec96451171753a0a38e5c45a0c/src/aof.c#L1325-L1348) / [Redis reply ordering](https://github.com/redis/redis/blob/60ba86f3c8b4e1ec96451171753a0a38e5c45a0c/src/server.c#L1894-L1942)

## Moving the admission limit

A short sensitivity check kept server CPU, runtime workers and Strict durability fixed. Only the HTTP execution-slot limit changed. Four fresh runs each sent 2,300 increments to one token in a fixed logical minute, alternating the order between pairs. All four admitted exactly 100. The table shows averages for the 23 slowest requests per run alongside throughput and the end-to-end p99.

| Run | Slots | Decisions/s | p99 ms | Tail admission queue ms | Tail key-lock wait ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 4 | 182.8 | 274.23 | 256.31 | 14.99 |
| 2 | 32 | 125.9 | 604.16 | 19.44 | 580.95 |
| 3 | 32 | 59.9 | 6,732.29 | 122.08 | 8,535.86 |
| 4 | 4 | 79.0 | 1,191.70 | 1,266.65 | 141.92 |

Increasing the admission slots moved the longest waits from the HTTP semaphore to the shared key in both 32-slot runs. Throughput was lower in both paired comparisons. The host produced substantial latency variation, so these four runs establish the movement of the wait more clearly than its precise cost.

The next experiment is to queue ordered KV increments and let several share one durable publication. On a hot key each caller still needs its own resulting count and expiry semantics. The group must respect intervening reads and writes, return successes only after the WAL and superblock are durable, and recover the confirmed values after a forced stop. These measurements establish an opportunity. A speedup requires testing that implementation.

## Controls and reproduction

The short controls used the official v1.46.0 image and the instrumented v1.46.0 build in reverse order across shapes, 4,600 live-clock decisions per case. Different compiler versions, host timing and a single observation per cell limit the interpretation of differences. These controls do not quantify instrumentation overhead. The original 958 ms p99 is historical. Only the fresh instrumented runs provide correlated spans.

| Tokens | Image | Decisions/s | p99 ms |
| ---: | --- | ---: | ---: |
| 1 | Published | 135.8 | 1,063.82 |
| 1 | Instrumented | 182.8 | 368.31 |
| 256 | Published | 202.8 | 360.78 |
| 256 | Instrumented | 195.8 | 261.42 |

During setup the first one-token instrumented control stopped because the profiler associated a periodic SDK topology lookup with a KV response. The corrected probe selects the counter query response. The full SDK time still includes topology work when it occurs. All reported measurements passed sequence and quota validation.

Two full-size one-token RedDB attempts stopped at HTTP 503. The server reported a 30-second deadline, three active handlers and 30 queued. The second attempt captured 11,712 completed increments before the first error. Its matched partial trace averaged 768.4 ms per completed request, including 689.1 ms for admission. The handler deadline includes elapsed queue time and its execution-stage label says where the deadline expired. Neither attempt yielded a complete-run p99. Both are recorded alongside the completed runs. [Deadline handling](https://github.com/reddb-io/reddb/blob/v1.46.0/crates/reddb-server/src/server/axum_edge.rs#L487-L513)

Use the [original client, images, server flags and resource limits](kv-rate-limit-46k-2026-12-02.md#systems-and-load-generator). In a disposable checkout of v1.46.0 apply the [benchmark patch](../../../bench/kv/phases/reddb-v1.46.0.patch) with `git apply`. Build with `cargo build --locked --release --bin red -j 2` and use that binary in the release runtime image. This build used Rust 1.95.0 on Debian bookworm with incremental compilation disabled. The patch adds timing headers exclusively to the private benchmark binary.

For Redis the [Linux x86-64 probe](../../../bench/kv/phases/sync-count.c) records sync calls and forwards them to the kernel. Build it with `cc -O2 -shared -fPIC sync-count.c -o sync-count.so`. In the disposable Redis container, set `LD_PRELOAD` to the mounted library. Set `KV_BENCH_SYNC_COUNTER` in client and server to a shared, writable, zero-initialized 24-byte file on an isolated volume. Start a fresh server for each case.

Place the [client profiler](../../../bench/kv/phases/profile.mjs) under `phases/` next to the load generator. The client writes RedDB's matched request samples to a compressed CSV and Redis's sync counters to JSON.

```sh
KV_BENCH_PROFILE=red-hot.csv.gz node rate-limit.mjs reddb http://reddb:5000 load 1 46000 1
python phases/summarize.py red-hot.csv.gz
KV_BENCH_PROFILE=redis-hot.json node rate-limit.mjs redis redis://redis:6379 load 1 46000 1
```

Use 256 for the round-robin case. To observe all 46,000 attempts through HTTP 503s as in the full instrumented RedDB runs, also set `KV_BENCH_OBSERVE_503=1`. The client records the failed call's latency and never retries its increment. Each token-minute without errors must have an exact counter sequence and admission count. For token-minutes with a 503, confirmed values must be unique, gaps must be explainable by unconfirmed writes, and confirmed admissions must stay within the quota. The all-attempt p99 includes 503s. Server phase timings cover successful replies. [Machine-readable timings, counts and checks](../../../bench/results/kv-rate-limit-phases-2026-12-02.jsonl)
