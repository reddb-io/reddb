# Atomic KV increments with TTL in the JavaScript SDK

The SDK helper and its direct RQL control each issued one atomic increment and returned the updated count. The benchmark used the released RedDB 1.45.0 Windows x64 binary. The embedded test used the SDK's stdio transport with an explicit binary. The remote test used the HTTP client over loopback. Each transport used its own fresh file-backed database on the same desktop, with synchronous durability requested.

## Embedded SDK over stdio

| In flight | Users | Direct RQL ops/s | Helper ops/s | Helper change | RQL p99 (ms), runs 1 / 2 | Helper p99 (ms), runs 1 / 2 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | one | 49.3 | 55.0 | +11.6% | 204.9 / 44.9 | 52.7 / 56.7 |
| 8 | one | 59.2 | 55.7 | -6.0% | 190.5 / 216.2 | 357.2 / 330.2 |
| 8 | 8 | 56.4 | 40.7 | -27.9% | 207.8 / 231.5 | 215.3 / 741.3 |
| 32 | one | 56.1 | 57.4 | +2.4% | 720.2 / 1193.4 | 639.7 / 706.9 |
| 32 | 32 | 36.7 | 60.3 | +64.2% | 613.6 / 16441.0 | 675.3 / 731.8 |

## Remote client over HTTP

| In flight | Users | Direct RQL ops/s | Helper ops/s | Helper change | RQL p99 (ms), runs 1 / 2 | Helper p99 (ms), runs 1 / 2 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | one | 44.2 | 54.5 | +23.3% | 196.2 / 71.5 | 65.2 / 60.5 |
| 8 | one | 56.5 | 55.7 | -1.3% | 263.3 / 241.8 | 298.1 / 216.0 |
| 8 | 8 | 241.0 | 262.5 | +9.0% | 170.8 / 185.5 | 193.1 / 176.4 |
| 32 | one | 56.9 | 57.3 | +0.7% | 813.1 / 692.9 | 632.1 / 670.5 |
| 32 | 32 | 298.0 | 350.2 | +17.5% | 390.6 / 365.8 | 272.7 / 294.4 |

## Interpreting the numbers

With 32 calls in flight, the HTTP helper processed 350.2 increments/s for 32 users and 57.3 increments/s for one user (6.1×). The equivalent direct queries showed the same direction, at 298.0 and 56.9 increments/s. Over stdio the helper reached 60.3 and 57.4 increments/s respectively. The second direct stdio run for 32 users had a 16.4-second p99, which drove the large difference in combined throughput for that row. Two rounds give limited precision for estimating overhead from the JavaScript helper itself.

Each row has two runs of 1,150 increments per arm in reverse order (direct/helper, then helper/direct). Ops/s divides the combined count by the combined elapsed time. Each p99 is the nearest-rank latency of individual calls within that run, measured around the awaited JavaScript call. A single SDK handle had 1, 8 or 32 outstanding calls. The stdio handle shared one child process, while HTTP used Node's connection pool. These are single-host observations.

The simulated minute stays fixed within a run. Keys include a fresh run prefix, a user identifier and the minute. Every call supplies a two-minute TTL. The hot case sends all calls to one key. The independent case gives each lane a separate key. Warmup calls use other keys. The runner verifies each per-key sequence from 1 through its final count, including the number of decisions at or below the quota of 100. All 46,000 timed responses passed. There are 23,000 per transport, including the control. The test measures the increment and its response. Expired keys are reclaimed separately in the background.

The host was a Windows 11 desktop with an AMD Ryzen 5 3600 (6 cores, 12 threads) and Node 26.13.1. The server reported about 15.6 GB available on the data volume during the HTTP run. A three-second process sampler saw no rustc process during the timed runs. [Individual samples](../../../bench/results/sdk-kv-incr-2026-12-01.jsonl)

In a separate HTTP test, the documented limiter admitted exactly 100 of 110 attempts with eight concurrent callers. Another user and the same user in a new minute each got a fresh allowance. A counter with a one-second TTL expired and restarted at 1, while a counter with a two-minute TTL continued to 2. [Rate limiter example](../getting-started/quickstart-key-value.md#limit-each-user-to-100-requests-per-minute)

## How pgrust increments a counter

The pgrust 0.4-beta image implements this operation with a SQL upsert. With a primary key on `(user_id, minute)`, the following statement returns the new count for each admitted request. Removing the `WHERE` condition makes it count every attempt.

```sql
INSERT INTO limits (user_id, minute, hits)
VALUES ($1, $2, 1)
ON CONFLICT (user_id, minute) DO UPDATE
SET hits = limits.hits + 1
WHERE limits.hits < 100
RETURNING hits;
```

Eight independent sessions each sent 30 autocommit statements to the same user and minute. The unconditional statement returned every integer from 1 to 240 exactly once. With the cap, 100 statements returned the integers from 1 to 100, 140 returned zero rows, and the stored count was 100. In each case the first request in the next minute returned 1. The image reported pgrust 0.4-beta build `20911cc`, PostgreSQL 18.6 compatible, with digest `sha256:62e3ab08273d85716b17cf594265077774ea017bf7ed1a541634be243bced6a0`. This was a functional concurrency check. The timings above compare the two RedDB client paths.

Under READ COMMITTED, the pgrust executor locks the conflicting tuple, retries the lookup on a concurrent update or delete, and evaluates the condition against the current row. Failing the condition skips the row update and yields an empty result. The SQL example requires separate cleanup of old windows. RedDB's KV primitive can increment and refresh the TTL in the same write. The documented RedDB example counts attempts past 100 as well. A conditional increment would be worth measuring on a hot key where most requests exceed the limit. [pgrust upsert implementation](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/gravity/lowerv4/src/ops/modifytable/onconflict.rs#L10-L23) · [Concurrent update and delete tests](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/regress/isolation-overlay/specs/epq-interplay-oc.spec#L25-L40)

pgrust also implements `nextval()` for SQL sequences, including caching a range per session. That interface allocates sequence values. The upsert is the one tested here for a quota keyed by user and minute. [Sequence implementation](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/commands/sequence/src/lib.rs#L1428-L1460)

## Reproduction

Use Node with the repository checked out and set `REDDB_DURABILITY=sync` and `REDDB_DURABILITY_MODE=sync`. For the embedded run, set `REDDB_BIN` to the release binary and `KV_BENCH_URI` to a fresh `file://` database path. For HTTP, start a dedicated file-backed server on loopback with `REDDB_HTTP_MAX_HANDLERS=96` and `REDDB_HTTP_MAX_INFLIGHT_PER_PRINCIPAL=64`, and set `KV_BENCH_URI` to its HTTP URL. Both transports use the same command.

```sh
node bench/kv/sdk-incr.mjs
```

The runner writes one JSON line per arm and round. `KV_BENCH_OPS` controls increments per arm per round, `KV_BENCH_ROUNDS` controls repetitions, and `KV_BENCH_CLIENTS` takes comma-separated concurrency levels. The recorded run used the defaults. [Benchmark source](../../../bench/kv/sdk-incr.mjs)
