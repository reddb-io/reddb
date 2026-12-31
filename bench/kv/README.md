# KV benchmark suite

The [fixed-window rate limiter comparison](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/perf/kv-rate-limit-46k-2026-12-02.md)
measures RedDB and Redis with 46,000 requests across 256 tokens and one shared token.
The [latency profile](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/perf/kv-rate-limit-phases-2026-12-02.md) matches each
increment to HTTP admission, key-lock and WAL timings and counts Redis AOF syncs.
The [durable counter experiment](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/perf/kv-durability-modes-2026-12-02.md)
compares strict and grouped WAL, ordered increments on a hot key, and crash recovery.
The [native per-key queue comparison](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/perf/kv-native-key-queue-2026-12-02.md)
adds a single-client control and compares RedDB before and after the Rust change with durable Redis.

For signed counters, see the [INCR and DECR comparison](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/perf/kv-counter-rmw-2026-12-01.md)
and its [native Rust benchmark](../../examples/kv_counter_bench.rs).

The [SDK counter benchmark](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/perf/sdk-kv-incr-2026-12-01.md) compares
`kv.incr` with direct `KV INCR` over stdio and HTTP, including per-user and
shared counters with TTL.

For durable KV pipelines and complete queue cycles against Redis, RabbitMQ and
Kafka, see [BATCHING.md](BATCHING.md). That matrix includes process-crash checks.

For verified comparative diagnostics, use [COMPARE.md](COMPARE.md). The legacy
runner below remains a historical regression fixture: it opens new HTTP
connections while reusing RESP connections and does not validate returned values.
Its cross-engine ratios cannot establish comparative performance.

This suite pins the normal-KV operational benchmark contract from issue #253.
It compares RedDB and Redis on the same `PUT`/`GET`/`INCR` workload and measures
RedDB `WATCH` delivery lag.

## Prerequisites

- a RedDB server listening at `REDDB_URL` (default `http://127.0.0.1:5000`)
- a local Redis server at `REDIS_HOST:REDIS_PORT` (default `127.0.0.1:6379`)
- Python 3.10+

The benchmark intentionally excludes Config and Vault; it uses only a normal KV
collection named `kv_bench`.

## Run

```bash
bench/kv/run.sh
```

Useful knobs:

```bash
KV_BENCH_OPS=10000 \
KV_BENCH_WATCH_EVENTS=100000 \
REDDB_URL=http://127.0.0.1:5000 \
REDIS_HOST=127.0.0.1 \
REDIS_PORT=6379 \
bench/kv/run.sh
```

A single run writes to `bench/results/kv-latest.json` unless you set `KV_BENCH_OUT`.
Git ignores the default output.

## Regression gate

With Docker running and port 5000 free, run `make bench-kv` from the repository root.
The gate starts Redis and takes three samples against fresh RedDB files. It keeps the
raw results under `target/`, aggregates the samples with `aggregate.py` and compares
the aggregate with `bench/results/kv-release-baseline.json`.

The default gate compares per-sample RedDB/Redis ratios and fails when median
normalized p99 regresses by more than 20%, normalized throughput regresses by
more than 20%, or either ratio has a coefficient of variation above 0.50. The
same-run Redis reference controls for shared-runner contention; it is not a
claim of cross-engine parity. Override the thresholds with
`KV_BENCH_P99_REGRESSION_THRESHOLD`,
`KV_BENCH_THROUGHPUT_REGRESSION_THRESHOLD`, and
`KV_BENCH_NORMALIZED_CV_MAX`.

Every WATCH sample must receive at least one change event per requested write
with zero drops. An update can legitimately emit both delete and update events
for its version transition. The median `watch_delivery_lag.p99_ms` must stay below
`KV_BENCH_WATCH_P99_TARGET_MS` (default `10`).
