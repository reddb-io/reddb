# Redis dashboard scrape contract

This fixture collects **upstream Redis** using the same Redis 7.4 line as the
[KV benchmark](../../.github/workflows/kv-bench.yml). RedDB serves native KV and
Blob Cache over its own APIs. The Redis migration guide describes their
[operation mapping](../../docs/legacy/guides/migrate-redis-to-blob-cache.md).
The native RedDB [/metrics route](../../crates/reddb-server/src/server/routes/metrics.route.rs)
uses the operator capability `ops:read:cluster`. Keep native RedDB dashboards
on the `reddb_*` families and use these `redis_*` families for Redis instances.

## Run locally

Run the fixture from the repository root.

```sh
docker compose -p reddb-redis-scrape -f testdata/compose/redis-scrape.yml up -d --wait
docker compose -p reddb-redis-scrape -f testdata/compose/redis-scrape.yml exec -T redis redis-cli SET scrape-demo value
docker compose -p reddb-redis-scrape -f testdata/compose/redis-scrape.yml exec -T redis redis-cli GET scrape-demo
docker compose -p reddb-redis-scrape -f testdata/compose/redis-scrape.yml exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
```

Open [local Prometheus](http://127.0.0.1:19090/graph). The exporter and Redis are
reachable only inside the Compose network. Prometheus binds to host loopback
and scrapes every five seconds. The fixture has no external telemetry
destination and starts with snapshot scheduling and AOF disabled.

Remove the fixture and its test data when finished.

```sh
docker compose -p reddb-redis-scrape -f testdata/compose/redis-scrape.yml down --volumes
```

## Dashboard series

The `redis_*` names below are from [redis_exporter v1.99.0](https://github.com/oliver006/redis_exporter/tree/v1.99.0).
Sources refer to sections of [Redis INFO](https://redis.io/docs/latest/commands/info/)
unless listed separately. Unsupported or unconfigured series are treated as
unavailable. A valid zero, such as `redis_aof_enabled=0` or zero connected replicas,
can describe an actual disabled or empty state.

| Signal | Source | Series | Type and unit |
| --- | --- | --- | --- |
| Availability and process start | Prometheus HTTP scrape, exporter Redis scrape, `server` uptime | `up`, `redis_up`, `redis_start_time_seconds` | Gauges, 0/1 or Unix seconds. Derive uptime as `time() - redis_start_time_seconds`. |
| Connections | `clients`, `stats` | `redis_connected_clients`, `redis_blocked_clients`, `redis_max_clients`, `redis_connections_received_total`, `redis_rejected_connections_total` | First three are gauges, last two are counters. Unit is clients or connections. |
| Commands | `commandstats`, `stats` | `redis_commands_total`, `redis_commands_failed_calls_total`, `redis_commands_rejected_calls_total`, `redis_commands_duration_seconds_total`, `redis_commands_processed_total` | Counters. Calls entering execution, errors during execution, rejections before execution, cumulative Redis-reported execution time in seconds, and instance-wide commands processed, respectively. |
| Server percentiles since start or reset | `latencystats` | `redis_latency_percentiles_usec{cmd,quantile}` | Summary quantile samples in microseconds. The exporter uses quantile label values `50.0`, `95.0` and `99.0` for p50, p95 and p99. |
| Server duration histogram | `LATENCY HISTOGRAM` (Redis 7+, with latency tracking) | Raw exporter `redis_commands_latencies_usec_bucket`, `_count`, `_sum` | Cumulative counts, bucket bounds in microseconds, `+Inf` for overflow. Redis returns only occupied buckets with approximately doubling bounds. The exporter carries those sparse buckets through. A windowed percentile needs a fixed cumulative bucket set across scrapes. The dashboard scrape excludes the raw family until that normalization exists. |
| Client or proxy round trip | Client or proxy instrumentation | Pending | A separate histogram in seconds is needed to include queueing, pool acquisition and network time. The Redis command timer covers server execution. |
| Memory | `memory` | `redis_memory_used_bytes`, `redis_memory_used_rss_bytes`, `redis_memory_max_bytes`, `redis_memory_used_peak_bytes`, `redis_mem_fragmentation_ratio` | Gauges, bytes or ratio. `maxmemory=0` means Redis has no configured cap. |
| Cache behavior and key counts | `stats`, `keyspace` | `redis_keyspace_hits_total`, `redis_keyspace_misses_total`, `redis_evicted_keys_total`, `redis_expired_keys_total`, `redis_db_keys`, `redis_db_keys_expiring` | Counters for hits, misses, evictions and expirations. Key counts are gauges labeled by logical Redis `db`. |
| CPU and network | `cpu`, `stats` | `redis_cpu_sys_seconds_total`, `redis_cpu_user_seconds_total`, `redis_net_input_bytes_total`, `redis_net_output_bytes_total` | Counters, CPU seconds or bytes. |
| Replication, if configured | `replication` | `redis_instance_info{role}`, `redis_connected_slaves`, `redis_master_link_up`, `redis_master_repl_offset`, `redis_slave_repl_offset`, `redis_connected_slave_offset_bytes`, `redis_connected_slave_lag_seconds`, `redis_master_last_io_seconds_ago` | Gauges for role/presence, count, link 0/1, byte offsets and elapsed seconds. The primary reports peer lag while the replica reports its link to the primary. |
| RDB and AOF, if used | `persistence` | `redis_loading_dump_file`, `redis_rdb_bgsave_in_progress`, `redis_rdb_last_bgsave_status`, `redis_rdb_last_save_timestamp_seconds`, `redis_aof_enabled`, `redis_aof_rewrite_in_progress`, `redis_aof_last_bgrewrite_status`, `redis_aof_last_write_status`, `redis_aof_delayed_fsync` | State gauges for loading, activity and last results (1 for OK, 0 for error), Unix seconds of last save, and a cumulative count of delayed fsyncs when AOF reports it. Last-result metrics are state only. A count of every snapshot or write failure needs separate instrumentation or logs. |

Use stable operator-chosen `instance` labels, one per process, and keep the
finite `cmd` allowlist in [the scrape config](redis-scrape.prometheus.yml) aligned
with the workload. Dashboard labels come from recognized Redis command names
and the collector allowlist.
Logical `db` numbers and peer addresses are operational topology. Command
arguments, key names, payloads, error strings and end-client identity are
excluded. Statistics of a shared instance belong to the operator's workspace.
In the observability lab, an operator-owned credential can send those samples
to `/api/v1/write` and read them through `/api/v1/query_range`. Use `instance`
as the correlation key for infrastructure logs from that same source.

## Native RedDB coverage

| Signal | Existing RedDB source | Gap for a native RedDB panel |
| --- | --- | --- |
| Availability, uptime and connections | Readiness, `reddb_uptime_seconds`, HTTP handler admission and queue gauges and rejections. | TCP connections accepted, open and refused require metrics at the relevant listener. The HTTP gauges count admitted requests or execution slots. |
| Operations and duration | `reddb_kv_ops_total{verb}`, KV CAS outcomes, query execution histogram by query kind and HTTP duration by transport. | Faults, rejections and duration distributions by KV/Blob Cache operation require instrumentation at the corresponding entry point. A round-trip panel needs client or proxy timing. |
| Cache and process | Blob Cache hits, misses, evictions, L1 entries and estimated bytes/limit. RedDB has TTL row reclamation and may expose a configured process memory limit. | Use host or container collection for CPU, RSS and network traffic. Validate peak/fragmentation at the allocator or OS source. Blob Cache entries and TTL reclamation have their own scope, while key counts per Redis DB refer to upstream Redis. |
| Replication and durability | RedDB emits its role, replica acknowledgement and lag in LSN records, time since last replica contact, WAL archive progress and conditional archive failure metrics. | Use the actual WAL/checkpoint health and add outcome counters where needed. |

## PromQL examples

Run these expressions in Prometheus. The [RedDB query adapter](../../docs/legacy/operations/metrics-compatibility.md#promql-v0-subset)
supports `rate()` and series selectors. For this adapter, query the numerator
and denominator separately and divide in the dashboard.

Prometheus `rate()` computes per-second deltas and adjusts for counter resets.
Use it on each instance before summing. Keep the mean blank when the rate of
executed commands is zero. A runtime percentile sample describes the
distribution since start or statistics reset.

```promql
# Executed GET requests per second
rate(redis_commands_total{job="redis",cmd="get"}[5m])

# Mean GET server execution time in milliseconds for the last five minutes
1000 * rate(redis_commands_duration_seconds_total{job="redis",cmd="get"}[5m])
  / (rate(redis_commands_total{job="redis",cmd="get"}[5m]) > 0)

# GET p95 in milliseconds since Redis last reset its statistics
redis_latency_percentiles_usec{job="redis",cmd="get",quantile="95.0"} / 1000

# Check the exporter and the Redis process separately
up{job="redis"}
redis_up{job="redis"}

# Logical Redis keyspace hit fraction
rate(redis_keyspace_hits_total{job="redis"}[5m])
  / ((rate(redis_keyspace_hits_total{job="redis"}[5m])
      + rate(redis_keyspace_misses_total{job="redis"}[5m])) > 0)
```
