# Metrics Reference

RedDB exposes Prometheus text format at `GET /metrics`.

## Prometheus Metrics Adapter

The metrics adapter exposes the v0 Prometheus HTTP API surface for Grafana:

This is a Metrics collection wire surface, not the Analytics v0 descriptor
catalog. Analytics v0 descriptors may name Metrics collections as sources, but
Prometheus request and response shapes stay at the adapter boundary.

| Endpoint | Supported v0 shape |
|----------|--------------------|
| `POST /api/v1/write` | Prometheus `remote_write` snappy protobuf samples for counters and gauges. |
| `GET /api/v1/query` | Instant selectors such as `metric_name`, `metric_name{label="value"}`, window functions such as `avg_over_time(metric[window])`, and counter functions `rate(metric[window])`, `irate(metric[window])`, `increase(metric[window])`. |
| `GET /api/v1/query_range` | Range selectors and the same window and counter functions with `start`, `end`, and `step`. |

On a replicated primary, `remote_write` uses the same configured commit
policy as SQL. A missed replica acknowledgement returns HTTP `504` with
`commit_uncertain`. Retry the same protobuf payload with the same collection,
tenant, and namespace. RedDB keeps a receipt in the same source transaction as
the samples and waits for the original logical commit position on retry.
Matching uses the decoded payload, so the Snappy encoding can differ. Repacked
requests are separate batches. Receipts for collections with raw retention
live through the retention horizon of the accepted samples. A receipt from a
previous replication term still prevents a duplicate write. Its old commit
position alone cannot establish a new-term acknowledgement.

`avg_over_time`, `min_over_time`, `max_over_time`, `count_over_time`, and
`sum_over_time` operate per label set on raw samples in
`(evaluation_time - window, evaluation_time]`. Each sample has equal weight.
Results preserve labels except `__name__`. Stale markers are ignored and
empty windows produce no point, even for `count_over_time`. Without an explicit
`time`, an instant window ends at the latest matching sample timestamp.

Range queries share a budget of 50 million sample visits across all windows,
series and expressions. Overlapping windows count each repeated visit. Empty
windows and `count_over_time` cost one visit. `irate` costs at most two visits.
If a query exceeds the budget, increase the step or narrow the label selector.
Missing labels compare as empty strings. Vector and matrix timestamps use
decimal seconds with up to nine fractional digits.

Counter functions use strict v0 window semantics. RedDB evaluates only samples
inside `[evaluation_time - window, evaluation_time]`; if fewer than two samples
exist in that window, the series is absent from the result. Counter resets are
handled by treating a lower value as a reset to zero and adding the post-reset
value to the increase. RedDB does not extrapolate to the full window.

`remote_write` accepts the [Prometheus staleness marker](https://prometheus.io/docs/specs/prw/remote_write_spec/#stale-markers).
An instant selector with an explicit `time` uses samples up to that time.
Raw selectors omit a series after a staleness marker until a new sample
arrives. Counter functions ignore markers when evaluating their window.
Downsampled tiers contain numeric aggregates, so use raw resolution when the
dashboard needs to show exact gaps.

Cardinality admission can be capped with
`REDDB_METRICS_MAX_SERIES_PER_METRIC`. The v0 budget is enforced per
tenant/namespace/metric during `remote_write`. RedDB accepts in-budget series
from a batch and rejects new over-budget series without dropping labels or
merging series. Rejections increment
`reddb_metrics_remote_write_series_rejected_by_reason_total{reason="cardinality_budget"}`.

Metrics collections can declare raw retention and rollup tiers:

```sql
CREATE METRICS sre RETENTION 1 h DOWNSAMPLE 60s:raw:avg
```

The v0 rollup policy syntax is `target:raw:aggregation`. Supported
aggregations are `avg`, `sum`, `min`, `max`, and `count`. `remote_write`
materializes rollup samples into internal collections while preserving the
original label set. `POST /retention/apply` removes expired raw samples from
the metrics collection according to `RETENTION` and leaves rollup data in place.
The server doesn't do this by itself, so call it regularly.
For plain selectors, `query_range` reads the coarsest rollup tier whose
target resolution is less than or equal to the requested `step`. If no tier
qualifies, it reads raw samples.

Metrics tenant and namespace are internal series identity dimensions, not
ordinary Prometheus labels. HTTP callers can provide `X-RedDB-Tenant` and
`X-RedDB-Namespace`; otherwise RedDB falls back to the authenticated bearer
tenant, the current runtime tenant, and finally `default`. Query endpoints apply
the same effective scope before returning series, so guessing metric names or
internal labels cannot read another tenant's data. `/metrics` exposes
`reddb_metrics_tenant_activity_total{tenant,namespace,operation}` for ingest and
query activity.

## AI Provider Path

The AI embedding path emits process-local counters and histograms. Labels never contain request bodies, prompts, API keys, or authorization headers.

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `reddb_ai_provider_requests_total` | counter | `provider`, `model`, `status` | AI provider requests completed through `AiTransport`. `status` is `ok`, `http_429`, `http_4xx`, `http_5xx`, `http_error`, or `transport_error`. |
| `reddb_ai_provider_request_duration_ms` | histogram | `provider`, `model` | End-to-end provider request duration in milliseconds, including retry wait time. |
| `reddb_ai_provider_retries_total` | counter | `provider`, `reason` | Retry attempts scheduled by `AiTransport`. Reasons include `http_429`, `http_5xx`, `http_error`, and `transport_error`. |
| `reddb_ai_embedding_dedup_hits_total` | counter | - | Embedding dedup cache hits. |
| `reddb_ai_embedding_dedup_misses_total` | counter | - | Embedding dedup cache misses. |
| `reddb_ai_embedding_batch_size` | histogram | `provider` | Distribution of provider sub-batch sizes after deduplication and chunking. |
| `reddb_ai_embedding_chunked_total` | counter | - | Text inputs that exceeded the configured embedding chunk threshold. |
| `reddb_ai_text_tokens_total` | counter | `provider`, `model` | Best-effort token count from embedding provider usage fields, recorded as `prompt_tokens + total_tokens` when present. |

`AiBatchClient` also emits structured developer/audit events without secrets:

| Action | Fields |
|--------|--------|
| `ai/embedding_batch` | `provider`, `model`, `batch_size`, `total_tokens`, `duration_ms`, `retries`, `dedup_hits`, `chunked`, `total_wait_ms`, `prompt_tokens` |
| `ai/embedding_error` | `provider`, `status_code`, `attempt_count`, `total_wait_ms` |

These events are intended for developer signal and audit review. They do not include input text, generated vectors, request JSON, response JSON, URLs, credentials, or headers.
