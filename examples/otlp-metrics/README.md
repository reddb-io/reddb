# Send OpenTelemetry metrics to RedDB

The OpenTelemetry Collector accepts OTLP/HTTP on `/v1/metrics` and translates
the samples into Remote Write v1. RedDB receives them on its main HTTP port
at `/api/v1/write?collection=telemetry`. The Collector handles OTLP decoding.

## Run the local test

Use Python 3, the RedDB CLI and OpenTelemetry Collector Contrib. The example
was tested with RedDB 1.63.0 and Collector Contrib 0.167.0. From the repository
root, run the following command with paths to the two executables.

```sh
python3 tests/system/reddb_otlp_metrics_smoke.py /path/to/red /path/to/otelcol-contrib
```

The script starts both processes on temporary loopback ports. It creates a
temporary database with authentication enabled, grants the writer permission
to insert into `metrics:telemetry`, and passes its API key to the Collector.
The script checks each sample's labels, value and millisecond timestamp
through `/api/v1/query` and shuts down both processes. It needs no existing
RedDB account or Python packages.

| OTLP input | Expected RedDB series |
| --- | --- |
| Gauge | `checkout_depth` = 7.25 |
| Cumulative monotonic sum | `checkout_orders_total` = 13 |
| Cumulative histogram with explicit bounds | `checkout_latency_count` = 5 and `checkout_latency_sum` = 2.25 |
| Histogram bucket counts of 2, 2 and 1 | `checkout_latency_bucket` = 2, 4 and 5 at `le` values of 0.1, 0.5 and +Inf |

The check also verifies that the point attribute `host` survives and that
the resource attribute `service.name` becomes the `job` label.

## Use the configuration locally

Create the collection with `CREATE METRICS telemetry` and supply a writer
key through `REDDB_TOKEN`. Set `REDDB_HTTP_PORT` to the main RedDB HTTP
port and `OTLP_PORT` to an unused local port. Start the Collector with
`otelcol-contrib --config examples/otlp-metrics/collector.yaml` and send
OTLP/HTTP metrics to `http://127.0.0.1:<OTLP_PORT>/v1/metrics`.

Use this configuration only on a trusted local machine. The loopback receiver
accepts requests from local processes. Keep the writer key private. For remote
clients, configure TLS and receiver authentication before exposing the service.

Use cumulative temporality for counters and explicit histograms. This example
does not convert delta streams. Remote Write v1 timestamps have millisecond
precision. A successful OTLP response acknowledges receipt by the Collector.
Check RedDB for the samples to verify delivery.
