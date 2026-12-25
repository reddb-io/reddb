# Health & Observability

RedDB has addresses for health checks, readiness probes and runtime statistics.

| Address | Use it to |
|:--------|:----------|
| `GET /health/live` | check whether the process answers before restarting it |
| `GET /health/startup` | check whether the local server has started |
| `GET /health/ready` | decide when to send queries |
| `GET /health` | see details about the state |

The addresses under `/health` and `/ready` need no login. If the server requires a login,
`/stats`, `/metrics`, `/catalog/*` and `/physical/*` need a token.

## During recovery

On the dedicated HTTP port, run each check separately. Look for HTTP 200 on
the first line of each reply.

```bash
curl -i --max-time 3 http://127.0.0.1:5000/health/live
curl -i --max-time 3 http://127.0.0.1:5000/health/startup
curl -i --max-time 3 http://127.0.0.1:5000/health/ready
```

1. While RedDB opens the database, `/health/live` can already answer
   `{"status":"alive","phase":"starting"}`. The other two requests wait for
   the server and can time out. Keep traffic off the server while you wait.
   This early reply is available on the dedicated plain HTTP port. The router
   and TLS listeners start later.
2. Once the local server can answer queries, `/health/startup` returns 200.
   A cluster member can still be copying ranges or waiting for a quorum lease.
3. Send queries when `/health/ready` returns 200. If it returns 503, read the
   `reason` in the response. A failed readiness check alone is no reason to
   restart a process that answers its liveness check.

### What can delay readiness?

- **Cluster.** The first copies of the member's ranges must finish
  (`cluster_snapshot_install_in_progress`) and the member needs a quorum lease
  (`cluster_quorum_lease_unavailable`). A later copy can leave `cluster.data_complete`
  false while readiness stays at 200.
- **Replica.** A halted replica returns 503. A replica retrying a `relay_error`
  can serve reads while it catches up. Even with HTTP 200, check
  `replication.consistent_reads_ready` and `replication.lag_lsn` if the read
  depends on recent changes.
- **Late statements.** `overdue_executions.count` can appear in a 200 response.
  When overdue statements occupy every execution slot, readiness returns 503
  with `handler_deadline_exceeded`. On a server with a single slot, one such
  statement is enough.

For a script, [`red health ready --http`](../api/cli.md#red-health) exits `0`
only on a 200 response. A server that accepts queries may still be read-only.

## Health Check

```bash
curl http://127.0.0.1:5000/health
```

Response, shortened:

```json
{
  "state": "healthy",
  "issues": [],
  "diagnostics": { "catalog.building_indexes": "0" },
  "checked_at_unix_ms": 1798066980756
}
```

Returns HTTP 200 when healthy, 503 when degraded. A degraded server can still answer
queries, so don't use `/health` to decide on a restart. Use `/health/live` for that.

Once the server has started, the readiness and startup responses include the
state of the transport listeners:

```json
{
  "transport_listeners": {
    "active": [
      { "transport": "grpc", "bind_addr": "127.0.0.1:55055", "explicit": true }
    ],
    "failed": [
      {
        "transport": "http",
        "bind_addr": "127.0.0.1:5000",
        "explicit": false,
        "reason": "http listener bind 127.0.0.1:5000: address already in use"
      }
    ]
  }
}
```

Explicit bind addresses fail startup. Implicit/default listener failures are
reported here when another requested listener remains active.

## Readiness Probes

| Endpoint | Purpose |
|:---------|:--------|
| `GET /ready` | General readiness |
| `GET /ready/query` | Query engine ready |
| `GET /ready/write` | Write path ready |
| `GET /ready/repair` | Repair operations ready |
| `GET /ready/serverless` | Serverless readiness (all gates) |
| `GET /ready/serverless/query` | Serverless query gate |
| `GET /ready/serverless/write` | Serverless write gate |
| `GET /ready/serverless/repair` | Serverless repair gate |

## Runtime Statistics

```bash
curl http://127.0.0.1:5000/stats
```

Response, shortened:

```json
{
  "active_connections": 3,
  "idle_connections": 7,
  "total_checkouts": 1500,
  "paged_mode": true,
  "started_at_unix_ms": 1705312200000,
  "store": {
    "collection_count": 5,
    "total_entities": 10000,
    "total_memory_bytes": 52428800,
    "cross_ref_count": 150
  }
}
```

The answer also has `kv`, `result_blob_cache` and `system`.

`/stats` reports instance-wide totals. For **per-collection** storage telemetry
— including `on_disk_bytes` (reachable primary B-tree bytes) alongside
`in_memory_bytes`, `entities`, and `segments` — query the `red.collections`
virtual table:

```sql
SELECT name, model, entities, in_memory_bytes, on_disk_bytes FROM red.collections;
```

`on_disk_bytes` is a conservative estimate (reachable B-tree pages × the 16 KiB
page size); it is `NULL` when the local page store cannot expose a root page,
and excludes shared header/freelist/WAL bytes and unreachable artifacts. See
[`red.collections`](red-schema.md#redcollections) for the full column set and
caveats.

## Catalog Readiness

Get a comprehensive readiness view:

```bash
curl http://127.0.0.1:5000/catalog/readiness
```

This includes:
- Query/write/repair readiness gates
- Health status
- Physical authority status

## Catalog Attention

Find what needs attention:

```bash
curl http://127.0.0.1:5000/catalog/attention
```

Returns failed indexes, stale projections, and other items needing operator action.

## Catalog Consistency

```bash
curl http://127.0.0.1:5000/catalog/consistency
```

Checks that the catalog state is consistent across all subsystems.

## Physical Authority

```bash
curl http://127.0.0.1:5000/physical/authority
```

Returns the physical storage authority status, including header validity and repair needs.

## Kubernetes Integration

The Helm chart uses `httpGet` by default. With these settings, Kubernetes
allows about 30 minutes for startup. Liveness and readiness checks begin
after the startup probe succeeds.

```yaml
startupProbe:
  httpGet:
    path: /health/startup
    port: 5000
  periodSeconds: 5
  failureThreshold: 360
  timeoutSeconds: 3
livenessProbe:
  httpGet:
    path: /health/live
    port: 5000
  initialDelaySeconds: 15
  periodSeconds: 10
  failureThreshold: 5
  timeoutSeconds: 3
readinessProbe:
  httpGet:
    path: /health/ready
    port: 5000
  initialDelaySeconds: 5
  periodSeconds: 5
  failureThreshold: 3
  timeoutSeconds: 3
```

With `probes.type=exec`, both startup and liveness run `red health --http`.
Startup can therefore succeed during recovery. Readiness runs
`red health ready --http`. All three use `127.0.0.1:5000` inside the container.
Keep `httpGet` if you want startup to wait for local recovery.

## Monitoring

For continuous monitoring, poll the stats endpoint:

```bash
watch -n 5 'curl -s http://127.0.0.1:5000/stats | python3 -m json.tool'
```
