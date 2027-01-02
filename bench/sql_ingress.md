# Compare SQL access through members and dedicated routers

Use two disposable clusters with distinct `REDDB_CLUSTER_ID` values on the same RedDB revision. Give them the same storage, replication factor, commit policy, range count, client authentication and network conditions. Run one with ordinary `cluster-member` processes. In the other, use `data` nodes and a pool of `router` processes. Confirm the actual roles and allocated CPU and memory before measuring. The topology endpoint identifies the ingress nodes but cannot prove how the storage servers were launched.

Run from a separate load generator with Python 3.10 or newer. Supply the name of an environment variable containing a client bearer token for authenticated clusters.

```sh
python3 bench/sql_ingress.py \
  --members https://member-1.example https://member-2.example \
  --routers https://router-1.example https://router-2.example \
  --token-env REDDB_BENCH_TOKEN \
  --workers 8 --warmup 100 --operations 1000 --rounds 4 > ingress.json
```

Each run creates two tables and leaves them in place for inspection. The test alternates which cluster goes first. Each round warms up both operations, inserts distinct keys, then reads them through the next endpoint. It checks the returned key and payload and scans every acknowledged row from every endpoint at the end. There are no write retries.

Use the summary only when the process exits successfully and the report says `valid-diagnostic`. Compare throughput and p50/p99 latency per operation. The timings include the HTTP client and response checks. Warmup rows count toward verification and stay out of the timing summary. Report the build profile, placement, round count and error count with any measurements. A single-host run measures loopback overhead and cannot predict cross-host latency.
