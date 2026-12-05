# Fixed-window API rate limiter, RedDB and Redis

The client allows a request when the updated counter for its token and UTC minute is at most 100. Each attempt, including a rejected one, performs one atomic increment with a 120-second expiry. The key changes at the minute boundary and the TTL reclaims old counters. The measured operations are application decisions made using real network requests. The HTTP status of a separate API gateway is outside this benchmark.

## Live-clock results

Each cell ran three times against a fresh database, with 46,000 requests, 32 concurrent workers, one outstanding call per worker and no batching. The 256-token case distributes attempts round-robin. The single-token case sends every request to the same token. The minute is read at dispatch. Throughput is completed decisions per second of client wall time. The p99 is nearest rank over individual request latencies including the shared event loop and protocol decoding. The table reports the median of the three throughput values and the median of the three p99s. Per-round columns are ordered by round.

| Tokens | Engine | Decisions/s | p99 (ms) | UTC minutes touched | Allowed per round |
| ---: | --- | ---: | ---: | --- | --- |
| 256 | RedDB | 126.6 | 912.51 | 7, 5, 8 | 46,000, 46,000, 46,000 |
| 256 | Redis | 5,522.4 | 15.48 | 1, 1, 2 | 25,600, 25,600, 44,266 |
| 1 | RedDB | 170.3 | 957.80 | 6, 5, 7 | 600, 500, 700 |
| 1 | Redis | 5,920.6 | 16.99 | 1, 1, 1 | 100, 100, 100 |

With synchronous durability enabled, Redis completed 43.6 times as many decisions per second across 256 tokens and 34.8 times as many on one shared token. These ratios apply to the measured end-to-end clients and deployment. RedDB p99 ranged from 345 to 1,696 ms across rounds with 256 tokens and from 408 to 1,062 ms with one token.

If a run takes longer or starts closer to a minute boundary, it can legitimately admit more requests. Every token-minute was checked independently against its actual demand. All returned counts had to form the exact sequence from 1 to the number of attempts, and admissions had to equal the smaller of 100 and the number of attempts. The runner also read back the final value of each counter still safely within its TTL. Per-run timing summaries and counts for every minute are available in the [JSONL results](../../../bench/results/kv-rate-limit-46k-2026-12-02.jsonl).

## Controlled checks

A separate 46,000-request control assigned the same application timestamps within one logical minute to both databases. For 256 tokens both allowed 25,600 and blocked 20,400. For a single token both allowed 100 and blocked 45,900. The round verified the exact counts for every key. In a separate live rollover test, each engine returned 101 in the old minute and 1 for the first request in the new minute. A short-TTL key expired, and incrementing it again returned 1.

The figures below are one run per cell with a shared input schedule. Request times used for key selection were simulated. Throughput and p99 use the actual elapsed time.

| Tokens | Engine | Decisions/s | p99 (ms) | Allowed | Blocked |
| ---: | --- | ---: | ---: | ---: | ---: |
| 256 | RedDB | 74.4 | 3,407.54 | 25,600 | 20,400 |
| 256 | Redis | 2,941.2 | 35.07 | 25,600 | 20,400 |
| 1 | RedDB | 76.8 | 3,423.75 | 100 | 45,900 |
| 1 | Redis | 5,939.4 | 16.08 | 100 | 45,900 |

All 552,000 live-clock decisions completed without request errors or quota violations. The first fixed-minute RedDB run with 256 tokens stopped on an HTTP 503 (`handler_deadline_exceeded`). RedDB reported 30,001 ms against a 30,000 ms deadline during engine execution, with three active handlers and 29 queued requests. The client stopped at the first observed error, so that attempt has no complete throughput, p99 or quota result. The table uses the repeated pair for 256 tokens. On its first attempt Redis completed 5,650.7 decisions/s at a p99 of 17.18 ms, also admitting 25,600 requests. All attempts, including the failure, are recorded in the JSONL.

## Systems and load generator

- **RedDB 1.46.0.** Official `ghcr.io/reddb-io/reddb:v1.46.0`, digest `sha256:f1e6a29a44d633132913691c974eb85a3f3697d9cbb2e410902326423559025d`. The published `@reddb-io/client@1.46.0` sends one `kv.incr(key, {expireMs: 120000})` per decision over HTTP/1.1. RedDB used a fresh file on a Docker volume, four server workers, a 1 GiB engine memory budget, result caching disabled, and `REDDB_DURABILITY=strict` and `REDDB_DURABILITY_MODE=strict`.
- **Redis 8.4.0.** Official `redis:8.4.0-bookworm`, digest `sha256:c22af04bb576503bf16b3e34a1fd2fd82de0f765afd866d2e380145e0af30d78`. The `redis@5.12.4` client used 32 persistent connections and one `EVALSHA` per decision. The preloaded script executes `INCR`, refreshes the TTL using `PEXPIRE`, and returns the count. Redis used a fresh Docker volume, AOF enabled, `appendfsync always`, snapshots disabled, four I/O threads, and a 1 GiB `noeviction` memory limit. The runner confirmed AOF and fsync settings at startup. [Redis scripting](https://redis.io/docs/latest/commands/evalsha/) / [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
- **Environment.** AMD Ryzen 5 3600, Docker Desktop 29.8.1 on Windows and Linux x86-64 under WSL2. Each server had CPUs 0-3, a four-CPU quota, a 2 GiB memory limit and no additional swap. The Node.js 22.23.5 client had CPUs 4-5, a two-CPU quota and a 1 GiB limit. Both communicated over the same internal Docker network. The live and replay load tests ran one server at a time. Each case warmed up 32 lanes with 16 untimed writes each. Servers started fresh per cell and the first engine alternated across shapes and rounds. The reported latencies cover the public client, protocol, server scheduling and durable write path together.

## Reproduction

Copy the [benchmark script](../../../bench/kv/rate-limit.mjs) into an isolated directory with Node 22 and run `npm install --no-save @reddb-io/client@1.46.0 redis@5.12.4 undici@6.21.3`. Use disposable databases on a private network with the settings above. The RedDB container used an empty `REDDB_BOOTSTRAP_PRESET`, disabled authentication and vault on the isolated network, and ran `server --http --http-bind 0.0.0.0:5000 --path /data/red/bench.rdb --workers 4 --http-max-handlers 64 --no-auth`. The Redis container ran `redis-server --save '' --appendonly yes --appendfsync always --protected-mode no --io-threads 4 --maxmemory 1gb --maxmemory-policy noeviction`. Pass the engine, endpoint, mode, number of tokens, number of attempts and round number.

```sh
node rate-limit.mjs reddb http://reddb:5000 load 256 46000 1
node rate-limit.mjs redis redis://redis:6379 load 256 46000 1
```

Use `1` for the single-token shape, `replay` for the fixed-minute control and `clock` for the wall-clock rollover and expiry check. Each invocation prints a JSON result only after validating the responses. Timing excludes connection setup, script loading, warm-up, readback and sequence verification.
