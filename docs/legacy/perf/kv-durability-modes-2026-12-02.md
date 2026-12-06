# Sharing durable writes for a hot RedDB counter

## Direct RedDB results

| Tokens | Durability | Attempts/s | p99 ms | Sync calls | Confirmed increments/sync | HTTP 503 | Recovered count across keys |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Strict | 183.1 | 550.85 | 92,958 | 0.49 | 0 | 46,000 |
| 1 | Grouped WAL | 108.2 | 1,181.16 | 92,848 | 0.49 | 63 | 45,943 |
| 256 | Strict | 142.6 | 1,214.24 | 92,964 | 0.49 | 0 | 46,000 |
| 256 | Grouped WAL | 208.0 | 712.62 | 62,488 | 0.74 | 0 | 46,000 |

Both hot-key runs admitted exactly 100 requests. In the grouped run 45,937 calls received confirmed counts. Readback after `SIGKILL` found 45,943, so six unconfirmed increments persisted. RedDB reported 57 deadlines in the execution queue and six during execution. The ordinal and stored count establish the aggregate outcome, without assigning a particular unconfirmed write to an individual caller. Both distributed runs admitted exactly 25,600 requests, 100 per token, and rejected 20,400. Grouped WAL issued 32.8% fewer sync calls for distributed keys. On one key the number of syncs changed by only 0.1%.

## Workload

Each cell starts a fresh file and sends 46,000 attempts from 32 closed-loop clients after 512 warm-up writes to other keys. The replay assigns the same application timestamps within one logical minute so that a slower implementation sees exactly the same demand per token. Elapsed time, latency and the refreshed 120-second TTL use real time. The driver verifies each token's returned sequence, admissions at the limit of 100, and stored value. It issues each increment once. The p99 covers all attempts, including any HTTP errors. Timing ends before readback.

The RedDB direct measurements use the released 1.46.0 server and SDK. Both `REDDB_DURABILITY` and `REDDB_DURABILITY_MODE` select the mode in the table. The Redis reference uses Redis 8.4.0 with `appendonly yes`, `appendfsync always`, and the same `INCR` plus `PEXPIRE` script as the original comparison. The client and server have separate CPU sets. Each server has four CPUs and 2 GiB of memory. One server runs at a time. The same probe counts completed `fsync` and `fdatasync` calls across the server process between warm-up and the last response. Counts can include checkpoint and metadata I/O. Each timed cell is one observation on Docker Desktop. [Image digests, client versions and server options](kv-rate-limit-46k-2026-12-02.md#systems-and-load-generator)

## Counter prototype

| Configuration | Tokens | Attempts/s | p99 ms | Sync calls | Confirmed increments/sync | HTTP errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| RedDB grouped WAL, relay forwards each increment | 1 | 25.7 | 14,543.48 | 92,907 | 0.49 | 45 |
| RedDB grouped WAL, ordered frontend | 1 | 206.4 | 1,518.83 | 5,915 | 7.78 | 0 |
| Redis AOF always | 1 | 2,724.3 | 100.18 | 1,463 | 31.44 | 0 |
| Redis AOF always | 256 | 4,944.6 | 33.36 | 1,458 | 31.55 | 0 |

On the same frontend, grouping cut sync calls by 93.6%. The ordered arm completed 46,000 increments with 2,920 SDK writes, an average of 15.75 increments per write and a largest batch of 31. It admitted exactly 100 requests, rejected 45,900 and recovered the full 46,000 after restart. The forwarding relay admitted 100, rejected 45,855 and saw 45 HTTP 503s. Its reopened count of 45,975 included 20 writes without a confirmed reply. Redis passed both quotas and recovered all 46,000 increments in each case. [Raw timing, quota, sync and recovery records](../../../bench/results/kv-durability-modes-2026-12-02.jsonl)

Throughput rose 8.0× and p99 fell 89.6% in this full frontend pair. Other compilations ran on the host during the experiment. The unproxied strict hot-key run earlier in the session recorded a lower p99 than the ordered frontend. The measured sync counts and batch sizes establish how much work the prototype removes. Estimates for a native implementation require a benchmark of the engine itself on a quiet host.

A shorter control reversed the run order on fresh databases. With 4,096 attempts the ordered frontend ran first at 1,358.6 attempts/s, p99 64.52 ms and 636 sync calls. The relay followed at 130.9 attempts/s, p99 780.92 ms and 8,273 sync calls. Both admitted exactly 100, recovered 4,096, and saw zero errors. The ordered frontend used 315 backend increments. Reversing the order reproduced the reduction in sync calls (92.3%) despite the wide variation in absolute times.

The `relay` and `ordered` arms run a separate loopback HTTP process beside the load generator. Both accept one HTTP request per increment, use one backend identity and call the same public SDK against the released database. The relay forwards concurrent calls individually. The ordered arm keeps a FIFO per key. It folds up to 32 adjacent `+1` requests with equal TTLs into one native `kv.incr` with `by` equal to the number of requests. With a queue of size one it forwards a single increment. There is no timed batching window. After a successful durable reply, the frontend distributes the consecutive counts ending at the value returned by RedDB. A backend failure rejects the corresponding pending requests. The frontend stores only pending commands in memory.

GET, PUT, DELETE, and a change in the requested expiry end the current group. The barrier check interleaves all four operations around the quota boundary, verifies every returned value, waits for expiry and checks that the next increment returns one. The fixture covers positive unit deltas within JavaScript's exact integer range in a fresh, unversioned collection. Folding changes the number of backend write events and refreshes expiry once per group. Moving this into the engine requires per-command type and overflow checks, authorization, expiration semantics, transaction visibility and delivery of observable versions and change events. A production design can share a WAL flush while retaining a logical operation for every command. [RedDB counter implementation](https://github.com/reddb-io/reddb/blob/v1.46.0/crates/reddb-server/src/runtime/impl_kv.rs#L710-L846) · [Redis buffered AOF and synchronous flush](https://github.com/redis/redis/blob/60ba86f3c8b4e1ec96451171753a0a38e5c45a0c/src/aof.c)

### Where this fits in RedDB

RedDB already holds a read-modify-write lock for a collection and key through the durable `INCR`. A second request on that key can spend the first write's entire sync waiting to enter the counter path. Independent keys can reach the publication system together. A native experiment should queue operations at this ordering point, identify the tenant and collection before grouping, and return individual replies only after the WAL covers their writes. The cache L1 has a separate purpose. Its sharded, byte-bounded SIEVE eviction can reclaim entries, whereas an active rate-limit key must preserve its count through eviction, checkpoint and reopen until expiry. A cache miss can only start a new window once the authoritative KV lookup confirms absence or expiration. [Keyed publication](https://github.com/reddb-io/reddb/blob/v1.46.0/crates/reddb-server/src/storage/unified/store/keyed_write.rs#L80-L162) · [Blob cache L1 and L2](https://github.com/reddb-io/reddb/blob/v1.46.0/crates/reddb-server/src/storage/cache/blob/cache.rs#L1-L5)

### Expiry observation

The first ordered pilot expected a counter whose TTL had been shortened from 120 seconds to one second to be absent after 1.2 seconds. It still returned 2, and an increment at that point returned 3. A separate check on a fresh database shortened one TTL via the direct SDK and another via the ordered frontend. Reads at roughly 1.2, 1.8 and 2.2 seconds still returned 2 on both paths. The first sampled misses occurred at 3.004 and 3.007 seconds respectively. Both subsequent increments returned 1. These observations bound when expiry became visible in that check. The barrier test now records time to the first observed miss, with a ten-second deadline. The quota runs derive the minute from the key and use TTL for cleanup.

### Crash during active writes

| Mode and path | Requests submitted | Confirmed | Highest confirmed ordinal | Stored after restart |
| --- | ---: | ---: | ---: | ---: |
| Strict direct | 554 | 522 | 522 | 523 |
| Grouped WAL direct | 549 | 517 | 517 | 518 |
| Grouped WAL ordered | 636 | 604 | 604 | 604 |

These separate tests killed the server with writes in flight. Every acknowledged ordinal was covered after reopening. Both direct runs had one additional increment on disk from a caller without a successful reply. The ordered run also stopped its frontend before reading the recovered count.

## Reproduction

Use the disposable volumes, published images, flags and pinned Node packages from the original comparison. Keep `phases/profile.mjs` beside the driver in its `phases` directory. Compile the existing Linux x86-64 probe, create a 24-byte zeroed file writable by the server, mount both in the server, and mount the counter file in the client. Set `LD_PRELOAD` to the library in the server only. Set `KV_BENCH_SYNC_COUNTER` to the same underlying file in both processes. [Probe source](../../../bench/kv/phases/sync-count.c) · [Driver](../../../bench/kv/rate-limit.mjs)

```sh
cc -O2 -shared -fPIC phases/sync-count.c -o /probe/count.so
truncate -s 24 /probe/count
export KV_BENCH_SYNC_COUNTER=/probe/count KV_BENCH_SYNC_ONLY=1 KV_BENCH_OBSERVE_503=1
export KV_BENCH_PROFILE=/bench/direct.sync KV_BENCH_RECOVERY_LEDGER=/bench/direct.ledger
node rate-limit.mjs reddb http://reddb:5000 replay 1 46000 1
# From the host, SIGKILL and restart the disposable server on the same volume.
node rate-limit.mjs reddb http://reddb:5000 recover 1 46000 1
```

Repeat with `256` tokens and a fresh volume per cell. For Redis use `redis redis://redis:6379` in place of the RedDB engine and URL. For the frontend arms run the following alongside the load generator, substituting `relay` or `ordered`. Run the barrier check only against `ordered`. Start a fresh frontend and record its `/stats` counters around the driver. Subtract the 512 warm-up calls from each increment total. They use independent keys with a single outstanding operation per key. Stop the frontend before recovery so the verification reads RedDB directly.

```sh
node ordered-counter.mjs http://reddb:5000 ordered
# In the client shell
export KV_BENCH_COUNTER_URL=http://127.0.0.1:5100/
node ordered-counter-check.mjs "$KV_BENCH_COUNTER_URL"
node rate-limit.mjs reddb http://reddb:5000 replay 1 46000 1
```

For the separate in-flight test start a fresh server. Run `node counter-crash.mjs write http://reddb:5000 /bench/flight.json` in the client. When the driver prints `READY` after 512 replies, send `docker kill --signal=KILL` to the database while requests are still arriving. Stop the frontend if present, let the client finish recording the outcomes and confirm the database container exited with code 137. Restart the same database volume and run `node counter-crash.mjs read http://reddb:5000 /bench/flight.json`. The recovered count must cover the highest acknowledged ordinal and must be at most the number submitted. A request in flight can persist even if its caller sees a transport error. This exercises process termination with the OS and storage device still running.
