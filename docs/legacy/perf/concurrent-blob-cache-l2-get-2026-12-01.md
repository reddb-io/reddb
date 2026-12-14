# Concurrent reads in the internal Blob Cache L2

## What changed

Parallel GETs can now copy their stored records under a shared guard and release the guard before CRC verification and decompression. RedDB projects its native blob directly, borrows the frame payload and returns shared bytes. Writers retain exclusive access. A promotion to L1 checks the cache publication epoch under the existing publication lock. A reader that overlapped an overwrite or invalidation can finish with its snapshot and cannot reinstall stale bytes. Any intervening cache publication, even for an unrelated key, can cause an optional promotion to be skipped.

pgrust uses a shared partition lock for a resident page lookup, pins the buffer while the mapping is stable, then releases that lock. RedDB uses the same principle of securing a stable reference before doing further work. Here the unit is an owned cache record with its own codec, TTL and namespace generation. [pgrust BufferAlloc](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/storage/buffer/bufmgr/src/read.rs#L369-L406)

## Client measurements on Windows

Both binaries used the same local release profile and compiler. The reference was `a2e6d8df6` and the candidate was `8b696a2bb`. The table uses one adjacent pair for each L2 case, with a fresh process and database for each arm. Arm order alternated across cases. Each cell contains 46,000 byte-verified responses. The arrows run from reference to candidate.

| Clients | Payload | Keys | p99 (ms) | GET/s | Δ GET/s |
| --- | --- | --- | --- | --- | --- |
| 1 | raw | distinct | 0.317 → 0.326 | 4,280 → 4,278 | -0.0% |
| 1 | raw | hot | 0.368 → 0.329 | 4,253 → 4,327 | +1.7% |
| 1 | compressible | distinct | 0.407 → 0.467 | 3,707 → 3,488 | -5.9% |
| 1 | compressible | hot | 0.417 → 0.424 | 3,748 → 3,706 | -1.1% |
| 8 | raw | distinct | 0.900 → 1.043 | 10,930 → 10,793 | -1.3% |
| 8 | raw | hot | 1.063 → 0.917 | 10,762 → 10,876 | +1.1% |
| 8 | compressible | distinct | 1.350 → 1.309 | 10,135 → 10,160 | +0.3% |
| 8 | compressible | hot | 1.107 → 0.920 | 10,647 → 10,929 | +2.6% |
| 32 | raw | distinct | 4.017 → 4.139 | 11,304 → 11,159 | -1.3% |
| 32 | raw | hot | 3.420 → 4.613 | 11,364 → 10,991 | -3.3% |
| 32 | compressible | distinct | 4.646 → 4.541 | 10,942 → 10,864 | -0.7% |
| 32 | compressible | hot | 4.187 → 5.755 | 11,056 → 10,114 | -8.5% |

Throughput rose in 4 of the 12 paired workloads and p99 fell in 5. The median of the per-workload changes was -0.9% for throughput and +2.3% for p99. Each workload has equal weight in these medians.

At 32 clients the hot compressible key moved from 4.187 to 5.755 ms p99 and lost 8.5% throughput. The HTTP measurements do not establish a general client-facing speedup. The PR stays in draft pending an explanation of the compressed workload cost.

The initial, unpaired run also exercised L1 with the same binaries. Across its twelve L1 control cases the median change was +30.8% in throughput and −28.2% in p99. Four reference L2 cases also overlapped a compiler running on the host. This motivated the paired confirmation. The first reference L1 sweep recorded resident entry counts and omitted the eviction delta. The raw file includes each arm, its wall-clock start, elapsed time, sampled compiler activity and retry number for the paired runs. This was a shared desktop, with a single accepted pair per workload. [Windows samples](../../../bench/results/cache-l2-get-2026-12-01/windows.json)

## Where the engine saves work

A separate release-mode Rust test drives the resident internal store directly. It reinstates the reference mutex and owned decoder in a control arm, then changes only the lock scope and mode in an intermediate arm, then calls the candidate backend. Each thread records its acquisition time for the backend operation lock and verifies every payload. The copied byte counter sums explicit record, frame and payload copies at the ownership boundaries. Decompression output, allocator internals, checksumming and network transmission are excluded from this counter. End-to-end backend timings include CRC, decoding and value verification.

| Payload | Backend arm (32 clients, disjoint keys) | GET/s | GET p99 (µs) | Lock wait p99 (µs) | Copied B/GET |
| --- | --- | --- | --- | --- | --- |
| raw | before | 181,239 | 822.500 | 815.700 | 20,554 |
| raw | lock_only | 2,385,954 | 6.200 | 0.600 | 20,554 |
| raw | after | 2,783,459 | 5.000 | 0.600 | 8,193 |
| compressible | before | 130,352 | 6206.800 | 6193.600 | 4,235 |
| compressible | lock_only | 85,076 | 1357.200 | 0.200 | 4,235 |
| compressible | after | 89,240 | 1245.900 | 0.200 | 4,120 |

At 32 clients on disjoint keys the raw backend delivered 15.4× the reference throughput. The compressible backend delivered 0.7×. The copy reduction depends on stored size. Raw frames contain almost the whole user value, while the compressed test frame is small and both arms must still return a 4 KiB value.

With 32 readers on disjoint compressible keys, the backend p99 fell from 6.207 to 1.246 ms while aggregate throughput fell by 31.5%. The intermediate arm already exhibits the throughput loss with the old copies in place. At eight readers, the full candidate improved compressible throughput from 124,743 to 163,164 GET/s. This makes simultaneous zstd decoding at high concurrency worth isolating in a follow-up.

For reproduction, apply the test-only patch to the candidate in a disposable checkout with `git apply --unidiff-zero bench/results/cache-l2-get-2026-12-01/native-probe.patch`, set `REDDB_L2_PROBE_CSV` to an output filename, and run `cargo test --locked --release -j 2 -p reddb-io-server --lib -- --ignored --exact storage::cache::blob::l2_store::diagnostic::concurrent_get_breakdown`. The three arms use fixed order per workload and share the fixture. The absolute numbers include instrumentation. [Native samples](../../../bench/results/cache-l2-get-2026-12-01/native.csv) · [Probe](../../../bench/results/cache-l2-get-2026-12-01/native-probe.patch)

## Linux loopback and Redis

The released 1.44.0 server and Redis 7.4.12 used their official Linux images. The Linux candidate was built from the same feature commit with rustc 1.95.0, using two Cargo jobs, and executed in the same RedDB runtime image. The client and fixture were identical across products. The following columns each show p99 in ms / GETs per second. The runs were taken in separate time windows.

| Payload, 32 clients | Keys | 1.44.0 L2 | Candidate L2 | Candidate L1 | Redis RAM |
| --- | --- | --- | --- | --- | --- |
| raw | distinct | 3.490 / 15,613 | 3.146 / 16,235 | 3.363 / 16,240 | 3.413 / 18,218 |
| raw | hot | 4.616 / 13,691 | 3.386 / 16,240 | 3.183 / 16,173 | 3.348 / 18,851 |
| compressible | distinct | 4.454 / 13,427 | 3.367 / 15,931 | 3.305 / 16,130 | 2.590 / 19,508 |
| compressible | hot | 3.718 / 14,656 | 3.443 / 15,700 | 3.617 / 15,220 | 2.717 / 19,735 |

Redis delivered more client GETs per second than the candidate L1 in 12 of 12 Linux workloads. The released RedDB L1 and the single-client and eight-client results for the candidate are included in the raw data.

The client timed the full product APIs. RedDB returned HTTP/1.1 JSON with base64 bytes. Redis returned a RESP bulk string from memory. These measurements include framing, parsing, validation and server scheduling. Redis had AOF enabled with `appendfsync always` and RedDB used synchronous durability. Fixture writes were outside the timed region. [Linux samples](../../../bench/results/cache-l2-get-2026-12-01/linux.json)

## Fixture and reproduction

- AMD Ryzen 5 3600, 6 cores / 12 threads, 32 GiB. Native runs used Windows 11 and Python 3.10.9. Docker Desktop exposed 12 vCPUs and about 18.7 GiB to Linux. Each loopback comparison used one Python 3.12 client sharing the server container's network namespace. The Windows release binaries were built with rustc 1.100.0, one build at a time, two Cargo jobs.
- The client uses persistent connections with one outstanding request per connection, 64 deterministic key-specific values of 4 KiB and 16 warmups per client. Each client cycles a disjoint set of keys, or all clients read the same hot key. The raw fixture uses pseudorandom bytes. The compressible fixture repeats a key-specific string. p99 is the nearest-rank percentile of individual calls. Throughput uses total wall time for all clients including validation.
- Run a dedicated file-backed server with `REDDB_CACHE_BLOB_L1_BYTES_MAX=67108864`, `REDDB_HTTP_MAX_HANDLERS=96`, `REDDB_HTTP_MAX_INFLIGHT_PER_PRINCIPAL=64` on Windows and both `REDDB_DURABILITY=sync` and `REDDB_DURABILITY_MODE=sync`. Set `REDDB_CACHE_BLOB_NAMESPACE_BYTES_MAX` to `67108864` for L1 or `1` for L2. The L2 setup also uses `l1_admission=never` on PUT. Normal second-hit promotion still runs during GET, which can create transient L1 hits under concurrency. Every L2 sample ended with zero L1 entries and a populated L2. The resident working set exercises a warm persistent cache.
- Use `python bench/blob-cache/concurrent_get.py --tier l2 --port 15000 --arm candidate --output results.ndjson` against a fresh server. Select a single paired case with, for example, `--clients 32 --shapes raw --patterns distinct`. Use `--tier l1` with the larger budget, or `--tier redis --port 6379` against a disposable Redis instance. The driver appends one record per cell. [Benchmark client](../../../bench/blob-cache/concurrent_get.py)

## Parity and recovery

All timed GETs checked the complete value against the requested key. The targeted concurrency test paused a real GET just before L1 promotion while another caller replaced, expired, deleted or flushed and reused the key. It checked subsequent reads in the live cache and with a reopened backend. A separate two-binary crash test wrote raw and compressed entries to a file, acknowledged replacements and invalidations, killed the writer and opened the database with the other binary. All 24 post-restart reads in both directions matched, including the expected misses. The remote cache SDK smoke passed on both binaries with their normal L1 budgets. The change preserves the stored frame, WAL bytes and public cache API.
