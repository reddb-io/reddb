# Per-key WAL grouping for durable KV increments

The native queue lets compatible increments already waiting for the same KV key share a durable publication. Each call still inserts its own row, receives an individual integer and emits its own watch event. The first writer takes the ordinary key lock immediately. The queue adds no collection option or batching timer. It handles ordinary unversioned KV with a delta of one and matching explicit TTLs of at least one second. Transactions, secondary indexes, replication, row policies and incompatible commands retain their existing write paths.

## Public SDK comparison

Each row is a fresh database and 46,000 measured requests. Throughput is requests per second. The p99 is end-to-end nearest-rank latency in milliseconds. Increments per sync divides acknowledged requests by observed process-wide `fsync` and `fdatasync` calls. The probe includes checkpoint and metadata I/O and excludes warm-up and recovery.

| Clients | Tokens | Engine | Requests/s | p99 ms | Increments/sync |
| ---: | ---: | --- | ---: | ---: | ---: |
| 1 | 1 | RedDB before | 157.6 | 19.00 | 0.495 |
| 1 | 1 | RedDB with queue | 71.2 | 107.19 | 0.495 |
| 1 | 1 | Redis | 172.9 | 49.10 | 1.000 |
| 1 | 256 | RedDB before | 78.1 | 65.36 | 0.495 |
| 1 | 256 | RedDB with queue | 54.6 | 128.62 | 0.495 |
| 1 | 256 | Redis | 92.1 | 70.04 | 1.000 |
| 32 | 1 | RedDB before | 98.0 | 1,336.17 | 0.495 |
| 32 | 1 | RedDB with queue | 320.3 | 139.34 | 0.738 |
| 32 | 1 | Redis | 5,470.0 | 16.31 | 31.572 |
| 32 | 256 | RedDB before | 333.4 | 242.50 | 0.758 |
| 32 | 256 | RedDB with queue | 259.6 | 370.02 | 0.743 |
| 32 | 256 | Redis | 8,381.2 | 8.76 | 31.399 |

With one outstanding request the queue has no partner to group. On the single-token control, the mean duration of a physical sync was 2.41 ms before and 6.00 ms after. The elapsed-time comparison on this shared Docker Desktop host includes that change in storage latency. With 32 clients on one token the first round needed 92,956 syncs before and 62,290 after.

### Repeating the concurrent RedDB cases

The second round reversed engine order for both token distributions and used fresh files.

| Tokens | Engine | Requests/s | p99 ms | Increments/sync | Sync calls | Mean sync ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | RedDB with queue | 234.3 | 322.90 | 0.738 | 62,289 | 2.83 |
| 1 | RedDB before | 113.7 | 1,112.17 | 0.495 | 92,961 | 4.03 |
| 256 | RedDB before | 101.3 | 2,192.03 | 0.737 | 62,451 | 7.13 |
| 256 | RedDB with queue | 171.8 | 694.35 | 0.734 | 62,660 | 4.15 |

On the shared token, the queue saved 33% of physical sync calls in both orders. Throughput rose 2.06–3.27× and p99 fell 71–90%. Redis still confirmed 31.57 increments per physical sync at 32 clients. With 256 tokens, both orders showed similar sync counts between the two RedDB binaries, and the faster binary changed between runs. These measurements support grouping under same-key contention. They establish no general throughput gain for distributed keys or a single client.

## Quota and restart

All twelve primary runs returned the complete sequence for every token and recovered exactly 46,000 increments after a forced process exit. One token admitted 100 and blocked 45,900. With 256 tokens the totals were 25,600 and 20,400. Separate real-clock tests on all three engines crossed a minute boundary and verified expiration and recreation at one. The minute in the key defines the fixed window. A refreshed 120-second TTL cleans up old counters.

The four repeat runs also had zero request errors, enforced the same quotas and recovered all acknowledgements. Together the 16 timed databases acknowledged and recovered 736,000 increments.

For the in-flight recovery test the client issued each request once, recorded each successful reply, and kept up to 32 writes outstanding as the server received `SIGKILL`. The baseline reopened at 525 after acknowledging 524 of 556 submissions. The candidate reopened at 532 after acknowledging 531 of 563. An extra committed increment after a lost reply is a possible outcome of both implementations.

## Reproduction

Build baseline `646ce4916` and candidate `f4d26ceec` sequentially with Rust 1.95.0 on Linux x86-64 using `cargo build --locked --release --bin red -j 2`. Each RedDB uses four HTTP execution workers, the same SDK 1.46.0, a fresh persistent file and `wal_durable_grouped`. Redis 8.4.0 uses an atomic Lua `INCR` plus `PEXPIRE`, AOF enabled and `appendfsync always`. The server has CPUs 0–3 and 2 GiB of memory. The Node 22 client has CPUs 4–5 and 1 GiB. One server runs at a time. Each client lane sends one request at a time, after 16 untimed warm-up requests on its own separate key.

```sh
python bench/kv/native-counters.py ./red-before ./red-after ./matrix
python bench/kv/native-counters.py ./red-before ./red-after ./repeat --repeat-contended
```

The comparison assigns identical arrival times within one logical minute. Durations, TTL cleanup and the separate minute-boundary tests use the real clock. The client records every token before termination and reads them again through the public API after reopening the same volume. The benchmark saves executable hashes and image digests in each output manifest. The checked-in records include sync counts, total sync time, admissions, errors and recovered totals. [Observations and manifest](../../../bench/results/kv-native-key-queue-2026-12-02.jsonl)
