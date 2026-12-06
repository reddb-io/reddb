# Replay row references without rereading WAL frames

The WAL iterator advances its position after a complete record passes CRC. The
commit actions retain their original bytes, and the frame-layout visitor derives
their positions from the length-prefixed suffix. Recovery uses this span to record
exact row locations for the next checkpoint. The reference budget, generation
check and later exact-byte validation still apply.

Four alternating pairs opened fresh copies of a stopped paged database with
16,000 acknowledged rows and 18,562,271 bytes of pending WAL. The payloads
were deterministic 2,048-byte strings. Both release builds used the same storage
settings and synchronous durability. The baseline was `945935bfa`, with
checkpoint posting batches disabled. The validation binary `735837f08` also
included support for vector-to-graph joins, which the measurements did not exercise,
and test-only commit diagnostics.

| Median | Baseline | Frame span |
| --- | ---: | ---: |
| Process read bytes at ready | 54.79 MiB | 37.08 MiB |
| Peak working set at ready | 105.29 MiB | 105.24 MiB |
| Launch to readiness | 519.93 ms | 515.37 ms |

The process read 18.56 MB less, about the size of the pending WAL. The host
uses a Windows file cache across launches. The readiness probe polls every
100 ms, so the observed difference is within its resolution. For every
reopen, we checked every row ID and the digest of all payloads after replay,
then repeated the checks after checkpoint and reopen.

[Paired measurements](../../../bench/results/wal-replay-row-offsets-2026-12-01/replay.json)
