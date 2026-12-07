# RedDB and pgrust WAL comparison

This comparison reads pgrust at `df8a9bb44e98dc01f54e383affe3980aaaef0d49` and RedDB at
`3ba44e0b392067a658405bfecdb0b481347c9b43`. The implementation experiment uses the main RedDB
WAL frame decoder. RedDB also has an embedded WAL with its own framing and publication path.

## Commit and write path

The main RedDB store encodes logical commit batches before reserving a WAL byte range. A short
mutex covers both LSN assignment and enqueue. The group-commit worker takes a contiguous prefix,
syncs it, publishes the durable LSN and wakes the waiters. A write failure fences later durable
acknowledgements until reopen. The embedded WAL groups requests through both frame sync and
alternate-superblock publication.
[Main commit coordinator](../../../crates/reddb-server/src/storage/unified/store/commit.rs)
· [Embedded group commit](../../../crates/reddb-file/src/embedded/group_commit.rs)

pgrust assembles records from fragments and computes CRC32C across those fragments. Its insertion
locks let writers fill reserved ranges in shared WAL buffers. Flush waits for prior insertions to
complete before writing the prefix. Where its flush pipeline is available, a leader publishes the
flushed LSN and the queue completes eligible waiters by LSN. The WAL also has segment preallocation
and recycling. These mechanisms target contention between concurrent commits and the cost of
maintaining a long-lived log.
[Record assembly](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/access/transam/xloginsert/src/lib.rs#L430)
· [Insertion coordination](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/access/transam/transam_xlog/src/insert.rs#L244)
· [Flush pipeline](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/access/transam/transam_xlog/src/write.rs#L949)
· [Segment recycling](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/access/transam/transam_xlog/src/removal.rs#L398)

## Recovery and scope

RedDB's store WAL captures logical row changes and has records for vectors and probabilistic
structures. The pager also uses page images and ownership records to recover page contents and
allocation state across a checkpoint. The replay path distinguishes a safely discardable partial
tail from a decode or integrity error. An advantage of this design is that the same durable row
record can provide the exact-byte proof for a later checkpoint. Currently, bounded replay reads
the commit frame again to build that proof.
[Record contract](../../../crates/reddb-file/src/wal_record.rs)
· [Replay and checkpoint proofs](../../../crates/reddb-server/src/storage/unified/store/commit.rs)

pgrust validates the CRC over the assembled raw record and uses resource-manager redo for its
record families. Full-page images address torn home writes within the Postgres-style pipeline.
Its deterministic crash simulator and RedDB's VFS crash workload both provide ways to verify
behaviour around storage failures. The test suites operate on different file formats and recovery
models.
[Record validation](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/access/transam/xlogreader/src/lib.rs#L211)
· [pgrust crash simulator](https://github.com/malisper/pgrust/tree/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crash-simulator)
· [RedDB VFS crash workload](../../../crates/unreliable-libc/src/wal_workload.rs)

## Decoder change and measured cost

The old RedDB parser made a second copy of each frame for CRC32. The new parser updates the same
CRC32 state while consuming the original encoded bytes. It reads vector components in 1 KiB
blocks, checksums each block and decodes the little-endian values. The test for a final partial
block covers a valid record, truncation inside the last value and checksum rejection when that
value changes. Legacy V2 and the current format use the same CRC coverage as before.

The first streaming attempt updated the hasher once per vector component. The median paired
vector time rose by about 2.4×. The bounded block read resolved that regression. Final results are
medians of nine paired release runs with alternating order on Windows. Before timing, each case
checks the decoded contents. The measured passes read the identical synthetic corpus from memory
and verify full byte consumption.

| Frame | Before (ns/frame) | After (ns/frame) | Median paired time change |
| --- | ---: | ---: | ---: |
| Commit | 255 | 79 | −69% |
| Commit batch, 64 × 256-byte actions | 10,887 | 8,909 | −18% |
| Full-page image, synthetic 8 KiB payload | 1,570 | 1,154 | −26% |
| Vector, 1,536 dimensions | 6,702 | 974 | −85% |

These timings isolate the main-WAL decoder. Durable commit latency, disk reads and applying
recovered rows and index entries are outside the measured interval. pgrust was compared by source.
The direct commit-path experiment suggested by this comparison is to measure whether waking
waiters only as their LSN becomes durable lowers contention in the RedDB group-commit worker.

Run `cargo run --release --locked -p reddb-io-file --example wal_decode_bench` on each revision
with the same example source. Its output gives the case name, frames per pass, bytes per pass,
pass count and elapsed nanoseconds.
[Paired samples and executable hashes](../../../bench/results/wal-streaming-crc-2026-11-30/before-after.json)
