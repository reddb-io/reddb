# WAL & Recovery

The Write-Ahead Log (WAL) ensures durability and crash recovery for persistent databases.

## How It Works

Every write operation follows the WAL protocol:

1. Write the change to the WAL file first
2. Acknowledge the write to the caller
3. Eventually flush WAL entries to the main database file (checkpoint)

```mermaid
sequenceDiagram
    participant Client
    participant Engine
    participant WAL
    participant DB File

    Client->>Engine: Write(entity)
    Engine->>WAL: Append(entry)
    WAL-->>Engine: ACK
    Engine-->>Client: OK (id=42)
    Note over WAL,DB File: Checkpoint (async)
    WAL->>DB File: Flush entries
    WAL->>WAL: Truncate
```

## Recovery

On startup, RedDB checks for unflushed WAL entries:

1. Open the database file
2. Open the WAL file
3. Replay any entries not yet checkpointed
4. Resume normal operation

This ensures no committed writes are lost, even after a crash.

## Checkpointing

Checkpoints flush WAL entries to the main database file. They happen:

- Automatically when a large table has many changes, or when memory runs short. With
  automatic backups, also at a fixed interval, every hour by default. Outside a cluster,
  the size of the WAL alone doesn't start one
- On graceful shutdown
- On demand via the API

```bash
# Force a checkpoint
# On a server with --auth, add -H "Authorization: Bearer $TOKEN"
curl -X POST http://127.0.0.1:5000/checkpoint

# Via gRPC
grpcurl -plaintext 127.0.0.1:55055 reddb.v1.RedDb/Checkpoint
```

Call it while no updates are running.

### A table a reader holds

A checkpoint writes the changes of a large table as a delta, in place, on
the pages the previous checkpoint published. It can do that only while no
reader is on those pages: a scan of the table holds them for as long as it
runs. A checkpoint used to wait three seconds for such a scan with every
writer held, then copy the whole table and rebuild its indexes, still with
writers held, and wait for the scan to end before installing the copy. A
3.6-second scan of a 308,000-row table held writers for 75 seconds that way.

A periodic checkpoint may instead leave such a table where the previous
checkpoint published it. A scheduler asks for one with

```bash
curl -X POST http://127.0.0.1:5000/checkpoint \
  -H 'content-type: application/json' -d '{"defer_read_collections": true}'
# {"ok":true,"message":"checkpoint completed","deferral_available":true,"deferred_collections":["usage_ratings"]}
```

A checkpoint by write volume does it too, unless
`RED_CHECKPOINT_DEFER_BY_VOLUME=false`. Then:

- Before it holds writers it waits up to 5 seconds for scans of the large
  tables it is about to write (10 to 60 seconds for other checkpoints, 20 for
  one that may defer but has deferred for long enough). A scan still running
  after that, or one that starts later, is waited for 50 ms with writers
  held. If a reader is all that keeps the delta out, or a copy of the table
  would have to wait for a reader of its base to be installed, the table is
  left as it was published: `checkpoint defers a collection a reader holds`.
  Every other collection is published.
- A table it copies is copied without holding its base. Once every copy is
  made, the base of each copied table is locked, within the same bounded
  wait, until the copy is installed: scans and cursors of that table wait for
  the index rebuild and the publication, not for the copy; a reader then
  holding the lock gets the copy dropped and the table deferred. A copied
  table that cannot be deferred (nothing of it was published since the store
  opened) is installed however long its reader takes, as without deferral;
  the checkpoint first releases every base it locked, since that reader may
  be waiting for one of them. A base that only a delta applied in place
  changed, or a first base of a table that never had one, is left as it is
  when a reader holds it: the old base (or none) and the resident rows read
  the same. A table without a base whose
  indexes are published is copied by the next checkpoint, never given a
  delta, so its data tree and indexes stay in step.
- That checkpoint does not cut the WAL, which holds the table's changes
  since its last publication. Recovery replays the whole WAL over the new
  catalog, as after a crash between a publication and its cut: a row's last
  WAL image wins.
- The next checkpoint writes all of the table's changes since its last
  publication as one delta and cuts the WAL.
- After three checkpoints in a row (or 15 minutes) that left the WAL uncut,
  whatever tables they deferred, the next ones wait up to 20 seconds for the readers
  before they hold any writer, and then defer again, with a warning.
- Every wait for a reader with writers held comes out of one budget per
  checkpoint (half a second): once it is spent, a
  table a reader still holds is deferred without waiting. With up to 20
  seconds of waiting for scans before, a checkpoint asked for over HTTP
  answers within the handler's 30 seconds however many tables readers hold,
  unless copying or staging a table takes longer.
- A table a checkpoint deferred is not the reason for a checkpoint by volume
  for 30 seconds: a cursor left open would otherwise make every statement
  take one. Once the WAL is nearly full, that is 5 seconds.
- Scans that overlap without a gap would keep the WAL for ever. After those
  three checkpoints or 15 minutes, and with three quarters of the WAL limit
  below used, a checkpoint makes new scans of the deferred tables wait: up to 8
  seconds for the running scans to end, and until it has written the tables. No
  scan waits longer than 10 seconds, and scans are kept waiting for at most a
  tenth of the time. Writes, reads that an index answers and statements inside
  a transaction never wait for this.
- Once the WAL reaches 256 MiB or a quarter of the store's resident memory,
  whichever is less, the next checkpoints wait up to 20 seconds for the reader
  before they hold any writer. If it still reads, the table is deferred again
  with a warning. The WAL then grows until the read ends: one table left out
  keeps the records of all of them. Recovery replays that WAL in parts, within
  the memory limit.

A checkpoint without the flag never defers: an operator's (`POST
/checkpoint`, gRPC, CLI, shutdown), and the ones a backup, a snapshot or a
fork takes, because they copy the data file and need every change in it. A
checkpoint by memory pressure never defers either: it must make resident
rows evictable. A store with a remote backend, a serverless WAL archive or a
writer lease never defers, since a snapshot of its data file follows every
checkpoint; its answer to the flag says `"deferral_available": false`.

Metrics: `reddb_checkpoint_reader_deferrals_total`,
`reddb_checkpoint_deferred_collections`, `reddb_checkpoint_deferred_wal_bytes`.

## WAL File

The WAL is stored alongside the main database file:

```
data/
  reddb.rdb       # Main database
  reddb.rdb.wal   # Write-ahead log
```

## Two-Phase Checkpoint Protocol

The checkpoint process is crash-safe via a two-phase protocol with a flag stored in the database header (page 0, offset 192):

```mermaid
sequenceDiagram
    participant Header
    participant WAL
    participant DB

    Note over Header: Phase 1: PREPARE
    Header->>Header: checkpoint_in_progress = true
    Header->>Header: checkpoint_target_lsn = last_lsn
    Header->>Header: fsync

    Note over WAL,DB: Phase 2: APPLY
    WAL->>DB: Write committed pages
    DB->>DB: fsync

    Note over Header: Phase 3: COMPLETE
    Header->>Header: checkpoint_in_progress = false
    Header->>Header: checkpoint_lsn = last_lsn
    Header->>Header: fsync

    Note over WAL: Phase 4: TRUNCATE
    WAL->>WAL: Truncate + write checkpoint marker
```

### Crash Recovery Scenarios

| Crash point | On recovery |
|:------------|:------------|
| Before PREPARE completes | Flag not set; WAL replayed normally |
| Between PREPARE and COMPLETE | Flag detected; WAL replayed from scratch (idempotent) |
| After COMPLETE, before TRUNCATE | checkpoint_lsn updated; WAL replayed and truncated |
| After TRUNCATE | Clean state, nothing to recover |

The key insight: page writes are **idempotent** (last-write-wins), so replaying the WAL after a partially-applied checkpoint is always safe.

---

## Grouped Durability Internals

The `WalDurableGrouped` mode (the default since the 04-17 perf push)
coalesces fsyncs across concurrent writers without serialising them
on the WAL writer mutex.

### Lock-free append queue

Writers enqueue pre-encoded blobs into a `WalAppendQueue`. Each
enqueue assigns an LSN range (`next_lsn .. next_lsn + blob.len()`)
and pushes under a single mutex — reservation and push are atomic,
so the drain loop never sees holes. The blob is built outside every
lock.

```
writer_a ──encode──► enqueue(blob_a) ──► LSN=[100,300)
writer_b ──encode──► enqueue(blob_b) ──► LSN=[300,550)
writer_c ──encode──► enqueue(blob_c) ──► LSN=[550,700)
                                       │
                        drain_sorted() ▼
                                  append+fsync once
                             durable_lsn = 700
                             (all three waiters wake)
```

### Group-commit coordinator

A dedicated background thread waits on a condvar until writers have
pushed enough data past the current durable LSN, then drains the
queue (all contiguous entries), appends every batch to the WAL
file, fsyncs **once**, and advances the durable LSN. Waiters block
on the same condvar and wake the moment their own target LSN
becomes durable.

### Batched bulk inserts

Bulk inserts emit a single WAL action carrying every row, so a
10k-row bulk produces one WAL record, not 10k. Replay iterates the
inner records under the same transaction id.

### Truncate invariant

After a checkpoint completes, the WAL truncates back to its header
offset, unless it deferred a table a reader holds (see above): then
nothing is cut until a later checkpoint publishes that table. The durability state **and** the append queue's LSN cursor
reset together to the post-truncate position. Both live in the same
byte-offset space — resetting only the WAL leaves the queue
handing out LSNs in the old range, and every subsequent writer
blocks forever waiting on a target the drain loop can never reach.
A regression guard in the rpc_stdio test suite catches any future
drift.

---

## Durability Guarantees

| Mode | Durability | Performance |
|:-----|:-----------|:------------|
| WAL-based (default) | All ACKed writes survive crash | High throughput |
| In-memory (no path) | None -- data lost on exit | Maximum performance |

### 7-Layer Defense

RedDB uses 7 layers of corruption defense:

1. **File lock** -- exclusive `flock` prevents concurrent writers
2. **Double-write buffer** -- `.rdb-dwb` protects against torn pages
3. **Header shadow** -- `.rdb-hdr` recovers corrupted page 0
4. **Metadata shadow** -- `.rdb-meta` recovers corrupted page 1
5. **fsync discipline** -- all critical writes followed by `sync_all()`
6. **Two-phase checkpoint** -- crash-safe WAL application (described above)
7. **Binary store CRC32** -- V3 files have integrity footer + atomic rename

See [File Format Specification](/engine/file-format.md) for byte-level details.
