# Disk-full WAL recovery

Run locally:

```sh
cargo test -p reddb-io-server --test server_storage_wal wal_vfs::
cargo test -p reddb-io-server --lib disk_full_wal_recovers
```

These tests never fill the host disk. The VFS test limits writable bytes and
returns `StorageFull` after zero bytes or a partial prefix. It exercises both
buffered and larger direct WAL writes. After the first failure, appending,
syncing and truncating must fail, the durable LSN must not advance, and dropping
the writer must leave the WAL unchanged even after capacity returns.
An additional sync-failure case verifies that an uncertain full batch is retained
without advancing the acknowledged durable LSN, and the writer stays fenced.

The runtime test uses a test-only, per-writer fault at the real WAL buffer flush.
It runs SQL against a persistent PrimaryReplicaDev database with HASH and BTREE
indexes, in Strict and WalDurableGrouped modes, using both the default resident
factory and the disk-backed qualification factory. Across these 16 cases it
checkpoints the baseline, commits an MVCC update without checkpointing, then fails
single-row and multi-row INSERTs after zero or 17 bytes. It checks reads and rejects
another write and checkpoint in the failed process. After dropping the runtime
and exiting the child process, cold recovery
must retain the confirmed update and exclude the incomplete INSERT. Retrying on
the reopened database, checkpointing and reopening again must preserve the exact
rows. The disk-backed cases also run the persisted index completeness verifier;
both factories exercise cold HASH and BTREE queries before an unindexed scan.
Failed insert publication also removes the staged resident rows: a live scan
must not see an INSERT which returned a WAL error.

A failed `write_all` can have written an unknown prefix. The writer is therefore
fenced until close/reopen, even if free space becomes available immediately.
Recovery validates the WAL and handles an ordinary incomplete tail through the
existing recovery path. The operator must restore capacity and reopen before
retrying writes. No storage format changes are introduced.

Reference behavior: [PostgreSQL documents WAL disk exhaustion as a possible
PANIC/shutdown condition](https://www.postgresql.org/docs/16/disk-full.html).
[SQLite reports incomplete writes due to exhaustion as SQLITE_FULL](https://www.sqlite.org/rescode.html#full).
Here the conservative boundary is the failed WAL writer: stop further writes
and require recovery, rather than claiming that restoring space alone resolves
an unknown partial-write position.

This does not establish fault coverage for data-page writes, checkpoint metadata
publication, runtime recovery after fsync failures, embedded single-file WAL exhaustion, or all concurrent
writer interleavings. Those need their own injected boundaries. Nor does it imply
that every failed commit is absent: a full write followed by a failed durability
acknowledgement can have an uncertain outcome, which these partial-write cases do
not model.
