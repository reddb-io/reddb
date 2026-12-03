# Index integrity and recovery

Run the functional fault scenarios locally:

```sh
cargo test -p reddb-io-server --test index_integrity_recovery
```

The suite injects checksum damage and removes a real persisted posting while
keeping its page checksum valid. It checks HASH and BTREE indexes after a
committed MVCC update and delete, then verifies all surviving field values and
the absence of deleted rows across two cold reopens after repair.
It also removes a whole derived tree while retaining the SQL definition and
requires cold boot to rebuild it, followed by a clean logical verification.

## Physical damage

For a closed, checkpointed paged database, `storage::compact::scrub_paged`
identifies damaged trees. `salvage_paged_indexes` writes a new database directory,
preserves the original bytes and retains index definitions for reconstruction.
It refuses collection-data corruption: rebuilding an index cannot recover a
damaged authoritative row. Do not replace the original until the recovered
database has been verified. Pending WAL recovery is a separate operation.

## Missing postings with valid checksums

A physical scrub cannot prove index completeness. The embedded runtime API
`runtime.verify_persisted_indexes("records")` compares the registered HASH/BTREE
checkpoint projections against their source generation and returns findings
with index names and reasons. It does not repair or mutate the database. It
also checks BTREE equality side indexes. Other index methods are rejected.

The pass examines persisted generations, not uncheckpointed WAL changes or
resident overlays. It uses bounded per-row workspace but can take
O(rows × indexes × log(postings)) time and holds the publication lock while
verifying an index; schedule it as an explicit maintenance operation. It does
not replace the physical scrub or certify all database structures.

After preserving the source and verifying the authoritative rows, the regression
rebuilds a non-unique index with `DROP INDEX by_org ON records` followed by its
original `CREATE INDEX` definition, checkpoints, and verifies again. Quiesce
writers for this operator workflow, particularly for UNIQUE indexes: DROP and
CREATE are separate operations, not an atomic repair. Keep the original index
definition, including uniqueness and column order. Checksum-damaged trees use
the isolated offline salvage workflow above.

## Legacy UUID UNIQUE columns

RedDB 1.46.0 could store a UUID literal as text. Two spellings of the same UUID
could then pass the same UNIQUE constraint. A persistent runtime now checks
declared UUID columns covered by a single-column uniqueness rule or unique
index during startup. It scans live rows, including the disk base and replayed
WAL. An unverified table takes one pass. Legacy text requires a second pass
to check for collisions with UUIDs already stored in binary.

A successful pass can certify the table's physical UUID representation, including
older row versions. With unchanged columns and uniqueness coverage, the next
open can reuse that certificate. Embedded checkpoints carry the mark inside the
checksummed snapshot only while the verified segment revisions still match.
A writable embedded close also writes a snapshot. Disk-resident paged tables
bind the mark to the sealed primary tree and publish it in the catalog. Pending
row overlays, an unavailable tree proof, and changes to the covered columns
require a new scan. A hidden legacy value prevents certification even if it
does not reserve a UNIQUE key today. The mark adds 36 bytes plus the table
name per verified table, with a shared four-byte header per snapshot or catalog.

Older files receive the ordinary scan on their first open. The extension is
optional and keeps the existing file version. Writers that omit the extension
leave the next reader to verify again. This certificate covers legacy UUID
representation. Independent index integrity checks still apply.

A standalone writer converts the affected rows in one WAL publication per
table, preserving their entity IDs, metadata and MVCC stamps. It restores the
table's indexes and checkpoints before accepting sessions. After process death,
the next writer can retry from the original rows or recover the committed batch.

A collision leaves the original rows readable. The operator log includes the
table, column, canonical UUID and both physical entity IDs. Embedded callers
can retrieve the first finding with `runtime.legacy_uuid_unique_diagnostic(table)`.
Scan the table to inspect both original spellings and export the records for
explicit reconciliation. Inserts, updates, deletes and destructive table DDL on
the affected table are fenced while other tables continue serving writes.
Invalid UUID values also require operator attention. A read-only open preserves
the source. A versioned table with legacy keys requires branch-aware repair.
For replicated stores, reconcile the files offline before starting replication.
