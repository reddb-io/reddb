# Cluster Range File Layout

Status: accepted (partially implemented)

RedDB multi-writer clusters organize local physical storage by shard/range, not by
whole collection, so ownership, repair, movement, and recovery share the same
operational unit.

## Decisions

**Cluster storage is physically range-oriented.** Each data member stores the
ranges it owns or replicates in a range file layout rather than a whole-collection
file layout. A small collection may still have one range, but the physical unit is
the range.

**Each range is a directory.** A range directory contains separate data, index, and
append-only segment files as needed. This keeps range movement operationally
bounded while preserving file-level separation for indexes and segment-based
models.

**A cluster node still uses one physical WAL per store.** WAL records carry range,
collection, index, transaction, term/epoch, and LSN identity. RedDB does not split
the physical WAL per range in the first cluster storage design.

**Move-range copies a physical snapshot before logical catch-up.** During a range
move, the target first copies a checkpoint/snapshot of the source range directory,
then catches up through the logical range-indexed stream. Only after catch-up does
the ownership catalog advance the epoch and move write authority to the target.

**Initial range repair uses full rebootstrap.** When a range replica is corrupt or
too stale to repair cheaply, the first implementation cut quarantines the local
range copy and rebootstrap it from a healthy owner using the same physical range
snapshot plus logical catch-up shape. Future repair may replace individual blocks
or segments by checksum when the manifest/checksum machinery is mature enough.

## Considered Options

- **Range directories.** Chosen because range ownership is the unit of write
  authority, failover, movement, and repair.
- **Whole-collection files in cluster storage.** Rejected because one collection
  may span multiple owners and moving a range should not require moving unrelated
  ranges from the same collection.
- **One monolithic file per range.** Rejected because it loses useful separation
  between data, indexes, and immutable append-only segments.
- **WAL per range.** Rejected because it sacrifices the simple sequential append
  path and complicates cross-range ordering; range filtering belongs in WAL
  records and logical stream indexes.
- **Logical rebuild from scratch for range movement.** Rejected because it is too
  slow for large ranges compared with snapshot plus delta catch-up.
- **Fine-grained block/segment repair in the first cut.** Deferred because full
  range rebootstrap delivers correct recovery with less implementation surface.

## Consequences

- Cluster backup/repair/movement tooling must understand range directories.
- The operational manifest and shard ownership catalog must connect logical
  range identity to local physical range directories.
- WAL records need enough identity to drive range-indexed replay and catch-up.
- Collection-level queries in cluster mode must resolve through ownership/range
  metadata rather than assuming one physical collection file.
- Repair tooling needs a quarantine path for broken local range directories and a
  rebootstrap path from a healthy owner.

## Implementation Status

- **Shipped:**
  - Single shared physical WAL per cluster data node with range-tagged
    `ChangeRecord`s (`range_id`, `term`, `ownership_epoch`).
  - Range-directory on-disk layout for cold-tier Reed-Solomon `k+m` erasure
    archive shards (`<node_data_dir>/archive_shards/<collection>/range_<id>/<archive_id>/shard_<idx>.rds`,
    `RDES` v1 envelope with per-shard and payload CRC32) in
    `crates/reddb-server/src/cluster/erasure.rs` and `live_coordinator.rs`.
  - Self-contained physical single-range `RDAR` v1 backup/restore
    (`POST /cluster/range/backup`, `POST /cluster/range/restore`), local range
    quarantine (`quarantine_local_range_rows`), isolated single-range repair,
    and fenced binary snapshot `BackfillRange` + logical catch-up.
  - Automatic asynchronous eviction of unowned range rows when a node leaves a
    range replica set (`evict_range_if_unowned`).
- **Remaining:** splitting the hot-tier mutable `.rdb` store itself into
  separate per-range `.rdb` data/index files (today hot-tier ranges share the
  node's `.rdb` while cold archive shards and physical range backups are
  strictly per-range files/directories).
