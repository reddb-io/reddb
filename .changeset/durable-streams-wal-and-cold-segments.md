---
"@reddb-io/cli": patch
---

Accelerate Durable Streams and WAL durability on Linux (`ext4`/`xfs`) with 4 KiB fresh-sector `O_DIRECT | O_DSYNC` V4 WAL waves, immediate OS page-cache WAL writes with off-lock background `fdatasync` for `REDDB_DURABILITY=everysec` (preserving committed events across `SIGKILL`), and bounded cold-segment `SegmentArena` residency with lean stream indexing.
