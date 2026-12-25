---
"@reddb-io/cli": patch
---

Fix a replica with single-file storage (`embedded`) that never switched to its new copy and kept showing old rows (B-566). If a new copy can't be opened, a replica now goes back to its previous database, writes the reason to the log and fetches another copy. With `REDDB_WAL_LANES` above 1, all logs of the old database leave with it.
