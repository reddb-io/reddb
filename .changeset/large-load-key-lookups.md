---
"@reddb-io/cli": patch
---

Inserts and key lookups now keep using the primary key index when a load exceeds one million rows, including after crash recovery. This also applies to `UNIQUE` indexes created with `USING HASH`. An insert can still wait for a checkpoint. With three million rows and a 512 MiB memory budget, we measured waits of up to 25 seconds.
