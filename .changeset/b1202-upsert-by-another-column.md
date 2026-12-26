---
"@reddb-io/cli": patch
---

In a cluster, `INSERT ... ON CONFLICT (column) DO UPDATE` is refused if the conflict columns don't include the one that places the rows, usually `id` (B-1202). The server of the new row ran it before, but the row to update could belong to another server: its copies then had different values, or both rows were stored. `ON CONFLICT (id) DO UPDATE`, `DO NOTHING` and a single server work as before.
