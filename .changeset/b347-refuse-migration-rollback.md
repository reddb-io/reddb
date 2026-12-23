---
"@reddb-io/cli": patch
---

`ROLLBACK MIGRATION` is now always refused and changes nothing. It could also remove rows that others had written to versioned tables since the previous commit. To undo a migration, write a new one that reverses the change. If you used `ROLLBACK MIGRATION` on a database with versioned tables, compare those tables with a backup.
