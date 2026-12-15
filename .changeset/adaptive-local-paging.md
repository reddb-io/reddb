---
"@reddb-io/cli": patch
---

New standalone local databases use bounded disk paging by default. Keep the WAL support directory with the database. Existing snapshots and unprepared native files retain their previous format. The runtime adjusts cache targets and checkpoint work as memory pressure changes. Inspect the active mode and working set percentage in `red.stats`.
