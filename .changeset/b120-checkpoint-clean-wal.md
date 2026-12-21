---
"@reddb-io/cli": patch
---

Ensure `RedDBRuntime::checkpoint()` flushes post-cut `project_sql_tables()` metadata updates and revalidated sealed projections cleanly so `checkpoint()` leaves zero pending WAL records before offline `scrub_paged` (`B-120`).
