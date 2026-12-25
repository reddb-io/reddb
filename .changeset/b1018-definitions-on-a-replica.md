---
"@reddb-io/cli": patch
---

A replica, and a primary set to read-only, refuse `CREATE` and `DROP VIEW`, `REFRESH MATERIALIZED VIEW`, `CREATE` and `DROP SCHEMA`, `CREATE` and `DROP SEQUENCE`, and `CREATE MIGRATION`. They accepted these statements before, and a replica then differed from its primary.
