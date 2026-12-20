---
"@reddb-io/cli": patch
---

Add first-class Dynamic PII Column Masking (`MASKED WITH`), `ALTER TABLE ... ALTER COLUMN ... ADD/SET/DROP MASKED`, durable catalog persistence, column- and table-scoped `GRANT/REVOKE UNMASK` RBAC privileges, and anti-oracle read-path enforcement across `SELECT`, expressions, `WHERE`, `GROUP BY`, `JOIN`, CTEs, and `RETURNING` with zero overhead on unmasked tables.
