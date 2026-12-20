---
"@reddb-io/cli": patch
---

Add first-class SQL `STRICT`, `FLEXIBLE` (`SEMI_STRUCTURED`), and `DYNAMIC` schema-mode DDL (`CREATE TABLE ... STRICT|FLEXIBLE`, `WITH (strict|flexible|schema_mode = ...)`, `ALTER TABLE ... SET STRICT|FLEXIBLE|SCHEMA_MODE = ...`), enforce strict column admission on `CREATE INDEX`, preserve custom fields alongside `VIRTUAL` generated columns in `SELECT *` and universal queries, and track observed custom fields durably across paged cold reopens so sparse custom-field predicates evaluate missing fields to `NULL` without masking genuine column typos.
