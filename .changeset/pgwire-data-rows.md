---
"@reddb-io/cli": patch
---

Reuse the PostgreSQL DataRow buffer across result rows and honor binary result formats for direct SELECT projections on tables with declared columns.

Keep PGWire text and binary parameters consistent for OID and REAL. Reject out-of-range SMALLINT and INTEGER inputs and report invalid hexadecimal BYTEA and UUID text as input errors.

Node.js applications using the JavaScript driver `pg` 8.23.1 should keep its default text results. Its optional binary decoder can return incorrect integers.
