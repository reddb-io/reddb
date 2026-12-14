---
"@reddb-io/cli": patch
---

Reuse the PostgreSQL DataRow buffer across result rows and honor binary result formats for direct SELECT projections on tables with declared columns.

Node.js applications using the JavaScript driver `pg` 8.23.1 should keep its default text results. Its optional binary decoder can return incorrect integers.
