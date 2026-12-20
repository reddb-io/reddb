---
"@reddb-io/cli": patch
---

Preserve undeclared custom fields on `FLEXIBLE` and `DYNAMIC` tables during `SELECT *` point, `IN`, and range-limit fast-path lookups both live and after checkpoint/cold reopen (`B-40`), with zero overhead on columnar rows.
