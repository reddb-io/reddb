---
"@reddb-io/cli": patch
---

An inner join with `ORDER BY` on one integer column of the left table and a `LIMIT` can skip assembling rows that would fall outside the requested range. Ties still use the full row to preserve their order.
