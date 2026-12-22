---
"@reddb-io/cli": patch
---

Compute aggregates, groups and window functions over arithmetic and `CAST` (B-381). On a single collection, `SUM(price * quantity)`, `MIN(-n)` and `COUNT(DISTINCT n % 2)` returned `NULL` or `0`, and `GROUP BY n % 2` returned no rows, all without an error. `ORDER BY` and `HAVING` can now also use a grouped expression, as in `GROUP BY UPPER(name) ORDER BY UPPER(name)`. Before, `ORDER BY` didn't sort by it and `HAVING` failed. Integer arithmetic in a query now also stays exact above 2^53.
