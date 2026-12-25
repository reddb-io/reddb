---
"@reddb-io/cli": patch
---

Fix `MIN` and `MAX` over a `JOIN` being refused in some forms of the query: with an expression as argument, with `HAVING` or `FILTER`, and for users with limited rights when a table has a masked column (B-549).
