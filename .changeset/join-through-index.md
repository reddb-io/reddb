---
"@reddb-io/cli": patch
---

A `JOIN` is much faster when one side has few rows and the other table has an index on the join column (B-690). `SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 42` read all orders. It now reads the one customer first, and then only the orders of that customer, through the index. This also works for `LEFT JOIN` and `RIGHT JOIN` when the side that keeps all its rows is the small one. Both columns need the same kind of type: whole numbers, `TEXT` or `UUID`. The rows are the same as before. A `JOIN` without `ORDER BY` can list its rows in another order than before.
