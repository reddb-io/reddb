---
"@reddb-io/cli": patch
---

A query that joins three tables and selects one row by its integer primary key can now use that condition during the first inner join. For example, when joining orders to customers and regions, `WHERE c.id = 41` can find that customer's orders through the index on `orders.customer` before joining the regions.
