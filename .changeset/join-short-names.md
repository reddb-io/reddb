---
"@reddb-io/cli": patch
---

A `JOIN` whose `WHERE` names a column without its table, as in `SELECT total, name FROM orders JOIN customers ON customer = customers.id WHERE region = 'north'`, now reads the other table through its index, as it already did for `customers.region`. This needs a column that only one of the two tables has.
