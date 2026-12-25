---
"@reddb-io/cli": patch
---

Other connections see all changes of a transaction or a statement at the same moment. Before, a query that ran while a transaction with a `SAVEPOINT` was committing could see a part of its changes. The same happened with an `UPDATE` of many rows outside a transaction. Reports that add up a column could be wrong for that moment.

An `UPDATE` of more than 2,048 rows that breaks a `UNIQUE` rule changes nothing. Before, it could return the error and still keep the first 2,048 changes.
