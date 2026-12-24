---
"@reddb-io/cli": patch
---

A condition that calculates with a `BIGINT` column compares exactly now (B-764). `WHERE big + 1 = 9007199254740994` rounded numbers above 9007199254740992 and could find the wrong rows, also in `DELETE` and `UPDATE`, in `JOIN … ON` and in `HAVING`. The same was true for `UNSIGNED` columns. Smaller numbers were always right.

If the result of such a calculation doesn't fit into a `BIGINT`, the statement is an error now ("arithmetic overflow"), as in PostgreSQL. Before, it went on with a rounded number.
