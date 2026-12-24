---
"@reddb-io/cli": patch
---

`red delete <collection> <rid>` deletes the item (B-654). Before, it answered `ok (0 rows affected)` and deleted nothing. If you deleted data with it, check whether the data is still there. When no item has this `rid`, the command now ends with an error.

Over gRPC, `SELECT * ... WHERE rid = N` returns the same JSON as the same `SELECT` without a condition (B-655). Before, the answer for a document was not valid JSON, and columns of some types, such as `BIGINT`, `DATE` and `UUID`, were `null`. The stored data was right.
