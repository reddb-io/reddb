---
"@reddb-io/cli": patch
---

A change or a removal of a row by its id (`PATCH` and `DELETE` over HTTP, gRPC and MCP) does what `UPDATE` and `DELETE` do. Before, a removal after an `UPDATE` of the same row said that the row was deleted, and the row stayed. A change beside an open transaction was confirmed and then lost with its `COMMIT`. In a transaction, a `ROLLBACK` did not take these calls back. A call that meets an open transaction on its row gets a conflict error now, and can be sent again. After an `UPDATE`, the row is also found without a read of the whole table.
