---
"@reddb-io/cli": patch
---

The RedWire calls `BulkInsertPrevalidated` and `BulkStreamStart` to `BulkStreamCommit` keep the rules of the table, as every other insert does. For a table without a primary key or a unique column they stored rows that `NOT NULL`, `CHECK` or the type of a column refuses, and they did not fill in a `DEFAULT`. (B-1075)
