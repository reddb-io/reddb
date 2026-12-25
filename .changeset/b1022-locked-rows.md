---
"@reddb-io/cli": patch
---

A client that has locked a row with `SELECT … FOR UPDATE` no longer stands still for up to five seconds while others wait for that row. The others held the locks of the table, or all execution slots of the server, that the client needed to go on, and most of them then got the error `could not obtain row lock`. An `UPDATE` with constant values in a transaction now waits for a locked row too, instead of failing at its `COMMIT`. An `UPDATE` or `DELETE` of many rows gets its turn beside many clients that each lock one of them for a moment. (B-1022)
