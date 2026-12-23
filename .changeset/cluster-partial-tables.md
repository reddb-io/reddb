---
"@reddb-io/cli": patch
---

**In a cluster, a `JOIN`, `WITH`, `UNION`, view or subquery that would read only a part of a table is now refused.** When a table has fewer copies than the cluster has servers, no server has all of its rows. A `JOIN`, `WITH`, `UNION`, view, derived table or subquery on such a table used only the rows of the server that got the statement, without an error: answers missed rows, and a `DELETE` or `UPDATE` with a subquery could change the wrong ones. These statements are now refused, and the message names the table. Read each table with its own `SELECT`, which reads every server, and combine the rows in your application.

Statements that were right still work: every statement on tables with a copy on each server, and `IN`, `NOT IN`, `EXISTS` and `NOT EXISTS` that compare the keys by which both tables are distributed (for `NOT IN`, their primary keys). Two things aren't checked yet on a table or collection with fewer copies than servers. A window function (`OVER (...)`) on one table still counts the rows of each server on its own. A vector search still searches only the vectors of the server that is asked. Nothing changes for a single server or for a primary with replicas.
