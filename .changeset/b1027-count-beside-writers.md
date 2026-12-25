---
"@reddb-io/cli": patch
---

`COUNT`, `SUM`, `GROUP BY` and the other aggregates with a condition on an indexed column keep using the index while other clients change the table. Before, one change beside the query made it read the whole table (B-1027).
