---
"@reddb-io/cli": patch
---

`COUNT` and `SUM` over a time range that touches the newest time block of a hypertable, such as the last hour, read only the rows near both ends of the range. Before, they read every row of the table.
