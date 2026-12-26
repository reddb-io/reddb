---
"@reddb-io/cli": patch
---

A query for a time range or for the newest points of a `CREATE TIMESERIES` table reads only the saved points near that time. Before, it read all points of the table.
