---
"@reddb-io/cli": patch
---

Queries with an index on a time series find every point again. On a server that keeps all rows in memory, as a primary and its replicas do, an index on the metric, the time or the value had no entries for points stored before `CREATE INDEX`. After a restart, an index on any column of a time series lacked the older points, and on a replica it lacked new ones. A query such as `WHERE metric = 'cpu'` left these points out. The points themselves were never lost, and the indexes are complete after the next start. (B-1032)
