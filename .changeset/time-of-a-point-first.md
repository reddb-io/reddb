---
"@reddb-io/cli": patch
---

A query for a time range of a `CREATE TIMESERIES` table tests the time of each point first. Points outside the range no longer cost as much as those inside.
