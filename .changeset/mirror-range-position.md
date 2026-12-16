---
"@reddb-io/cli": patch
---

Cluster hot mirrors now record the applied position of each range in the same WAL group as the batch that reached it, in the new system collection `red.cluster.range_cursor`. Nothing reads the position to make a decision yet. Wire protocols are unchanged.
