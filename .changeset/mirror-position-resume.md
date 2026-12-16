---
"@reddb-io/cli": patch
---

A restarted cluster hot mirror can now be admitted again from the position it recorded with its last batch. The owner matches that position against the WAL it still retains and sends only the records that follow, so neither node reads the range. The content comparison remains the fallback. The mirror position now also stores the payload hash of its last record, and an eviction of range rows clears it. `ClusterRangeWalRequest` and `ClusterRangeWalReply` gain optional fields.
