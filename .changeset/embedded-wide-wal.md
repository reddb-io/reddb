---
"@reddb-io/cli": patch
---

Reduce full snapshot rewrites during wide autocommits in native single-file databases. The WAL can reserve up to 16 MiB of headroom when a checkpoint already covers the batch. This can increase the amount of WAL replayed at startup. The file format and durability settings are unchanged.
