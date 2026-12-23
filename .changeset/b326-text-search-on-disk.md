---
"@reddb-io/cli": patch
---

`SEARCH TEXT` finds rows on disk again. From v1.61.0 to v1.62.23 it only searched rows in memory, so after a checkpoint or a restart it could return nothing, without an error.
