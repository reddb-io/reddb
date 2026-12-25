---
"@reddb-io/cli": patch
---

Large loads: every row of a checkpoint is prepared while writers run. Until now most rows of 1 KB were read and compared with the log while writers waited.
