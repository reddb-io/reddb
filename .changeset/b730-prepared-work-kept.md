---
"@reddb-io/cli": patch
---

A checkpoint now uses the work it prepared before it stops the writers. Before, it threw this work away whenever another transaction was open than during the preparation. While documents or keys were written, that was always the case. Writes wait less for a checkpoint.
