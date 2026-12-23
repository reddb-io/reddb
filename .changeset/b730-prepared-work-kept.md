---
"@reddb-io/cli": patch
---

A checkpoint now uses the work it prepared before it stops the writers. Before, it threw all of this work away when other transactions were open than during the preparation. With several clients that update rows or write documents or keys, that was nearly always the case. Writes wait less for a checkpoint.
