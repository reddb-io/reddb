---
"@reddb-io/cli": patch
---

A server that writes a lot no longer becomes slow for minutes. Once a table had about 100,000 row versions without a checkpoint, its statements spent most of the processor time counting changed rows for a checkpoint that could not use the count. In the worst case 35,000 statements a second fell to a few hundred.
