---
"@reddb-io/cli": patch
---

Faster loads on servers with more than 256 MB of memory. On a large table a checkpoint now begins after more changed rows, so there are fewer checkpoints: after 16,384 with a memory limit up to 256 MB as before, and after up to 65,536 from 1 GB on. An `INSERT` no longer waits for a checkpoint because of the rows of the other clients, unless these are as many as a whole checkpoint is planned for.
