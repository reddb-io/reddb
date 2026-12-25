---
"@reddb-io/cli": patch
---

Faster loads on servers with more than 256 MB of memory. A checkpoint of a large table now begins after more new rows, so there are fewer of them: after 16,384 with a memory limit up to 256 MB as before, and after up to 65,536 from 1 GB on. Changes of rows that are already saved start one as early as before. An `INSERT` no longer waits for a checkpoint because of the rows of the other clients, unless these are as many as a whole checkpoint is planned for.
