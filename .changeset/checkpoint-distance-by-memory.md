---
"@reddb-io/cli": patch
---

Faster loads on servers with more than 256 MB of memory. While a large table gets nothing but new rows, a checkpoint now begins after more of them, so there are fewer checkpoints: after 16,384 rows with a memory limit up to 256 MB as before, and after up to 65,536 from 1 GB on. After an `UPDATE` or a `DELETE` the table keeps the shorter distance until its next checkpoint. An `INSERT` no longer waits for a checkpoint because of the rows of the other clients, unless these are as many as a whole checkpoint is planned for.
