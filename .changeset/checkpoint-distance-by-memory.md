---
"@reddb-io/cli": patch
---

Faster steady writes on servers with more than 1 GB of memory. A checkpoint of a large table now begins after more changed rows, so there are fewer of them: after 16,384 with a memory limit up to 1 GB as before, and after up to 65,536 from 4 GB on.
