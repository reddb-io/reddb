---
"@reddb-io/cli": patch
---

On a primary, new rows of an `INSERT`, points, nodes, edges, vectors, documents and removed rows now reach the disk together with their records for the replicas, in one write. A crash keeps both or neither, and the statement waits for the disk once instead of twice. (B-886)
