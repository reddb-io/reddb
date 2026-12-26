---
"@reddb-io/cli": patch
---

In a cluster, a large `INSERT` could return an uncertain result because its copies received only part of the statement. The owner now tracks the rows it inserted and the copies wait for the complete batch for their range before applying it. Upgrade all servers before relying on large batches (B-1242).
