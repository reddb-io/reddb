---
"@reddb-io/cli": patch
---

Replicas now include rows saved to disk when refreshing a collection and updating its indexes. A failed scan reports an error instead of treating an incomplete read as the full collection.
