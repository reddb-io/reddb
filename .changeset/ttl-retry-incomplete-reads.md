---
"@reddb-io/cli": patch
---

Expiration now leaves a batch pending for retry when RedDB cannot read a candidate, its incident edges or its shard ownership. A missing row no longer stalls a one-row sweep or clears the replacement row’s deadline.
