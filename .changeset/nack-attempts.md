---
"@reddb-io/cli": patch
---

A WORK queue now counts a delivery once, even when the consumer sends `QUEUE NACK`. With `MAX_ATTEMPTS 3`, a job can be delivered three times before it is dropped or moved to the dead-letter queue. Previously the second delivery already reported `delivery_count = 3` and a second NACK ended retries. This does not restore dropped jobs or reset attempts already recorded.
