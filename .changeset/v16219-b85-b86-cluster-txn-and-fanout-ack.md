---
"@reddb-io/cli": patch
---

Fail closed before local or mirror mutation on unsupported explicit multi-statement cluster write transactions (`BEGIN`/`COMMIT`/`ROLLBACK`) with abort-only session fencing until `ROLLBACK`, and replicate durable `FANOUT` consumer-group ACK/ACK BATCH/SEEK progress (watermark and out-of-order confirmed message IDs in `red.queue.meta`) atomically across cluster mirrors with monotonic epoch/sequence fencing and quorum enforcement.
