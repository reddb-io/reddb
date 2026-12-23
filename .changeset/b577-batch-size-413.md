---
"@reddb-io/cli": patch
---

An `INSERT` with more rows than `RED_MAX_BATCH_SIZE` allows now answers HTTP `413 Payload Too Large` and no longer `429 Too Many Requests`. Sending the same request again never helped; send fewer rows at a time.
