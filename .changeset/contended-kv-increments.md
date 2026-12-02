---
"@reddb-io/cli": patch
---

Share a durable WAL write among concurrent increments on the same ordinary KV key with the same expiry. Each caller still receives its own counter value.
