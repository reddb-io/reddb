---
"@reddb-io/cli": patch
---

A server with a writer lease keeps accepting writes when it can't publish a snapshot to the remote store (B-867). The next checkpoint publishes again. Before, one failed upload, or a lost answer to one, made the server read-only until a restart. It still stops at once when another server has claimed the store. A first start also works again after an earlier first start failed while it wrote to the store.
