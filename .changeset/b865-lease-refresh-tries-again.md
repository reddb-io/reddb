---
"@reddb-io/cli": patch
---

A server with a writer lease keeps accepting writes when a request to the remote store fails (B-865). It tries again until its lease ends. Before, one failed request made it read-only until a restart. It still stops at once when another server has the lease.
