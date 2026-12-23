---
"@reddb-io/cli": patch
---

Fix replicas that stopped after a write larger than 1 MiB. The primary now sends such a record in its own message, and refuses an item that is too large for one gRPC message (about 30 MiB by default) before it saves it. The replica also logs why its stream failed. Update the primary and its replicas: both sides need this fix.
