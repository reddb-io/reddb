---
"@reddb-io/cli": minor
---

Use `red server --role data` to accept only peer traffic on storage nodes. Upgrade routers first and configure the same peer inventory on every member. Routers can now serve gRPC Health and Query and forward sensor uploads to a fixed gateway. Both options are disabled by default.
