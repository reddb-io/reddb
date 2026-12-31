---
"@reddb-io/cli": patch
---

Run session cleanup, disk monitoring, and configuration watching on the server's existing Tokio runtime. Failed startup and server shutdown no longer leave those workers running.
