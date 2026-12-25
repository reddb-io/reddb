---
"@reddb-io/cli": patch
---

A read by key over RedWire that needs the disk, or a large row, no longer holds up other connections. It ran on a thread that serves many of them.
