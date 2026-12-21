---
"@reddb-io/cli": patch
---

Reject RedWire queue wait and subscribe requests before dispatch on read-only sessions, preventing queue lease claims and WAL mutations (B-121).
