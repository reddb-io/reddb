---
"@reddb-io/cli": patch
---

A statement that is refused for missing rights now has the gRPC status `PERMISSION_DENIED`. Before, it was `INTERNAL` (B-395).
