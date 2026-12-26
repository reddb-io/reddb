---
"@reddb-io/cli": patch
---

Detailed scatter-write uncertainty errors now survive cluster forwarding and return HTTP 504 with `code: "forward_uncertain"` instead of falling back to HTTP 400 (B-1251).
