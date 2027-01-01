---
"@reddb-io/cli": patch
---

HTTP queries now return 503 `range_unavailable` when a peer lacks the requested range and rejects the forwarded query before execution. The Rust cluster client retries this response only for explicitly idempotent requests. An unknown outcome after dispatch still returns 504 `forward_uncertain`.
