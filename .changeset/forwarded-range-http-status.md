---
"@reddb-io/cli": patch
---

HTTP queries now return 503 `range_unavailable` when a peer lacks the requested range and rejects the forwarded query before execution. The Rust cluster client retries this response only for explicitly idempotent requests. If another part of a batch may have executed, the server reports an uncertain outcome with HTTP 504.
