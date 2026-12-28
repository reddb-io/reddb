---
"@reddb-io/cli": patch
---

Reuse a bounded time-series dictionary for tag filters and sample reads. Dictionary changes invalidate cached matches, including previously missing tags.
