---
"@reddb-io/cli": minor
---

Buffered HTTP and HTTPS requests now share a bounded worker pool and wait in the same execution queue as other server protocols. Workers take requests directly when available, preserving the reserved slot for latency-sensitive operations. Enable `reddb::http::query=trace` to inspect query timing without logging SQL text in these events. Under heavy cache traffic, short SQL queries can see higher p99 latency. Storage formats and wire protocols are unchanged.
