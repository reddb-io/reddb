---
"@reddb-io/cli": patch
---

Add opt-in same-cut in-flight aggregate deduplication (`runtime.dashboard_dedupe.mode = 'off' | 'shadow' | 'enabled'`, strictly default `'off'`) with full scope/MVCC/DDL/tenant/principal/RLS/masking/volatility/TTL isolation, anti-livelock pinned-cut completion, RAII cancellation/drop cleanup, and Prometheus metrics (`B-84a`).
