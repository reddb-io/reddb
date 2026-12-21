---
"@reddb-io/cli": patch
---

Extend compiled prepared point-lookup `SELECT` fast paths (`FastPointLookupPlan` and `ReddbStmt`) to `DOCUMENT` collections as well as `TABLE` collections, projecting `RDOC` fields directly into typed binary columns on `ReddbStmt` without AST cloning, `StatementExecutionFrame`, `UnifiedRecord` boxing, or JSON round-trips while preserving MVCC transaction visibility, DDL/index invalidation, RLS, and dynamic PII masking guards.
