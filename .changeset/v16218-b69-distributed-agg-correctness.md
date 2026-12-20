---
"@reddb-io/cli": patch
---

Fix distributed SQL aggregation correctness across sharded clusters (`B-69`): narrow the `COUNT(*)` scatter shortcut strictly to literal `COUNT(*)` while preserving explicit output aliases and multi-owner `OFFSET`/`LIMIT`, route `COUNT(col)`/`COUNT(NULL)` accurately without misclassifying non-`*` args as `CountStar`, resolve `ORDER BY` expressions against projected group keys and aggregates before display aliases (rejecting unresolved sort keys fail-closed), return explicit unsupported errors for unsupported distributed shapes (`COUNT(DISTINCT ...)`, `HAVING`, etc.) instead of misleading ownership-change errors, and strictly validate partial-aggregate wire contracts and typed slots before merging.
