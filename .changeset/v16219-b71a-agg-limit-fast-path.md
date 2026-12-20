---
"@reddb-io/cli": patch
---

Enable `LIMIT` and `OFFSET` pagination (and projected group/aggregate `ORDER BY` clauses) on the single-column numeric and elastic grouped aggregate fast path (`B-71a`), applying exact `OFFSET`/`LIMIT` trimming after global sort/merge and materialization-limit enforcement while preserving `HAVING`, `NULL` ordering, negative/overflow sum, and error parity with the generic aggregate executor.
