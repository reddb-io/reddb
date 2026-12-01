---
"@reddb-io/cli": patch
---

A query whose `WHERE` ends in expression predicates (`COALESCE(col, '') <= $1`, `UPPER(col) = 'X'`, `CAST`, `CASE`, arithmetic) no longer gives up the index: the plain conjuncts still pick the candidate rows through the paged BTREE, sorted or hash index, and the expressions are evaluated only on those candidates with the same evaluator, sort, limit and projection as the full scan. On 60k rows such a query went from ~700 ms to ~1.6 ms. Only pure functions qualify, and an expression under OR or NOT, before a plain conjunct, or without an indexed plain conjunct keeps the previous path.

A parenthesised predicate now ends before any following clause: `WHERE a = $1 AND (b IS NULL OR b <= $2) ORDER BY id LIMIT 10` used to fail with "Unexpected token: ORDER (expected: =, <>, ...)".
