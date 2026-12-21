---
"@reddb-io/cli": patch
---

fix(cluster): align unaliased distributed aggregate column names with standalone SQL output (`count(*)`, `count(col)`, `count()`, `sum(col)`, `avg(col)`, `min(col)`, `max(col)`) while preserving explicit `AS` aliases.
