---
"@reddb-io/cli": patch
---

Fix `MATCH ... WHERE` conditions that found no node or every node:

- `STARTS WITH`, `ENDS WITH` and `CONTAINS` worked only the first time. When the statement ran again, they matched nothing, and with `NOT` in front they matched everything.
- A function, arithmetic, `ILIKE`, `IS DISTINCT FROM` or a value on the left side (`LOWER(a.name) = 'alice'`, `a.age + 1 > 30`, `10 = a.age`) never matched, and with `NOT` in front it matched everything.
- A subquery in the condition gave the same wrong answers. It is now refused with an error.
