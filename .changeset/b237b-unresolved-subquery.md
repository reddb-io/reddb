---
"@reddb-io/cli": patch
---

A subquery that reaches a row test before it ran is now an error. It used to count as "no value", so conditions with `NOT` or `<>` accepted every row.
