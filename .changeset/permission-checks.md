---
"@reddb-io/cli": patch
---

Table rights, column policies, row policies, tenancy and masks now apply in more places. A read that would return a denied column is refused: name the columns you need.
