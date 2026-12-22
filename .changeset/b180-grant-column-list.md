---
"@reddb-io/cli": patch
---

`GRANT` accepts a column list only for `UNMASK`. Earlier versions ignored the list for other privileges and granted the whole table, so review such grants (B-180).
