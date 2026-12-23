---
"@reddb-io/cli": patch
---

`red restore` now returns exit code 1 when the dump had passwords or secrets, because a dump doesn't contain them. It leaves these fields empty, lists them at the end, and says that the rows are already in the database. Before, it could store `***` as if it were the value.

`red dump` now also counts secrets inside arrays in its warning.
