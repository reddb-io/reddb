---
"@reddb-io/cli": patch
---

Two `ENUM` columns with different lists of values no longer match by their place in the list. `… ON a.status = b.status` joined `new` with `paid`, a subquery or `DELETE … USING` could pick the wrong rows, and `INSERT … SELECT` or `UPDATE … FROM` stored another value. `UNION`, `CASE` and `COALESCE` put two lists into one column, and a `CHECK` or a foreign key could connect them. Such a statement is now an error that names a way out, as in PostgreSQL. Tables that already have such a foreign key still open, read and write as before. Columns with the same list work as before, also when one list only adds values at its end.
