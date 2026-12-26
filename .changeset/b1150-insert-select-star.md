---
"@reddb-io/cli": patch
---

`INSERT INTO ... SELECT *` stores each value in the right column. Two cases are repaired. With `SELECT *` from another `SELECT` or a `WITH` query, values could end up in the wrong column without an error. `INSERT INTO b SELECT * FROM a` was refused, or stored system fields of the rows if the number of columns happened to be the same; it now copies the declared columns of `a` in their order. The statement is refused and asks for the names of the columns when their order isn't known, as with documents, a `JOIN` or a `UNION`, and when a row has a value in a field that its table doesn't declare. A source without rows inserts nothing.
