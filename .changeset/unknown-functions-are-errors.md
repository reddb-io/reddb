---
"@reddb-io/cli": patch
---

A call of a function that does not exist, or with a wrong number of arguments, is now an error in every statement and in every place an expression can stand, before a row changes. Until now only the `SELECT` list was checked, and elsewhere the call had no value: `DELETE FROM t WHERE NOT (no_such_function(n) = 1)` deleted every row, and an `UPDATE` with such a condition changed every row.

A condition that can't be evaluated is also an error, in `SELECT`, `UPDATE`, `DELETE` and `JOIN`: a function gets an argument of a type that it doesn't take, or a `CAST` or a calculation inside its arguments fails. Before, this counted as "not true", and `NOT (…)` around it took every row. `NULL` in a condition now only comes from a `NULL` value, or from a function that answers `NULL` when it finds nothing, such as `JSON_EXTRACT`. Such a comparison is unknown, also inside `NOT (…)`, and matches no row.

A document field has no declared type. When one document holds another type there, such as `name = 5` for `SUBSTR(name, 1)`, the condition is unknown for that document only: it matches neither the condition nor its opposite. This also holds for `CAST` and calculations, which stopped the whole statement before.

A row policy with such a call, stored by an earlier version, still lets the database open. It admits no row until you replace it, and the server log names it.
