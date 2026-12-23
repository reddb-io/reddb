---
"@reddb-io/cli": patch
---

Apply every condition in the `ON` of an inner join. `JOIN u ON a.who = u.id AND
u.id = 2` read the value `2` as a column name and returned no rows, without an
error. `ON` of an inner join now takes the same conditions as `WHERE`, including
other operators, parameters, `OR` and parentheses, which were refused before.
`LEFT`, `RIGHT` and `FULL` joins, and joins with a graph, path or vector search,
refuse a value in `ON` instead of returning wrong rows.
