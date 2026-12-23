---
"@reddb-io/cli": patch
---

Constants in a select list keep their value and type (B-460). `'007'` no longer becomes 7, `''` no longer becomes `NULL`, and `n / 2.0` keeps its fraction, also in `GROUP BY`, `HAVING`, `ORDER BY`, functions, subqueries and `INSERT ... SELECT`. `UPDATE` and `ON CONFLICT DO UPDATE` accept such constants in a subquery again.

Two changes that an application can notice:

- A column without `AS` that gets its name from such a constant can have a new name. `(SELECT '007')` gave `LIT:7` and now gives `LIT:007`. Very large and very small decimals, such as `1e20`, change their name too.
- In a `JOIN`, a constant without `AS` in the select list has its value. It was `NULL`.
