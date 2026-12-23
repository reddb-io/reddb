---
"@reddb-io/cli": patch
---

Constants in a select list keep their value and type (B-460). `'007'` no longer becomes 7, `''` no longer becomes `NULL`, and `n / 2.0` keeps its fraction, also in `GROUP BY`, `HAVING`, `ORDER BY`, functions, subqueries and `INSERT ... SELECT`. `UPDATE` and `ON CONFLICT DO UPDATE` accept such constants in a subquery again.
