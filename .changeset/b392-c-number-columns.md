---
"@reddb-io/cli": patch
---

A column named `c` plus a number, such as `c1`, is now read by its name. Before, `c1` meant the second value of the row, so `SELECT`, `COUNT(*)`, `GROUP BY`, `UPDATE` and `DELETE` could test another column, and `DELETE FROM t WHERE c1 = 'x'` could remove the wrong rows.
