---
"@reddb-io/cli": patch
---

**A subquery that reads the same table under an alias:** in `DELETE FROM emp WHERE (SELECT COUNT(*) FROM emp b WHERE b.boss = emp.id) = 0`, `emp.id` was read from the row of the subquery and not from the row being checked. The statement could then change, delete or return the wrong rows. Now `emp.id` always means the outer row. In the `SELECT` list and in `EXISTS`, such a subquery gives the right result for each row. In other `WHERE` conditions it is refused with an error before any row changes, like every other subquery that uses the outer row. A subquery that doesn't use the outer row works as before.
