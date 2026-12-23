---
"@reddb-io/cli": patch
---

Fix repeated statements that used the values of an earlier one. RedDB reuses the stored form of a statement when only its values differ. For some statements it put a value in the wrong place, without an error, so the second run could read, change or delete the wrong rows. This affected `IN (SELECT ...)` and `NOT IN (SELECT ...)`, `LOWER(x) IS NULL` and other functions or comparisons before `IS NULL`, `DISTINCT ON`, a value in the select list before a subquery in `FROM`, joins with both `WHERE` and `HAVING`, and `NOT IN` with a `NULL`. RedDB now reuses a stored form only after checking that it takes other values correctly.

Fix a `WHERE` on a view that was ignored. It was always ignored when the statement used parameters such as `$1`, and otherwise when the statement was repeated with another value. The view then returned all its rows. Row policies, masks and tenant rules on the tables still applied.
