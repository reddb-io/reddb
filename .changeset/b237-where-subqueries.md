---
"@reddb-io/cli": patch
---

Run subqueries in the WHERE of an UPDATE and of ON CONFLICT DO UPDATE. They were never run before, so `NOT IN (SELECT ...)` changed every row and `IN (SELECT ...)` changed none. SELECT, UPDATE and DELETE now pick the same rows when a subquery returns NULL or nothing, and an unqualified column that only the outer table declares is refused instead of being read as NULL.
