---
"@reddb-io/cli": patch
---

Fix `WITH` queries being refused for users who have rights on single tables. A `WITH` query now needs the rights to the tables that it reads, like the same query with a subquery in `FROM` (B-435).
