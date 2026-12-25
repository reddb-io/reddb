---
"@reddb-io/cli": patch
---

`DELETE` and `UPDATE` with `WHERE _entity_id = 1029` now change the row with that ID, as `SELECT * FROM t WHERE _entity_id = 1029` finds it. Before, they changed nothing and gave no error. `_entity_id` now means `rid` in every condition on one table: also with `IN`, `AND`, `>` and `NOT`. A table with a column of its own called `_entity_id` keeps using that column, now also for `SELECT * FROM t WHERE _entity_id = 5`.
