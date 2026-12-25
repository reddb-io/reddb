---
"@reddb-io/cli": patch
---

A materialized view can be refreshed after an `ALTER TABLE` on it, such as `ENABLE ROW LEVEL SECURITY` or `ADD COLUMN`. Before, every later `REFRESH`, also a scheduled one, was refused with "has the name of a collection that existed first", so the view kept its old rows. A view that is already in this state is refreshed again after the update, unless somebody wrote rows into it. That one needs `DROP MATERIALIZED VIEW`, `DROP TABLE` and `CREATE MATERIALIZED VIEW` (B-972).

The same happened from the second `REFRESH` after a `DROP TABLE` on a materialized view.
