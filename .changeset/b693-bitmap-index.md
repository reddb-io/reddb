---
"@reddb-io/cli": patch
---

`CREATE INDEX … USING BITMAP` now creates a `HASH` index. Until now no query read a `BITMAP` index: it only cost memory and time for every write. An existing one becomes a `HASH` index when this version opens the database, and `SHOW INDEXES` shows it as `hash`.

`EXPLAIN` names an index only when a condition of the query uses it. Before, one B-tree index on a table was enough for `index_seek`, even for `SELECT * FROM t`.
