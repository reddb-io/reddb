---
"@reddb-io/cli": patch
---

`SELECT note AS x FROM t WHERE _entity_id = 7` returns the column `x`. Before, the select list was ignored and every column came back under its own name.
