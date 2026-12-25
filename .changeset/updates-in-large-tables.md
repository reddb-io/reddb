---
"@reddb-io/cli": patch
---

An `UPDATE` by key stays fast after more than two million rows of a table were updated. Before, the server could read the whole table for each row it changed.
