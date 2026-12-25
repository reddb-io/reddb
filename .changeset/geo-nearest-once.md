---
"@reddb-io/cli": patch
---

`SEARCH SPATIAL NEAREST` on a column with an H3 index reads each row once, and only from the cells that can hold one of the nearest rows. Before, it read all rows of a wider ring twice.
