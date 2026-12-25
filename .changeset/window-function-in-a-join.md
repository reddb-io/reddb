---
"@reddb-io/cli": patch
---

A window function in the select list of a `JOIN` is an error now. Before, it was `NULL` in every row. Write the `JOIN` in `FROM (SELECT ... JOIN ...) AS q` and the window function in the `SELECT` around it.
