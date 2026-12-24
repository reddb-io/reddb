---
"@reddb-io/cli": patch
---

One `INSERT` can carry as many rows as fit into its text, also with parameters, expressions, vectors, `RETURNING` or a login. Before, a statement stopped with `parser token limit exceeded` at 8,192 words, for example at 1,024 rows of two parameters or 32 vectors of 128 numbers. The limit now counts for one row, or one item of an `IN` list, at a time.
