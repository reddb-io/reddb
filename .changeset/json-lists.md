---
"@reddb-io/cli": patch
---

`INSERT` and `UPDATE` accept a list written in the statement for a `JSON` column of a table, such as `INSERT INTO t (id, tags) VALUES (1, ["a", "b"])`. Before, only an object worked, and a list needed `JSON_PARSE('["a", "b"]')`.
