---
"@reddb-io/cli": patch
---

`INSERT` and `UPDATE` accept a list written in the statement for a `VECTOR` column of a table, such as `INSERT INTO kb (id, embedding) VALUES (1, [0.1, 0.2])`. Before, only a parameter worked. The text `'[0.1, 0.2]'` and `CAST('[0.1, 0.2]' AS VECTOR)` work too. For `VECTOR(n)`, the list needs exactly `n` numbers.
