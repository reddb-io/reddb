---
"@reddb-io/cli": patch
---

A repeated `SELECT` and a definition change at the same moment, such as `CREATE TABLE`, `ALTER TABLE` or `DROP TABLE`, could wait for each other for good. The server then answered nothing until a restart, on a replica also `/health`. The read now asks for the definitions without holding the stored answers.
