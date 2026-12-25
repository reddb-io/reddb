---
"@reddb-io/cli": patch
---

`CREATE TABLE`, `ALTER` and `DROP` no longer decode and encode the definitions of all tables several times. With 500 tables that was most of the time of a `CREATE TABLE`. The format of the file is the same (B-1096).
