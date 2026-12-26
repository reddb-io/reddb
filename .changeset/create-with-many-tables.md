---
"@reddb-io/cli": patch
---

`CREATE TABLE`, `ALTER` and `DROP` no longer decode and encode the definitions of all tables several times (B-1096). With 1,000 tables, one more takes about 75 ms instead of 470. The format of the file is the same.
