---
"@reddb-io/cli": patch
---

One long `SELECT` no longer makes `CREATE TABLE`, `ALTER TABLE` and other definitions of other tables fail. They waited for every statement that ran, whatever table it read, and gave up after five seconds. Now a definition waits only for reads of its own tables. Writes, searches, and reads that may ask other tables, such as those with a subquery or a row policy, still let every definition wait.
