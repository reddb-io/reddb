---
"@reddb-io/cli": patch
---

A save, and a definition such as `CREATE TABLE`, no longer walks all rows in memory twice while writers wait. It did so to count the links between entities and to find out what each collection holds. The tables now know that by themselves (B-1095).
