---
"@reddb-io/cli": patch
---

Checking and packing the time blocks of a hypertable needs a fixed amount of memory, not 128 bytes for each row of the table. Large tables keep using their packed blocks on servers with little free memory.
