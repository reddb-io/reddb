---
"@reddb-io/cli": patch
---

A checkpoint that copies a whole table no longer keeps a second copy of all its changed rows in memory. A fast load could end the server on a machine with little memory.
