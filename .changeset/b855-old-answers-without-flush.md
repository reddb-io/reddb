---
"@reddb-io/cli": patch
---

A write no longer waits for the disk a second time to remove kept answers of earlier reads. Until now every statement of a transaction could do so, with the lock of the whole store in hand, once an answer had been saved in the database file. Such an answer is only a copy: it is now refused by its number, also after a kill, and removed later in the background. Answers of `ASK` are no longer kept over a restart (B-855).
