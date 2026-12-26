---
"@reddb-io/cli": minor
---

Transactions of many clients share the wait for the disk at `COMMIT`, so a server alone stores many more of them per second on a slow disk. A client still gets the answer only when its transaction is on disk.
