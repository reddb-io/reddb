---
"@reddb-io/cli": patch
---

A cluster server that starts no longer serves its tables before their copies were compared. A server that came back with fewer rows than its copies could make them drop confirmed rows. Now the newest copy takes over in that case, and a copy never gives up rows that its owner lacks. Until the comparison is done, a table answers with "range is closed until its copies are compared" and the servers that it waits for; `/health/ready` and the log say it too (B-1218).
