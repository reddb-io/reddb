---
"@reddb-io/cli": patch
---

Without access policies, a user with the role `read` may look into a queue (`QUEUE PEEK`, `QUEUE LEN`, `QUEUE PENDING`, `SELECT … FROM QUEUE`) and nothing else. Commands that add, take, acknowledge, move or remove messages need the role `write`.
