---
"@reddb-io/cli": patch
---

An `UPDATE` that computes from the old value, such as `SET n = n + 1`, no longer skips a row inside `BEGIN … COMMIT` while another transaction that changed the same row rolls back.
