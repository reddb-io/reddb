---
"@reddb-io/cli": patch
---

The change log (`/changes`, and what embeds and moderates new rows) gets the `INSERT`s and `UPDATE`s of a transaction with its `COMMIT`. They were in it at once, and stayed after a `ROLLBACK`.
