---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Apply an `UPDATE` of many rows or documents as a whole.

Other clients, and a start after a crash, find all changes of the statement or none. An `UPDATE` outside a transaction that is refused leaves nothing changed.

An `UPDATE` that needs more memory than the server has left is refused before it changes a row. The error says how many rows fit.
