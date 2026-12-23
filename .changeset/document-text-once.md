---
"@reddb-io/cli": patch
---

`SELECT *` on documents is faster: the text of a document is built once and goes into the answer as it is. Before, the server parsed its own text and wrote it a second time. The answers are the same.
