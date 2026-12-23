---
"@reddb-io/cli": patch
---

`INSERT`, `UPDATE` and `DELETE` are faster, most of all inserts of documents and large inserts on servers with a login. The server read the whole statement once only to learn that it writes, and then again to run it.
