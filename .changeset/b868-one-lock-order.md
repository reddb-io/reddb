---
"@reddb-io/cli": patch
---

`DROP`, `TRUNCATE` and `ALTER TABLE` beside writes to the same collection could stop the whole server for good. Then no write to any collection got an answer any more, and only a restart helped. It happened with SQL alone (`DROP KV` beside `KV PUT` and `DELETE`), and with writes over HTTP and gRPC to a document or a table. All of them now take their locks in one order. (B-868)
