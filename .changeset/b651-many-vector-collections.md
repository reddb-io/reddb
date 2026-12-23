---
"@reddb-io/cli": patch
---

Keep a database with very many small vector collections working. From about 160 to 215 vector collections with rows on a primary, creating a collection and saving failed, and the server did not start again. Such a database opens again with this version. `/health` also stays correct with hundreds of tables with long names (B-651).
