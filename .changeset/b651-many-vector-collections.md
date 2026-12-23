---
"@reddb-io/cli": patch
---

A primary with hundreds of small vector collections saves and starts again. Before, from about 160 to 215 vector collections with rows on a primary, creating a collection and saving failed, and the server did not start again. Such a database opens again with this version. Search data for graphs and text counted towards the same limit. `/health` also stays correct with hundreds of tables with long names (B-651).
