---
"@reddb-io/cli": patch
---

After `red restore` of a dump from a database with users, a new database can now create its first administrator. Before, the first start with login required was refused. A database that already has an administrator keeps it.
