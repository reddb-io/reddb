---
"@reddb-io/cli": patch
---

The server writes its messages to stderr while it opens the database. They were lost before, for example a warning about the file system (B-896).
