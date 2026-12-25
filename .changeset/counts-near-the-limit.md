---
"@reddb-io/cli": patch
---

Servers with many tables and little free memory write faster: the memory of all tables is counted again only when a statement might not fit, no longer for every statement and every `COMMIT`.
