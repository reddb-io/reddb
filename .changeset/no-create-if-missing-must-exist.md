---
"@reddb-io/cli": patch
---

`--no-create-if-missing` (and the new `REDDB_NO_CREATE_IF_MISSING=true`) now holds on the vault and bootstrap-preset boot path: a server that must reopen existing data refuses an empty or missing data path, or one holding only leftovers, with exit status 66 and a `RED_DATA_MISSING` message instead of creating a new empty database.
