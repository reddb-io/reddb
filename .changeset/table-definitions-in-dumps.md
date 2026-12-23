---
"@reddb-io/cli": patch
---

`red dump` now includes the definitions of tables, documents and key-value collections: columns, keys, indexes, masks, tenancy and row policies. `red restore` creates them before the first row. A dump from an earlier version is imported as before: missing tables get no column types and no keys. `red restore` now names these tables at the end.

`red restore` also keeps the values of identity columns and of `timestamps = true`, and new rows continue after the last identity value. Each row keeps its expiry time, and rows that have expired since the dump aren't restored.

Import a dump with the same version of `red`, or a newer one. v1.62.24 and earlier import all its rows, without the definitions, and end with exit code 1.
