---
"@reddb-io/cli": patch
---

`red dump` now includes the definitions of tables, documents and key-value collections: columns, keys, indexes, masks, tenancy and row policies. `red restore` creates them before the first row. If a table is missing and the dump has no definition of it, `red restore` now stops instead of creating a table without types and keys. Create the table first, or use `--without-definitions`.

`red restore` also keeps the values of identity columns and of `timestamps = true`, and new rows continue after the last identity value. Each row keeps its expiry time, and rows that have expired since the dump aren't restored.

Import a dump with the same version of `red`, or a newer one. v1.62.24 and earlier import only its rows and end with exit code 1.
