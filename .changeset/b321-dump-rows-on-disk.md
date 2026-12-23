---
"@reddb-io/cli": patch
---

`red dump` now exports every current row of tables, documents and key-value collections. From v1.61.0 to v1.62.23 it could write an empty or incomplete file and still report success, so check dumps made with those versions. Dumps from v1.62.23 and earlier can also contain deleted rows and old versions of updated rows. If the database has rows that this format can't hold, such as graphs, vectors, time series or queues, `red dump` now fails and names them instead of writing empty records. A failed dump no longer replaces an earlier file. `red restore` brings back documents, keys, binary data, dates, amounts, enums and arrays with their type.
