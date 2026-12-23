---
"@reddb-io/cli": patch
---

After an upgrade from an old version such as v1.26.7, queries now read all rows that were stored by one `INSERT` with several rows. Before, `COUNT`, `SUM`, `MIN`, `MAX` and `GROUP BY` could give wrong results for them without an error, and `ORDER BY ... LIMIT` could return empty rows. The stored values were right. If such rows don't fit the definition of their table, for example after `DROP COLUMN` in the old version, the server now logs a warning with the name of the table.
