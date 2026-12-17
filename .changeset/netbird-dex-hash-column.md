---
"@reddb-io/cli": patch
---

Accept unquoted `hash` column names in SQL schema and data statements, including the password table in NetBird's embedded Dex migrations. Keep HASH index and partition syntax unchanged.
Resolve zero-argument NOW() at execution time in INSERT values, including parameterized migration records.
Accept refresh column names and UTF-8 literal convert_to defaults on BYTEA columns without evaluating arbitrary functions.
Handle a trailing statement terminator in PostgreSQL prepared queries while rejecting multiple commands.
Describe direct columns of a prepared SELECT before lib/pq binds it, including queries with no matching rows.
