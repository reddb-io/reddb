# CLI logical JSON export

`red dump` writes the current rows of tables, documents and key-value
collections as JSON lines. It is not a full copy: for recovery or moving a
database, use a [stopped copy of the whole data folder](backup.md).

> [!WARNING]
> **Check dumps made with v1.61.0 to v1.62.23.** They can be empty or miss rows,
> although the command reported success. Make them again with v1.62.24 or later,
> which reads the same database files. Dumps from v1.62.23 and earlier can also
> contain deleted rows and old versions of updated rows.

## Export and import rows

```sh
red dump --path source.rdb -o rows.jsonl
red restore --path scratch.rdb -i rows.jsonl
```

**Create the tables before the import,** with the same columns, constraints and
indexes as the source. Without them, `red restore` reports success, but the new
tables have no primary key, no `UNIQUE`, no `NOT NULL`, no defaults, no indexes and
no column types. They accept duplicates, compare dates as text, and `SUM` on a
`DECIMAL` column returns `NULL`.

For each `UNIQUE` column, also create a `HASH` index before the import. Otherwise the
import can be [very slow](../reference/limitations.md#known-issues):

```sql
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, joined DATE);
CREATE UNIQUE INDEX users_email ON users (email) USING HASH;
```

After the import, insert a row with an `email` that already exists. The server must
refuse it.

**Did you already import without the tables?**

1. Export the new database with `red dump`, so that later changes are included.
2. Create another new database, with the tables and indexes first.
3. Import the file. `red restore` lists each row that breaks a constraint, such as a
   duplicate, and leaves it out. Correct these rows and insert them again.

If a collection holds rows that the format can't store, `red dump` fails, names
the collections and writes nothing. Use `--collection NAME` to export the others
one at a time. A dump that fails or is interrupted doesn't replace an earlier
file. An interrupted one can leave a `.partial` file, which you can delete.

Row fields use RedDB's canonical JSON representation. Text is exported as its
actual contents, booleans and null remain JSON scalars, and exact large integers
and decimals use `$int`, `$uint` and `$decimal` envelopes. Binary data uses
`$bytes` with base64, and arrays use `$array`. Lines of documents and keys carry
a `model`, so that they come back as documents and keys. Restore uses the shared parameter decoder and a typed INSERT through the
runtime execution frame, preserving field names, quotes, backslashes and
Unicode without SQL-literal escaping. Earlier dumps containing SQL-formatted strings cannot be
unambiguously repaired: regenerate them from the original database.

## What the export leaves out

- Table definitions, indexes, tenancy and permissions are absent.
- Typed `SECRET` and `PASSWORD` values serialize as `***`. Import cannot recover
  those values, and a table that declares such a column rejects the row. Ordinary text can still contain sensitive data.
- Graphs, vectors, time series, queues and `CONFIG` collections can't be
  exported.
- Expiry times, tags and other metadata are absent. Expired rows are left out,
  and imported rows don't expire.

Virtual `red`, `red.*` and `__red_schema_*` collections are excluded because
they are rebuilt by the runtime and cannot be inserted into. The exporter also selects
`red.config` when `--collection` selects another collection. An unfiltered export
can include a separate encrypted vault-KV record. Its existing certificate
requirements still apply. Collection overrides do not rename `red.config`.

## Check the import

Restore continues past bad records, checkpoints successful imports, reports
line errors, and exits nonzero if any record failed. In `--json` mode a partial
restore emits the CLI error envelope on stderr. The import can leave partial results.
Use a fresh destination and check the exit status before using it.

**A database from an old version, such as v1.26.7:** export it with v1.62.24 or
later. The import can then show about a hundred lines like this and exit with 1:

```text
line 106: query error: permission denied: query error: collection name `red_config` is reserved (retired); ...
```

They are the old database's settings, under a name that is no longer used. Your
rows are imported when no other error is listed. The old settings aren't, so set
the ones you changed again. To avoid the messages, export only your own
collections with `--collection NAME`.

Regression command (build `red` first):

```sh
REDDB_BINARY_PATH=/absolute/path/to/red python3 tests/cli_dump_restore.py
```
