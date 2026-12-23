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

**The dump doesn't contain users, rights, row policies, masks, tenancy or views.** Create
them again before you open the new database to users. Follow
[these steps](#move-tables-to-a-new-database).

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

## Move tables to a new database

**Until the last step, only the administrator may reach the new database.**

1. On the old database, list what the dump leaves out. Use the version that the database
   runs on now:

   | What | Command |
   |---|---|
   | Tables and indexes | `SHOW CREATE TABLE users`, for each table |
   | Tenancy | `SHOW CONFIG tenant_tables` |
   | Row policies | `SHOW POLICIES` |
   | Users | `GET /auth/users` |
   | Rights of a user | `SHOW POLICIES FOR USER ann` |
   | Masks and views | No command shows them. Check your own setup scripts. |

   **`SHOW CREATE TABLE` doesn't show masks, tenancy or row policies either.**
   `SHOW POLICIES` also lists policies named `__tenant_iso`. Tenancy creates them itself.
2. In the new database, run the answers of `SHOW CREATE TABLE`. If a `DATE` column has a
   default, put the date in quotes first: `DEFAULT = '2025-01-01'`. Then create a `HASH`
   index for each `UNIQUE` column.
3. Stop both servers. Export the rows and import them, as shown above.
4. Start the new server and **count the rows of each table now**. Compare them with the
   lines in the file: `grep -c '^{"collection":"users"' rows.jsonl`. Once tenancy or a row
   policy is on, the administrator can see 0 rows in that table, although they are all
   there.
5. Bring back tenancy, masks, row policies and views, and then the users and their
   rights:

   ```sql
   ALTER TABLE orders ENABLE TENANCY ON (tenant_id);
   ALTER TABLE users ALTER COLUMN email SET MASKED WITH EMAIL;
   CREATE POLICY own_rows ON notes USING (owner = CURRENT_USER());
   ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
   ```

   Create views again [after each restart](../query/views.md), too.
6. Log in as an ordinary user, with one user for each tenant. Check that each one sees
   the same rows and the same masked values as in the old database.
7. Only then open the new database to your users.

## What the export leaves out

- Table definitions, indexes, tenancy, masks, row policies, views, users and rights are
  absent. [Create them again](#move-tables-to-a-new-database).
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
