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
red dump --path source.rdb -o all.jsonl
grep -v -e '^{"blob"' -e '^{"collection":"red\.' -e '^{"collection":"red_config"' \
  -e '^{"collection":"red_index_registry"' -e '^{"collection":"red_stats"' all.jsonl > rows.jsonl
red restore --path scratch.rdb -i rows.jsonl
```

**Import only your own rows.** The dump also has internal records of the old database: its
settings and its vault. They can break the login and the `SECRET` columns of the new
one. The `grep` line leaves them out. An export with `--collection NAME` has them too.

**Does the new database use a login?** Then
[create its administrator before the import](#if-the-new-database-uses-a-login).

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

**Do your tables have `SERIAL` or identity columns, or `timestamps = true`?** Then two more
steps are needed before the import:
[change the table definitions](#change-the-table-definitions) and
[move the numbers forward](#move-serial-and-identity-numbers-forward).

After the import, insert a row with an `email` that already exists. The server must
refuse it.

**Will the new database have replicas?** Import the rows first, and then start the replicas
with empty folders. A replica that was already connected doesn't get the imported rows, and
there is no error. The new database must also be
[created by a primary](../reference/limitations.md#known-issues), not by `red restore`.

> [!WARNING]
> **The dump doesn't contain users, rights, row policies, masks, tenancy or views, and
> `SHOW CREATE TABLE` doesn't show masks, tenancy or row policies either.** Create them
> again before you import the rows. Then create the users and rights, test with one
> ordinary user, and only then open the new database to others. Create views last. See
> [all steps](#move-tables-to-a-new-database).
>
> **The values of `SECRET` and `PASSWORD` aren't in the dump either.**
> [Set them again](#set-secrets-and-passwords-again) before an application uses the new
> database.
>
> **The dump doesn't contain `TTL` or `RETENTION` either.** Set them again when you create the
> tables, before the import. Otherwise nothing is deleted any more, and the disk can fill up.
> With a `TTL`, the period of every row starts again at the import. With
> `SET RETENTION … ON column`, the time in that column still counts, so old rows can be
> deleted soon after the import. A `WITH TTL` or `WITH EXPIRES AT` of a single row is lost:
> that row stays until you delete it.

**Did you already import without the tables?**

1. Export the new database with `red dump`, so that later changes are included.
2. Create another new database, with the tables and indexes first.
3. Import the file. **Rows that break a constraint, such as duplicates, are listed but not
   imported.** Correct them and insert them again.

### If the new database uses a login

Start the new server before you import anything:

1. Start it with an empty folder, and create the administrator and the vault, as in
   [the first start](../security/vault.md#option-a--cli-red-bootstrap). Save the new
   certificate.
2. Create the tables and indexes, and then tenancy, masks and row policies. The dump
   doesn't contain them. See [the details](#move-tables-to-a-new-database).
3. Stop the server. Import [your own rows](#export-and-import-rows), with the certificate
   or passphrase of the **new** database. Then start the server again:

   ```sh
   REDDB_CERTIFICATE_FILE=new-cert.txt red restore --path new/data.rdb -i rows.jsonl
   ```

4. Set your changed settings again. Then create the users and their rights.
5. Check with one ordinary user, before others connect: one who may read a table, and one
   who may not.

**Did you import first, and the server doesn't start?** It then stops with
`persistent database is marked bootstrapped but its authentication state is empty`. Your
rows are still in the exported file. Move the new folder away and follow these steps
with another empty folder. Use the same exported file, but only
[your own rows](#export-and-import-rows) from it.

### If the export fails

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

1. On the old database, list all your data with `SHOW COLLECTIONS`. `SHOW TABLES` leaves
   out documents, keys and queues. Then list what the dump leaves out. Use the version
   that the database runs on now:

   | What | Command |
   |---|---|
   | Tables and indexes | `SHOW CREATE TABLE users`, for each table |
   | Tenancy | `SHOW CONFIG tenant_tables` |
   | Row policies | `SHOW POLICIES` |
   | Settings | `SHOW CONFIG` |
   | Users | `GET /auth/users` |
   | Rights of a user | `SHOW POLICIES FOR USER ann` |
   | Vaults made with `CREATE VAULT` | `SHOW VAULTS`, and `VAULT LIST name` for each |
   | Masks and views | No command shows them. Check your own setup scripts. |

   **`SHOW CREATE TABLE` doesn't show masks, tenancy or row policies either.**
   `SHOW POLICIES` also lists policies named `__tenant_iso`. Tenancy creates them itself.
2. If the new database uses a login,
   [create its administrator first](#if-the-new-database-uses-a-login). Create the tables
   and indexes, with
   [these changes](#change-the-table-definitions). Create a `HASH` index for each `UNIQUE`
   column. Then
   [move the numbers of `SERIAL` and identity columns forward](#move-serial-and-identity-numbers-forward).
3. Bring back tenancy, masks and row policies, before you import any rows:

   ```sql
   ALTER TABLE orders ENABLE TENANCY ON (tenant_id);
   ALTER TABLE users ALTER COLUMN email SET MASKED WITH EMAIL;
   CREATE POLICY own_rows ON notes USING (owner = CURRENT_USER());
   ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
   ```

4. Stop both servers. Export the rows and import only your own, as shown above.
   `red restore` must end with `0 errors`, or list only rows with a value in a `SECRET` or
   `PASSWORD` column.
5. Compare the number of rows. **In a table with tenancy or a row policy, the
   administrator can see 0 rows, although they are all there.** So export the new
   database again, and count the lines of each table in both files:
   `grep -c '^{"collection":"users"' rows.jsonl`.
6. Start the new server. Set your changed settings again. Then create the users and
   their rights, and then the views. Views
   must be created again [after each restart](../query/views.md). If you used
   `WITH EVENTS` or `EMBED`, set them again now. Then
   [set secrets and passwords again](#set-secrets-and-passwords-again).
7. Log in as an ordinary user, with one user for each tenant. Check that each one sees
   the same rows and the same masked values as in the old database.
8. Only then open the new database to your users.

### Change the table definitions

**Use your original `CREATE TABLE` and `ALTER TABLE` statements if you still have them.**
The answers of `SHOW CREATE TABLE` aren't complete. Leave out `TENANT BY`, `WITH EVENTS`
and `EMBED` for now. Tenancy comes back in step 3, with `ENABLE TENANCY`. Events and
embeddings come back after the import, so that the imported rows don't send events.

**Change these two in both cases.** Otherwise, the import refuses every row of the table:

- `GENERATED ALWAYS AS IDENTITY`: write `GENERATED BY DEFAULT AS IDENTITY`.
- `timestamps = true`: leave it out, and add the columns
  `created_at BIGINT, updated_at BIGINT`. The old times stay. New rows have `NULL` there,
  so your application must set both columns from then on.

**Change these only in the answers of `SHOW CREATE TABLE`:**

- If a `DATE` column has a default, put the date in quotes: `DEFAULT = '2025-01-01'`.
- A `VIRTUAL` column is shown as `STORED`. Write `VIRTUAL`.
- These options are missing. If you used them, set them again before the import: `TTL`,
  `append_only`, `SET VERSIONED`, `SET RETENTION`, `PARTITION BY`, `durability` and
  `context_index`.
- `WITH EVENTS` and `EMBED` are missing too. Set them after the import.

### Move `SERIAL` and identity numbers forward

The import doesn't do this. The numbers start at 1 again, without an error. In a table
without a primary key, a new row can then get an `id` that already exists.

**Do this while the tables are still empty,** before you bring back tenancy and row
policies. In this example, the table is `orders`, with the `SERIAL` column `id` and the
number column `amount`:

1. Find the highest number in the exported file:

   ```sh
   grep '^{"collection":"orders"' rows.jsonl | grep -o '"id":[0-9]*' | cut -d: -f2 | sort -n | tail -n 1
   ```

2. Create a table with 1,000 rows: `CREATE TABLE numbers (n INT)`, and then one
   `INSERT INTO numbers (n) VALUES (1), (1), ...`.
3. Run an `INSERT` that must fail, because it writes text into a number column:

   ```sql
   INSERT INTO orders (amount) SELECT 'no' FROM numbers
   ```

   It saves nothing, but uses up 1,000 numbers. Repeat it until you are past the highest
   number.
4. **Check it:** insert a test row. Its `id` must be higher than the highest number. Then
   delete the test row. If the table should be `append_only`, set that option afterwards,
   because it doesn't allow a `DELETE`.
5. Repeat steps 1, 3 and 4 for the other tables. Then drop the table `numbers`.

If a table has no column that refuses text, let your application write the `id` itself.

## Set secrets and passwords again

`red dump` doesn't export the values of `SECRET('...')` and `PASSWORD('...')`. The file
has `***` in their place, in tables, keys and arrays, and `red restore` imports that text.
Set the real values before an application uses the new database.

1. Find them in the exported file. Each line shows the collection and the row or key:

   ```sh
   grep '"\*\*\*"' rows.jsonl
   ```

2. Import the file. `red restore` refuses each row with a value in a `PASSWORD` column.
   It can refuse rows with a value in a `SECRET` column too.
3. In the new database, set each value again. Insert the refused rows again too:

   ```sql
   KV PUT app.token = SECRET('the token');
   UPDATE provider SET token = SECRET('the token') WHERE id = 1;
   UPDATE hooks SET items = [SECRET('the token'), 'open'] WHERE id = 1;
   INSERT INTO staff (id, name, pw) VALUES (1, 'desk', PASSWORD('a new password'));
   ```

4. Check that you didn't miss a secret in a key or a `SECRET` column. These queries must
   find nothing:

   ```sql
   SELECT key FROM app WHERE value = '***';
   SELECT id FROM provider WHERE token = '***';
   ```

   They can't check arrays, or keys that you stored with `PASSWORD('...')`. For those, use
   the list from step 1. **In a table with tenancy or a row policy, the administrator can
   see 0 rows.** Run steps 3 and 4 there as a user who sees the rows.

### Create vaults again

`SHOW COLLECTIONS` lists a vault made with `CREATE VAULT` as `kv`, like ordinary keys.
Unlike ordinary keys, vaults don't move with `red dump` and `red restore`.

1. In the old database, list the vaults with `SHOW VAULTS`. Leave out `red.vault`, which is
   internal. `VAULT LIST secrets` then shows the keys and tags of the vault `secrets`, but
   no values.
2. Take the values from the place where you keep them, or read them one by one in the old
   database. This shows the secret:

   ```sql
   UNSEAL VAULT secrets.api_key;
   ```

3. In the new database, create each vault and set its entries:

   ```sql
   CREATE VAULT secrets;
   VAULT PUT secrets.api_key = 'the value';
   ```

## What the export leaves out

- Table definitions, indexes, tenancy, masks, row policies, views, users and rights are
  absent. [Create them again](#move-tables-to-a-new-database).
- `SECRET` and `PASSWORD` values are written as `***`.
  [Set them again](#set-secrets-and-passwords-again). Ordinary text can still contain
  sensitive data.
- Vaults made with `CREATE VAULT` don't move to the new database, although
  `red restore` reports `0 errors`. The file has only an encrypted copy, and the `grep`
  line leaves it out. [Create them again](#create-vaults-again).
- Graphs, vectors, time series, queues and `CONFIG` collections can't be
  exported.
- Expiry times, tags and other metadata are absent, and expired rows are left out.
  **A row that had its own expiry time doesn't expire after the import.** In a table with
  a default `TTL`, the time of every row starts again at the import.

Virtual `red`, `red.*` and `__red_schema_*` collections are excluded because
they are rebuilt by the runtime and cannot be inserted into. Two kinds of internal records
are in the file, also with `--collection`: the settings in `red.config` and, if the
database has a vault, an encrypted copy of it. [Leave both out](#export-and-import-rows)
when you import into another database, and set the settings and vault secrets that you
need again.

A dump has no users, so restore also leaves out the mark that the database
already has its first administrator. Create one when you start the new server.
A database that already has one keeps it.

## Check the import

Restore continues past bad records, checkpoints successful imports, reports
line errors, and exits nonzero if any record failed. In `--json` mode a partial
restore emits the CLI error envelope on stderr. The import can leave partial results.
Use a fresh destination and check the exit status before using it.

**A database from an old version, such as v1.26.7:** export it with v1.62.24 or later, not
with the old version. In an export made with v1.26.7, the values of rows from an `INSERT`
with several rows are missing. First [copy the whole data folder](backup.md): the old
version can't open the folder after a command of the new version has used it.

The old settings aren't imported, so set the ones you changed again. If the import shows
errors about the name `red_config`, use the complete `grep` line from
[the first section](#export-and-import-rows).

Regression command (build `red` first):

```sh
REDDB_BINARY_PATH=/absolute/path/to/red python3 tests/cli_dump_restore.py
```
