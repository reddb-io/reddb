# CLI logical JSON export

> [!IMPORTANT]
> **These steps need a version after v1.62.24.** With v1.62.24 or earlier, follow
> [the page of v1.62.24](https://github.com/reddb-io/reddb/blob/v1.62.24/docs/legacy/operations/cli-logical-export.md).
> There, `red restore` creates tables without column types, keys, indexes, tenancy and
> row policies, so you create the tables before the import.

`red dump` writes the current rows of tables, documents and key-value
collections as JSON lines, together with their definitions. `red restore` creates the
tables from it and imports the rows. It is not a full copy: for recovery or moving a
database, use a [stopped copy of the whole data folder](backup.md).

> [!WARNING]
> **Check dumps made with v1.61.0 to v1.62.23.** They can be empty or miss rows,
> although the command reported success. Make them again with a later version,
> which reads the same database files. Dumps from v1.62.23 and earlier can also
> contain deleted rows and old versions of updated rows.

## Export and import rows

Stop both servers first. Then:

```sh
red dump --path source.rdb -o all.jsonl
grep -v -e '^{"blob"' -e '^{"collection":"red\.' -e '^{"collection":"red_config"' \
  -e '^{"collection":"red_index_registry"' -e '^{"collection":"red_stats"' all.jsonl > rows.jsonl
red restore --path target.rdb -i rows.jsonl
```

**Import only your own rows.** The dump also has internal records of the old database: its
settings and its vault. They can break the login and the `SECRET` columns of the new
one. The `grep` line leaves them out. An export with `--collection NAME` has them too.
**Don't remove other lines:** the first one has the definitions of the tables.

`red restore` creates the missing tables with their columns, keys, constraints, indexes,
masks, tenancy and row policies, and then imports the rows. Hypertables stay hypertables,
with their `TTL` and `RETENTION`. `SERIAL` and identity columns go on after their last
number, and each row keeps its expiry time. Rows that have expired since the dump aren't
imported.

**Import with the same version of `red`, or a newer one.** v1.62.24 and earlier can't read
the definitions and the expiry times. They create the missing tables without column types,
keys and row policies, import the rows, and end with exit code 1. v1.62.24 also says
`unknown model "table definitions, which need red v1.62.25 or later"`.

**Going back to one of these versions with a new dump?** Exit code 1 is then expected. Create
the tables before the import, with their columns, keys, indexes, masks, tenancy and row
policies, and set `TTL` and `RETENTION`. Set the expiry time of single rows again too. If
another line than this one is reported, that row wasn't imported.

**Read what it prints at the end:**

| Line | Meaning |
|---|---|
| `note: not in this dump: ...` | Create these again, for example users and views. |
| `note: this dump has no table definitions ...` | The dump is from an earlier version, or its first line is missing. The rows are in the database, but the new tables have no column types, keys, indexes, masks, tenancy and row policies. **Add them before you give users access:** create the tables first, and import into another new database. |
| `incomplete: ...` | Something is missing until you set it again, such as a secret. The exit code is 1, but **the rows are in the database. Don't import the file a second time.** |
| `warning: ... length of VECTOR(2) ...` | These rows were restored, but their vector doesn't fit its column. Earlier versions stored such vectors without an error. A new `INSERT` or `UPDATE` with one is refused. |
| `line 12: ...` | This row wasn't imported. The exit code is 1. |
| `restore error: ... No row was restored.` | Correct the cause and start again. |

### If a table already exists

`red restore` doesn't change it, and adds the rows to it. If the table has fewer
protections than in the dump, for example no mask or no row policy, `red restore` stops
before the first row and names them. Add them first.

`--without-definitions` skips this check and imports only the rows. **Missing tables are
then created without column types, keys, indexes, masks, tenancy and row policies.**

### If the new database uses a login

A dump has no users.

1. Start the new server with an empty folder, and create the administrator and the vault, as
   in [the first start](../security/vault.md#option-a--cli-red-bootstrap). Save the new
   certificate. Then stop the server.
2. Import the file, with the certificate or passphrase of the **new** database:

   ```sh
   REDDB_CERTIFICATE_FILE=new-cert.txt red restore --path new/data.rdb -i rows.jsonl
   ```

3. Start the server. Set your changed settings again. Then create the users and their rights.
4. Check with one ordinary user, before others connect: one who may read a table, and one
   who may not.

### If the new database will have replicas

Create the new database with `--role primary` first, and stop it. **A database that
`red restore` creates [can't be started as a primary](../reference/limitations.md#known-issues).**
Import the rows, and only then start the replicas, each with an empty folder. A replica that
was already connected doesn't get the imported rows, and there is no error.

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

## Secrets and rights

**A dump doesn't contain the values of `SECRET('...')` and `PASSWORD('...')`.** `red restore`
leaves these fields empty and lists them. It doesn't create keys and settings whose value was
a secret. A row whose secret column is `NOT NULL` isn't imported. Set the values before an
application uses the new database:

```sql
KV PUT app.token = SECRET('the token');
UPDATE provider SET token = SECRET('the token') WHERE id = 1;
UPDATE staff SET pw = PASSWORD('a new password') WHERE id = 1;
```

Settings and the vault aren't imported either, because
[the `grep` line](#export-and-import-rows) leaves them out. Set the settings and vault
secrets that you need again.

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

## Move tables to a new database

**Until the last step, only the administrator may reach the new database.**

1. On the old database, list all your data with `SHOW COLLECTIONS`. `SHOW TABLES` leaves
   out documents, keys and queues. Then list what the dump leaves out:

   | What | Command |
   |---|---|
   | Settings | `SHOW CONFIG` |
   | Users | `GET /auth/users` |
   | Rights of a user | `SHOW POLICIES FOR USER ann` |
   | Vaults made with `CREATE VAULT` | `SHOW VAULTS`, and `VAULT LIST name` for each |
   | Views, events, `EMBED` | Check your own setup scripts. |

2. If the new database uses a login,
   [create its administrator first](#if-the-new-database-uses-a-login). If it will have
   replicas, [create it as a primary](#if-the-new-database-will-have-replicas).
3. Stop both servers, and export and import the rows as shown above.
4. Compare the number of rows. **In a table with tenancy or a row policy, the
   administrator can see 0 rows, although they are all there.** So export the new
   database again, and count the lines of each table in both files:
   `grep -c '^{"collection":"users"' rows.jsonl`.
5. Start the new server. Set your changed settings again, and
   [set secrets and passwords again](#secrets-and-rights). Then create
   the users and their rights, and then the views. Views must be created again
   [after each restart](../query/views.md). If you used `WITH EVENTS` or `EMBED`, set them
   again now.
6. Log in as an ordinary user, with one user for each tenant. Check that each one sees
   the same rows and the same masked values as in the old database.
7. Only then open the new database to your users.

## Dumps from an earlier version

Dumps made before `red dump` wrote definitions have only rows. If a table is missing,
`red restore` stops before the first row and names it. The best way is a new dump of the same
database with this version. If the database no longer exists:

1. Create the tables first, with the same columns, constraints and indexes as the source,
   and then tenancy, masks and row policies. For each `UNIQUE` column, also create a `HASH`
   index. Otherwise the import can be [very slow](../reference/limitations.md#known-issues):

   ```sql
   CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, joined DATE);
   CREATE UNIQUE INDEX users_email ON users (email) USING HASH;
   ```

2. Import [your own rows](#export-and-import-rows).
3. These dumps have `***` in place of a secret. `red restore` leaves such values empty in
   `SECRET` and `PASSWORD` columns. **In other places, such as keys and arrays, it can't tell
   them from ordinary text, and imports `***`.** It says how many there are. Find them, and
   set the real values:

   ```sh
   grep '"\*\*\*"' old.jsonl
   ```

**Did an earlier version of `red restore` create your tables?** Then they can have no
primary key, no `UNIQUE`, no `NOT NULL`, no defaults, no indexes and no column types. Export
that database, create the tables in another new database as in step 1, and import the file
there. Rows that break a constraint, such as duplicates, are listed but not imported. Correct
them and insert them again.

## What the export leaves out

- Users, rights, views, events, `EMBED` and AI policies are absent.
  [Create them again](#move-tables-to-a-new-database).
- `SECRET` and `PASSWORD` values are absent. [Set them again](#secrets-and-rights).
  Ordinary text can still contain sensitive data.
- Vaults made with `CREATE VAULT` are only in the encrypted copy, which the `grep` line
  leaves out. [Create them again](#create-vaults-again).
- Graphs, vectors, time series, queues and `CONFIG` collections can't be
  exported.
- Tags, other metadata and earlier versions of a row are absent, and expired rows are left
  out.

Virtual `red`, `red.*` and `__red_schema_*` collections are excluded because
they are rebuilt by the runtime and cannot be inserted into. Two kinds of internal records
are in the file, also with `--collection`: the settings in `red.config` and, if the
database has a vault, an encrypted copy of it.
[Leave both out](#export-and-import-rows) when you import into another database.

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
