# Limitations

RedDB v0.1 (Beta) has the following known limitations:

## Not Yet Supported

| Feature | Status | Notes |
|:--------|:-------|:------|
| Multi-region replication | Not supported | Planned for v2 |
| Automatic sharding runtime | In progress | Cluster range ownership/routing foundations exist; production automatic placement and distributed serving are not supported yet. See [Cluster Sharding](../architecture/cluster-sharding.md). |
| Full RBAC granularity | Partial | Three roles: admin, write, read |
| Cross-model transactions | Partial (single-node) | Transaction control can cover multiple model paths that use RedDB's shared visibility resolver, but the new history-store MVCC guarantee is table-row-first. Non-table models retain their documented behavior until each path adopts the history-store resolver. Cross-node distributed transactions are not supported. |
| Full SERIALIZABLE isolation | Partial | `BEGIN ISOLATION LEVEL SERIALIZABLE` enables SSI rw-antidependency checks for SQL table rows. Predicate ranges, phantoms beyond materialized logical-row reads, multi-model SSI, and distributed serializability are future work. |
| Autovacuum | Partial (standalone embedded profile) | Paced background collection reclaims obsolete table-row versions after snapshot safety checks. Replicated profiles are excluded. This does not repair arbitrary corrupt pages or shrink the whole file. See [maintenance qualification](../testing/storage-growth-regressions.md#maintenance-cost-under-sustained-load). |
| Historical secondary indexes | Not supported | Table-row correctness uses current indexes with MVCC recheck and fallback. Dedicated historical indexes are future performance work. |
| Distributed query planner | Not supported | Local cost-based planner |
| Full ACID guarantees | Partial | Table-row single-node transaction recovery uses `TxCommitBatch`; distributed and full multi-model history-store ACID guarantees are out of scope. |
| Automatic failover | Not supported | Manual failover only. Don't set `REDDB_SUPERVISOR_PEERS` for a primary with replicas: [it can lose confirmed rows](#known-issues). |
| SQL joins across collections | Limited | Single-table joins supported |
| Persistent binary index formats | In progress | Being hardened |
| Streaming query results | Not supported | Full result sets only |
| PG wire binary result format | Not supported | `Parse`/`Bind` extended query is supported; result rows are emitted in text format. |
| Subqueries in `FROM`/`WHERE` | Limited | Only `SELECT ... FROM (SELECT ...) AS alias` for the simple nested-select case lands today. |
| Partition pruning in the planner | Library ready, DDL wiring pending | Pruner (`src/storage/query/planner/partition_pruning.rs`) ships RANGE / LIST / HASH rules with AND tightening + OR widening + conservative fallback. Planner call-site lands in the sprint that follows B5 projections. |
| Append-only tables | Shipped | `CREATE TABLE ... APPEND ONLY` (or `WITH (append_only = true)`) rejects UPDATE / DELETE at parse time. |
| Hypertables (time-range partitioning) | Time column and chunk interval | Use `CREATE HYPERTABLE name TIME_COLUMN ts CHUNK_INTERVAL '1d'`. [Supply fields on insert](../data-models/hypertables.md#sample-fields). |
| `TTL` on a hypertable | Doesn't delete rows | Expired chunks leave the list of chunks, but their rows stay stored. [Delete old rows with `DELETE`](../data-models/partition-ttl.md#delete-old-rows-from-a-hypertable). |
| Continuous aggregates | Scalar functions | [Register and refresh one measure per name](../data-models/continuous-aggregates.md). Use a materialized view for grouped SQL results. |
| ClickHouse-style projections | Matcher shipped, maintenance pending | `pick_projection` matcher ships; CDC-driven maintenance + `ALTER TABLE ADD PROJECTION` DDL land in follow-on. |
| Columnar batch execution + SIMD | Library shipped, planner wiring pending | `ColumnBatch` + operators + AVX2 reducers + rayon parallel reducer pool are unit-tested; planner chooser lands next sprint. |

## Performance Considerations

| Scenario | Recommendation |
|:---------|:---------------|
| `FROM ANY` on large databases | Always use `LIMIT`; filter by `collection` |
| Vector search > 1M vectors | Use IVF with `n_probes` tuning |
| Graph analytics on large graphs | Use projections to scope the subgraph |
| Bulk insert > 100K entities | Use bulk endpoints, not individual inserts |
| WAL accumulation | Force periodic checkpoints in long-running servers |

## Size of a statement

One SQL statement can have at most 8,192 words, values and punctuation marks. A longer
one fails with `parser token limit exceeded` and changes nothing. In v1.62.23,
`IN (...)` with 4,000 values worked, and with 4,200 it didn't. You can split a long
`IN` list into several statements.

**Don't split a `NOT IN` list into several `DELETE`s or `UPDATE`s.** Each one also changes
the rows that only the other lists name. `DELETE ... WHERE id NOT IN (1, 2)` followed by
`DELETE ... WHERE id NOT IN (3, 4)` deletes every row. Read the IDs first, choose the rows
to delete in your application, and use `IN` with those.

The limit applies to an `INSERT` too: with 10 columns, [253 to 371 rows fit](../query/insert.md#multiple-rows).
For more rows at once, use [bulk insert](../query/insert.md#bulk-insert). See also
[the limits of the parser](../security/parser-limits.md).

## Known Issues

**Before a `DELETE` or `UPDATE` with a condition from this list, choose the rows by
their ID.** A `SELECT` with the same condition isn't a safe test, because the
`DELETE` can remove rows that the `SELECT` doesn't show. In v1.62.23,
`SELECT ... WHERE NOT enabled` leaves out the rows where `enabled` is `NULL`, but
**`DELETE ... WHERE NOT enabled` deletes them**. `UPDATE`, `NOT ILIKE` and
conditions that contain `NOT enabled` do the same. (`enabled = false` is right in
all three.) So read the rows with their IDs, check them, and then write one
statement for each row:

```sql
SELECT id, enabled FROM t WHERE NOT enabled;
DELETE FROM t WHERE id = 2;
```

`id = 2` was right for `INT`, `BIGINT`, `UUID` and `TEXT` in our tests, with and
without an index. `id IN (2, 3)` never changed too many rows, but it can miss some
when `id` has a `BTREE` or `UNIQUE` index.

- **Don't use `COPY ... FROM '<file>'` for now** (measured in v1.62.24). It can store wrong
  values, and it skips the rules of the table:
  - Letters such as `é` or `日` are damaged. In `TEXT` columns, `00123` becomes `123`. Dates,
    timestamps and decimals are stored as text or as floating-point numbers.
  - `UNIQUE`, `PRIMARY KEY`, `NOT NULL` and `DEFAULT` have no effect.
  - If the table has an index, searches through it don't find the new rows until the server
    restarts.
  - Replicas never get the rows.

  [Load the file with `/bulk/rows`](../api/ingest.md#a-csv-file) or `INSERT` instead. **If you
  have already used `COPY` with a file, load the file again that way, into a new table.**
- **Over HTTP, a write that takes longer than 30 seconds answers `503`, but it can still
  finish** (measured in v1.62.24). Don't repeat it before you have checked the rows.
  [What to do](../api/http.md#long-statements).
- **Changing `durability.mode` while the server runs can lose confirmed rows** (measured in
  v1.62.23 and v1.62.24; a fix is planned). It happens on a server that was started with
  `REDDB_DURABILITY=strict`, when you change the mode with `SET CONFIG durability.mode`, for
  example to `grouped` or `async`. In our tests, the server then lost all 40 rows that it had
  confirmed after the change when it was killed. `POST /checkpoint` failed with
  `page ownership WAL is not complete`.

  **Choose the mode only at the start, with `REDDB_DURABILITY`,** and don't change it while the
  server runs. A server that was started without this variable didn't lose rows in the same
  test.

  **If you already changed the mode, don't stop the server yet:**

  1. Run `SET CONFIG durability.mode = 'strict'`. Without step 2, this protects only the rows
     that you write from now on.
  2. Stop the updates, then run `POST /checkpoint` until it answers `200`. In our tests,
     the first call sometimes answered `500` with `WAL queue offset differs from writer`, and the second one worked.
     After that, a killed server kept all rows, changes and deletions.

  If no checkpoint works, export the rows that were written in between with `SELECT`, before
  you stop the server.

  In our tests with v1.62.24, a normal stop after the change lost no row (4 cases with 50 rows
  each). Use the two steps anyway: they also protect the rows if the server is killed.
- **With many vector collections, a primary can stop saving. After the next stop, it
  doesn't start again** (measured in v1.62.23 and v1.62.24; a fix is being written). In our
  tests this began at 159 to 215 vector collections with one row each, and at 317 graphs with
  edges. Longer names lower the number. Empty collections don't count.

  We have seen this only on servers started with `--role primary`. A server without that role
  had no error with 700 vector collections. We haven't tested clusters. Tables, documents and
  graphs without edges had no error with 700 collections of each kind.

  **How to notice it:** `CREATE` fails with `truncated native string payload`,
  `POST /checkpoint` answers `500`, and `GET /health` answers `503`. `/health/ready` still
  answered `200` in our test.

  **How to avoid it:** stay well below 100 vector collections and graphs with edges. Keep the
  vectors of several groups in one collection, and tell them apart in the metadata:

  ```sql
  CREATE VECTOR articles DIM 2 METRIC cosine;
  INSERT INTO articles VECTOR (dense, content, metadata) VALUES
    ([0.8, 0.2], 'Account recovery', {"team": "support"}),
    ([0.9, 0.1], 'Billing', {"team": "finance"});
  VECTOR SEARCH articles SIMILAR TO [1, 0] WHERE team = 'support' LIMIT 5;
  ```

  **If you see this error, don't stop the server.** Stop writing to it, and copy your data
  out first. Reads still work. Dropping collections doesn't help any more.

  - Tables and documents: use `SELECT`.
  - Vectors: use `GET /collections/articles/scan?offset=0&limit=100`, and continue with
    `next_offset` until it is `null`. `SELECT` doesn't return the numbers of a vector.
    Neither of them returns the metadata, so take that from your own source.

  **If the server no longer starts,** keep a copy of the whole data folder and don't delete
  anything. You can still export tables, one at a time. With a vault, set
  `REDDB_CERTIFICATE` too:

  ```sh
  red dump --path data.rdb -c orders -o orders.jsonl
  ```

  In our test, all confirmed rows of the tables were in the export. `red dump` can't export
  vectors or graphs.
- **The configuration file doesn't set most settings. If you turned on backups there, you have
  none** (not new: measured in v1.62.23 and v1.62.24; a fix is planned). This is the file
  `/etc/reddb/config.json`, or the one in `REDDB_CONFIG_FILE`. At its first start, a database
  stores its own default for most settings, and the file doesn't replace a stored value. There
  is no error. A block named `"red"` around the settings is ignored completely.

  **Check your backups first:** look for a new `.snapshot` file in your backup store. If there
  is none, [turn on regular backups with two settings](../operations/backup.md#make-online-backups-regularly)
  or copy the stopped server regularly.

  | Setting in the file | What to use instead |
  |---|---|
  | `backup.enabled`, `backup.interval_secs` | `PUT /config`, then a restart, as described in the link above |
  | `durability.mode` | `REDDB_DURABILITY` |
  | `logging.level`, `logging.format` | `--log-level` and `--log-format`, or `RUST_LOG` for the level |
  | `slow_query.threshold_ms` | `RED_SLOW_QUERY_THRESHOLD_MS` |
  | `storage.*`, `search.*`, `query.*`, `queue.*` | the file doesn't set them |

  `SHOW CONFIG` shows the stored value. For `logging.*` and `slow_query.*`, the server doesn't
  use that value, so check the log itself.
- **On a server with policies, `/metrics`, `/admin/status` and `/admin/audit` answer `401` if
  `RED_ADMIN_TOKEN` is set,** even with the right token (measured in v1.62.24). A database that
  you created with `red bootstrap` already has a policy. In this state, policies can't be
  changed over HTTP either. Change them with SQL, or start the server without
  `RED_ADMIN_TOKEN`.

  If your server requires a login and uses policies, leave `RED_ADMIN_TOKEN` unset. Read these
  addresses with the login or an API key of an administrator without a tenant.
  [Example for Prometheus](../operations/monitoring.md#prometheus-with-a-login).
- **Two HTTP environment variables have no effect** (measured in v1.62.24; a fix is planned):
  `REDDB_HTTP_HANDLER_TIMEOUT_MS` and `REDDB_HTTP_RETRY_AFTER_SECS`. Use the options
  `--http-handler-timeout-ms` and `--http-retry-after-secs` of `red server`.
- **With many tables, `GET /health` can answer `503` permanently, although the server works**
  (measured in v1.62.24; a fix is being written). In our test this began at about 320 tables
  with names of 40 letters. Longer names lower the number. Queries, `CREATE` and checkpoints
  still work, and a restart doesn't change it.

  **If your platform restarts the server when a check fails, let it check `/health/live`.** To
  decide whether to send requests, use `/health/ready`. Both answered `200` in this state.
  `GET /ready` answers `503` too.
- **Don't join a view. A `JOIN` with a view gives wrong rows, and a `DELETE` that uses
  one can delete every row** (not fixed in v1.62.24). There is no error. In v1.62.23, 50
  of the 55 simple joins with a view that we tried were wrong, also with a view like
  `SELECT * FROM orders`. Here `paid_orders` is a view, and the statement should delete
  the users without a paid order. **It deletes all users:**

  ```sql
  DELETE FROM users WHERE id IN (
    SELECT u.id FROM users u LEFT JOIN paid_orders p ON p.user_id = u.id
    WHERE p.user_id IS NULL);
  ```

  It was the same in v1.52.0, v1.62.6 and v1.62.23. `INSERT ... SELECT` with this query
  writes all users. Running the query as a `SELECT` first shows the same wrong rows. A
  `JOIN` without `LEFT` often finds nothing, and a column that the view renames or
  computes can be missing. From v1.62.24, an `UPDATE` or `ON CONFLICT DO UPDATE` with a
  view in a subquery of its `WHERE` is an error and changes no row.

  Use the table itself. This was right in all three versions:

  ```sql
  DELETE FROM users WHERE id NOT IN (
    SELECT user_id FROM orders WHERE state = 'paid' AND user_id IS NOT NULL);
  ```

  Or make it a materialized view. All 55 joins were right with one, and so was the
  `DELETE` with the `LEFT JOIN`. Its rows are as old as the last refresh, so refresh it
  before you use it:

  ```sql
  CREATE MATERIALIZED VIEW paid_orders_now AS
    SELECT id, user_id, state FROM orders WHERE state = 'paid';
  REFRESH MATERIALIZED VIEW paid_orders_now;
  ```

- **After `ALTER TABLE ... ADD COLUMN`, a `DELETE` that sorts by the new column can
  remove the wrong rows, until you restart the server** (measured in v1.62.23, fixed in
  v1.62.24). There is no error. v1.52.0 doesn't have this problem. This should remove
  the user with the lowest phone number. **It removed another one in 23 of our 24
  tests:**

  ```sql
  ALTER TABLE users ADD COLUMN phone TEXT;
  INSERT INTO users (id, name, phone) VALUES
    (5, 'Ana', '555-0109'), (6, 'Bia', '555-0101'), (7, 'Caio', '555-0105');
  DELETE FROM users WHERE id IN (
    SELECT id FROM users WHERE id > 4 ORDER BY phone LIMIT 1);
  ```

  **Up to v1.62.23, the safe order is: `ADD COLUMN`, restart the server, then write.** With the restart
  first, all 24 tests were right, and so were the queries below. Restart again after
  every new `ADD COLUMN`.

  Without the restart, queries also read the new column as `NULL` in rows that you
  inserted after `ADD COLUMN`. The rows themselves are stored right:

  - `SELECT id, phone FROM users WHERE id > 4` shows `NULL`. It happens when the
    `SELECT` names its columns and has a `WHERE`. `SELECT *`, a `SELECT` without
    `WHERE`, and `WHERE id = 5` show the value.
  - **`INSERT ... SELECT` with such a query stores the `NULL` for good.** If you already
    copied rows this way, compare them with the source.

  If you already wrote rows, restart now. That corrects the answers for them too. For up
  to 30 seconds after the restart, an identical query can still repeat its old answer.

- **`AS OF` is ignored inside a subquery or a `WITH` query, so a `DELETE` can remove
  rows that it should keep** (measured in v1.62.23, not fixed in v1.62.24). The inner
  query reads the current rows, and there is no error. This statement should delete only
  rows that existed at the tag `v1`, but it also deletes rows that were added later:

  ```sql
  DELETE FROM users WHERE id IN (SELECT id FROM users AS OF TAG 'v1');
  ```

  With `NOT IN`, it deletes nothing. An `UPDATE` is affected too: in v1.62.23, it changed
  every row with `NOT IN`, and none with `IN`. **From v1.62.24, an `UPDATE` or
  `ON CONFLICT DO UPDATE ... WHERE` with `AS OF` in a subquery is an error and changes
  nothing.** In the same way,
  `SELECT email FROM (SELECT email FROM users AS OF TAG 'v1') u` returns the current
  values, and so does `AS OF` in a subquery in the select list.

  **Use `AS OF` only in a query that reads one table directly.** To change or delete rows,
  read the old values first, and write them into a second statement:

  ```sql
  SELECT id FROM users AS OF TAG 'v1';     -- returns 1 and 3
  DELETE FROM users WHERE id IN (1, 3);
  ```

  A long list can be [too long for one statement](#size-of-a-statement). Don't split a
  `NOT IN` list: each part would delete the rows of the other parts.

  In a `JOIN`, `AS OF` is a syntax error. `INSERT INTO ... SELECT ... AS OF` gives an
  error too, and inserts nothing.
- **Up to v1.62.24, constants in a select list can change. `INSERT ... SELECT` then
  stores the changed value, and a `DELETE` or `UPDATE` with such a subquery can hit the
  wrong rows** (measured in v1.62.23). There is no error. It happens to text
  that can be read as a number (also `nan` and `infinity`), to empty text, and to
  numbers with only zeros after the point, like `2.0`:

  | In the select list | Answer | Right |
  |---|---|---|
  | `'+5511999990000'` (a phone number) | 5511999990000 | `+5511999990000` |
  | `'007'`, also in `CASE`, `COALESCE` and other functions, and as a parameter | 7 | `007` |
  | `''` | `NULL` | empty text |
  | `'1e3'` | 1000 | `1e3` |
  | `'1.50'` | 1.5 | `1.50` |
  | `n / 2.0`, with `n` = 5 in an `INT` column | 2 | 2.5 |
  | `10.0 / n`, with `n` = 4 | 2 | 2.5 |
  | `SUM(n / 2.0)`, with 1, 2 and 4 | 3 | 3.5 |
  | `AVG(n / 2.0)`, with 1, 2 and 4 | 1 | 1.1667 |
  | `n / $1`, with 2.0 as the parameter and `n` = 5 | 2 | 2.5 |

  So `INSERT INTO c (id, phone) SELECT id, '+5511999990000' FROM t` stores the number
  without its `+`. With `''` it stores `NULL`, and with `n / 2.0` the number loses its
  fraction.

  In a subquery, `DELETE FROM c WHERE phone NOT IN (SELECT '+5511999990000' FROM t)`
  also removes the rows with that phone number. `NOT IN ('+5511999990000')` is right.

  **In v1.62.24, an `UPDATE` or `ON CONFLICT DO UPDATE` with such a subquery in `WHERE`
  is an error:** see the next entry.

  The upgrade doesn't repair values that are already stored. A column that got its name
  from such a constant can have another name after it: the subquery `(SELECT '007')`
  gave a column `LIT:7`, and now gives `LIT:007`. Use `AS` to choose the name.

  On one table, `GROUP BY` and functions in `HAVING` and `ORDER BY` use the changed
  value too: `GROUP BY n / 2.0` puts 2 and 3 in one group, and
  `HAVING AVG(n / 2.0) > 1.2` leaves out a group with 3.

  **Text:** `CAST('007' AS TEXT)` doesn't help. Add a space at the end and remove it with
  `TRIM`: `TRIM('+5511999990000 ')`, or `TRIM(' ')` for empty text. `INSERT ... VALUES` and
  `UPDATE c SET code = '007' WHERE id = 1` store the text right without this.

  **Numbers:** write `n / CAST(2 AS FLOAT)`, `CAST(n AS FLOAT) / 2` or `n * 0.5`.
  Inside `SUM` and `AVG`, they give `NULL` up to v1.62.23 and are right from v1.62.24.
  In both versions, a `JOIN` of the table with itself on a unique `id` gives the right
  sum and average: `SELECT SUM(a.n / 2.0) FROM t a JOIN t b ON a.id = b.id`.

  These are right: text from a column, text that can't be read as a number, a `FLOAT`
  column, a number like `2.5`, and `n / 2.0` in `WHERE` (but not in a subquery there),
  `ORDER BY` and `UPDATE ... SET`.
- **From v1.62.24, `UPDATE` and `ON CONFLICT DO UPDATE` refuse some subqueries in
  `WHERE`.** They would choose the wrong rows, so the statement fails before it changes
  a row. Up to v1.62.23, `UPDATE` ignored what a subquery in `WHERE` returned, without
  an error: with `NOT IN` it changed every row, and with `IN` or a comparison none.
  Refused, at any depth of the subquery:

  | In the subquery | Write instead |
  |---|---|
  | only in v1.62.24: text like `'007'` or `''` in the select list, also in `CASE` or a function | `TRIM('007 ')`, `TRIM(' ')` |
  | only in v1.62.24: a number like `2.0` in the select list | `CAST(2 AS FLOAT)` |
  | only in v1.62.24: another subquery in the select list | run it first and use its value |
  | a window function in `ORDER BY` | `SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY n DESC) AS r FROM g) s ORDER BY r LIMIT 1` |
  | a view, except a materialized one | read its tables directly |

  The first three rows also apply to `GROUP BY` and to functions in `HAVING` and
  `ORDER BY`. `SELECT`, `DELETE` and `INSERT ... SELECT` accept all of these. They can use
  the wrong rows, up to v1.62.24 also with the first three.
- **Over HTTP, a parameter like `2.0` counts as an integer, so a division with it can
  lose its fraction** (measured in v1.62.23, not fixed in v1.62.24). There is no error.
  With `n` = 5 in an `INT` column and `"params": [2.0]`, `n / $1` is 2 instead of 2.5,
  and `$1 / n` is 0 instead of 0.4. JavaScript sends `2.0` as `2`, so the same happens
  there. A parameter like `2.5` is right.

  JSON documents have the same problem: `2.0` in a document is stored as 2, so with
  `n` = 5, `n / two` is 2 instead of 2.5.

  `SELECT`, `WHERE` and `UPDATE ... SET` all use the wrong result. A `DELETE` with
  `f IN (SELECT n / $1 FROM t)` deletes the rows with 2 and keeps those with 2.5. **From
  v1.62.24, an `UPDATE` with this subquery changes the wrong rows in the same way.** Up
  to v1.62.23 it changed none. There is no error, because the server only receives the
  integer.

  Write `n / CAST($1 AS FLOAT)`. It was right in the `SELECT`, `WHERE`, `DELETE` and
  `SET` in both versions, and in the `UPDATE` with the subquery from v1.62.24.
- **A switch to `sync` with `SET CONFIG durability.mode` is lost at a restart, and a
  crash can then lose confirmed rows** (measured in v1.62.23, not fixed in v1.62.24).
  This happens if the server starts with `REDDB_DURABILITY=async_window(1000)` or
  `async`. After the restart it uses that mode again, but `SHOW CONFIG durability.mode`
  still shows `sync`. In our test with `async_window(1000)`, a killed server lost all 40
  rows that it had just confirmed. With `async`, rows can be lost too.

  **To change the mode for good, change `REDDB_DURABILITY` and restart the server.**
  Without this variable, the server starts with `sync`, which is safe.

  | Way to set the mode | Result |
  |---|---|
  | `REDDB_DURABILITY` | works at every start |
  | `SET CONFIG durability.mode` | don't use it: it lasts only until the next restart, and [can lose rows](#known-issues) |
  | `PUT /config/durability.mode` | no effect, although the answer is `200` |
  | `durability.mode` in the configuration file | no effect |
  | `REDDB_DURABILITY_MODE` | no effect |

  `SHOW CONFIG` shows the saved value, not the active mode. The option of a table,
  `WITH (durability = '...')`, is separate.
- **A primary can stop answering when several clients write at the same time** (measured
  in v1.62.23). This affects a server started with `--role primary`, with or without a
  replica, when two or more clients mix `INSERT`, `UPDATE` and `DELETE`. Usually after
  about 2,000 writes since the start, almost every request ends with a `503` after 30
  seconds, and the primary doesn't recover by itself. With four clients this happened in
  every run, and with two clients in two of three.

  A standalone server didn't have this problem. Neither did a primary with one client,
  or with only one kind of write at a time.

  **Stop the process and start it again.** After 9 of 9 restarts, no confirmed write was
  missing or wrong. With the same load it stops again, so **send all writes from one
  client** until the fix.

  **To notice it, check `/health/ready`, not `/health/live`.** `/health/live` still
  answers `200`. `/health/ready` answers `503`, but only after requests have timed out.
- **A database created by a single server can't be started as a primary** (measured in
  v1.62.23, not fixed in v1.62.24). With `--role primary`, the start stops with
  `Invalid database: prepared disk-resident database requires a disk-resident writer`. This
  affects databases created with v1.60.6 or later, and with the default storage settings or
  the preset `embedded`, as in our Docker examples. Databases created with v1.60.4 or
  earlier still started as a primary in our tests, also after a newer version had opened
  them.

  **Nothing is lost.** Start the server without `--role primary`, and all rows are there.

  **Will you need a replica later?** Then create the database with `--role primary` from the
  beginning. To move an existing database to a primary:

  1. Start a server with `--role primary` and an empty folder, but no replica yet. Create
     the tables and indexes there. `red dump` contains only the rows of tables, documents
     and keys, so also follow the steps for
     [everything else](https://github.com/reddb-io/reddb/blob/v1.62.24/docs/legacy/operations/cli-logical-export.md#move-tables-to-a-new-database),
     such as users and rights.
  2. Stop both servers. Export the rows and import your own into the folder of the new
     primary. **Use `red` v1.62.24 or later for this.** In our test, the export of v1.62.23
     had no rows, although the command reported success.

     ```sh
     red dump --path old/data.rdb -o all.jsonl
     grep -v -e '^{"blob"' -e '^{"collection":"red\.' all.jsonl > rows.jsonl
     red restore --path primary/data.rdb -i rows.jsonl
     ```

     Don't let `red restore` create the folder. A database that it creates can't be started
     as a primary either.
  3. Start the new server with `--role primary`, and compare the number of rows in each
     table with the old database. **With tenancy or a row policy, the administrator can see
     0 rows, although they are all there.** Then compare them as in step 5 of
     [Move tables to a new database](https://github.com/reddb-io/reddb/blob/v1.62.24/docs/legacy/operations/cli-logical-export.md#move-tables-to-a-new-database).
  4. **Only now start the replicas, each with an empty folder.** A replica that was connected
     before the import doesn't get the imported rows, and there is no error. First read
     [Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).
- **With the default settings, a new replica only starts while the primary is small**
  (measured in v1.62.23, not fixed in v1.62.24). With up to 8 MB of rows it started. With
  10 MB or more it stopped with
  `encoded message length too large: found … bytes, the limit is: 33554432 bytes`.
  This also affects a replica that you build again with an empty folder.

  **With up to 700 MB of rows,** set `REDDB_GRPC_MAX_MESSAGE_BYTES=4000000000` on the
  primary and on the new replica, and restart the primary once before you start the
  replica. While the primary sends the copy, it needs free memory of about 11 times the
  size of the rows. If it doesn't have that much, the operating system can stop it. See
  [Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).

  **With more than 700 MB of rows,** we don't advise building a new replica until this is
  fixed. With 1 GB it failed in 2 of 2 tries, also with this setting.
- **Don't copy the primary's data folder to make a replica** (measured in v1.62.23). Rows
  that were deleted can come back on it, without an error. Start a new replica with an
  empty folder instead. This is only about replicas: a
  [stopped copy](../operations/backup.md) is still the right backup of a single server.
- **On a replica, a read of a large table can miss a few rows while `UPDATE`s arrive from
  the primary** (measured in v1.62.23, not fixed in v1.62.24). In a table with 100,000
  rows, 3 of 30 reads missed one to four rows, without an error. The table itself was
  complete, and a later read showed all rows. `COUNT(*)` was right every time.

  We didn't see this with 200 or 5,000 rows, and never on a primary or a standalone
  server. **Read from the primary when every row matters,** for example for an export or
  for bills.
- **Automatic failover can lose confirmed rows. Don't set `REDDB_SUPERVISOR_PEERS`
  for a primary with replicas** (measured in v1.62.23, with three servers and the
  default times). Two servers can accept writes as primary at the same time.
  Afterwards, each one lacks rows that the other had confirmed, and there is no
  error. We saw this in three cases:
  - A primary loses its connection to the other servers. It keeps accepting writes
    after they have chosen a new primary. In our tests, both accepted writes for
    about 8 seconds.
  - An old primary starts again while it is still cut off. It also accepts writes,
    for 20 seconds in our test.
  - An old primary has come back as a replica and is then restarted with
    `--role primary`. It becomes a second primary, even when the network is fine.
    Both still accepted writes when our test ended after 30 seconds.

  A shorter lease doesn't solve this: confirmed rows were still lost in our tests.
  The old primary reports `healthy` as a replica, although its data is different. If
  a failover has already happened on your servers, compare their rows and don't rely
  on that status.
- **With `VERSIONED` tables and other `VERSIONED` collections, work on a branch, `MERGE` and
  `RESET` leave wrong data in `main` on replicas** (measured in v1.62.23 and v1.62.24; a fix
  is planned). Rows that you update or delete on a branch disappear from `main` there. Merged
  rows don't arrive. After a `RESET`, the table can look empty after the next change, and new
  rows stay hidden. If the replica takes over, it stays like that. The primary isn't affected.

  After each of these, start each replica again with an empty data folder and wait until it
  has caught up. **After a `RESET`, or a `MERGE` into a `main` that has no new checkpoint of
  its own, even the new replica is only right at its start:** rows that you update or delete
  later stay there in their old form. Don't read these collections from a replica then, and
  start it again with an empty folder right before a planned takeover.
- **Run branch commands only on the primary** (measured in v1.62.23 and v1.62.24; a fix is
  planned). A replica accepts `CHECKPOINT`, `MERGE`, `RESET` and `REVERT` and changes its own
  copy. Later changes from the primary can stay hidden there, also after the replica becomes
  the primary. If one of these commands ran on a replica, build that replica again from an
  empty folder before a takeover. Reading a branch with `CHECKOUT` and reading an old
  checkpoint with `AS OF` are safe on a replica.
- **Messages moved with `QUEUE MOVE` are missing on replicas** (not new: measured in v1.62.23
  and v1.62.24; a fix is planned). A replica removes the messages from the source queue but
  doesn't add them to the target queue. There is no error, and the primary is right. If this
  replica takes over, the moved messages are lost.

  **Don't use `QUEUE MOVE` on a primary with replicas.** Read the messages, push them to the
  target queue, and then acknowledge them in the source queue. If the work stops between the
  last two steps, a message can be in both queues.

  If you have already used `QUEUE MOVE`, build each replica again from an empty folder while
  the primary is running, before you promote one. See
  [Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).
- **After a takeover, a queue can accept a second message with the same `DEDUP` key** (not
  new: measured in v1.62.23 and v1.62.24; a fix is planned). A replica gets the message, but
  not its key. A replica that you build again from an empty folder has the keys used until
  then, but not the later ones. Make sure that your consumers can handle the same message
  twice after a takeover.
- **After a manual promotion, a replica can miss rows and still report `healthy`**
  (measured in v1.62.23). This happens if it keeps its old folder, gets the new term,
  and has rows that the promoted server never received. Start every other server with
  an empty folder and the new term: follow
  [the promotion steps](../operations/runbook.md#3-failover-and-promotion). Without
  the new term, a server gets no new rows. Its status is `connecting`, with
  `incoming term 1 is behind current term 2`, but `/health/ready` still answers `200`.
- **A replica that reports `stalled_gap` has stopped** (measured in v1.62.23). Check `GET /replication/status` on
  each replica. A replica in this state gets no more changes, and it can miss changes that the
  primary confirmed. The primary keeps them all. **Don't promote this replica.** Do this, in
  this order:
  1. Make sure that the primary has free disk space.
  2. Restart the primary.
  3. Build every replica again from an empty folder. See
     [Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).
- **After a crash of the primary, a replica can keep old or deleted rows** (measured in
  v1.62.23, not fixed in v1.62.24). If the primary stops suddenly while it runs a single
  `UPDATE` or `DELETE`, the replica can miss that change for good. Later confirmed
  changes to the same rows can be missing there too. The replication status doesn't show
  it, and a restart of the replica doesn't repair it. If the crash came during the
  `INSERT` of a single document, the replica can also have a document that the primary
  doesn't have.

  **After a crash of the primary, build each replica again, before you promote one.** Stop
  all writes while you do it, or send them from one client only:
  1. Check that the primary has at most 700 MB of rows and free memory of about 11 times
     that size. Set `REDDB_GRPC_MAX_MESSAGE_BYTES=4000000000` on the primary and on the
     replica, and restart the primary once. See
     [Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).
  2. Stop the replica and move its data folder away. Don't delete it yet.
  3. Start the replica with an empty folder and its other settings unchanged. It copies
     everything from the primary. Never start it with a copy of the primary's folder.
  4. Compare the number of rows in your tables with the primary. Then delete the old
     folder.

  A replica can also be far behind after a large `UPDATE`, and nothing is lost then. In a
  table with 100,000 rows, an `UPDATE` of 8,000 rows took about 40 seconds to arrive.
  During that time the replica's own status says `healthy`, with a lag of 0. To see how
  far it is behind, look at `replication_lag_lsn` in `/replication/status` on the primary.

  **A replica that misses a row can also stop later.** If the primary deletes a row that
  the replica doesn't have, the replica process can end, and then it can end again at
  every start. Build it again with the same steps.

  **If the primary doesn't come back,** you can't do this first. The replica that you
  promote can then have old or deleted rows, so check your important data.

  Changes inside a transaction aren't affected. Use one for an `UPDATE` or `DELETE` that
  a replica must not miss:

  ```sql
  BEGIN;
  DELETE FROM users WHERE id = 5;
  COMMIT;
  ```

  We tested this only over RedWire, with all three statements on the
  [same connection](../query/transactions.md).

  Keep these transactions small. The next entry says why.
- **A row or a transaction (`BEGIN` to `COMMIT`) with more than about 1 MiB of changes
  stops the replicas** (measured in v1.62.23). The primary confirms the change, but the
  replicas get neither this change nor any later one, also after a restart. In our test, an `UPDATE`
  of 3,000 small rows in a transaction worked, and one of 4,000 rows stopped the replica.

  Without `BEGIN`, large statements with small rows reached the replica: an `UPDATE` of
  8,000 rows, and an `INSERT` and a `DELETE` of 30,000 rows.

  `/replication/status` on the replica then shows `connecting` and
  `logical record at LSN … exceeds WAL stream chunk limit`, but `/health/ready` still
  answers `200`. To repair it, build the replica again with the four steps of the entry
  above.

  **On a primary, a transaction with more than about 4 MiB of changes fails** with
  `transaction replication buffer limit exceeded`, and changes nothing. Run `ROLLBACK`,
  and split the change into smaller transactions.
- **Up to v1.62.23, a `DELETE` with `LIKE` can delete every row.** In some places
  `LIKE` is false for every row, without an error. Both of these statements empty
  the table:

  ```sql
  DELETE FROM t WHERE NOT (LOWER(email) LIKE '%@example.com')

  DELETE FROM side WHERE NOT EXISTS (
    SELECT 1 FROM t WHERE t.n = side.n AND t.email LIKE '%@example.com')
  ```

  `LIKE` never matches in these places:
  - in parentheses, when it compares anything other than a column with a text:
    `(LOWER(email) LIKE 'a%')`, `(email LIKE other_column)`;
  - inside `EXISTS` and `NOT EXISTS`. `ENDS WITH` doesn't match there either, and
    `STARTS WITH` not on a column with numbers;
  - in a `CASE` of an `UPDATE`:
    `SET name = CASE WHEN email LIKE 'boss%' THEN 'B' ELSE 'A' END` stores `'A'` in
    every row. `~` doesn't match there either, nor in the `WHERE` of a `JOIN`.

  `WHERE email LIKE 'a%'` on a column works, but it can miss rows: `LIKE '50%'`
  doesn't find `50%off`, because the value has a `%` in the same place, and
  `LIKE 'jo_o'` doesn't find `joão`, because `_` doesn't match a letter with an
  accent.

  Later versions give the right answer in all of these places, so a `DELETE` with
  `LIKE '50%'` can remove more rows there than before. Until you upgrade, use
  `ILIKE`, which ignores upper and lower case. It finds all of these rows. You can
  also write `NOT IN (SELECT ...)` instead of `NOT EXISTS`.
  **Don't use `ILIKE` directly on a column with numbers.** It never matches there, so
  inside `NOT EXISTS` it also deletes every row. Write
  `CAST(num AS TEXT) ILIKE '7%'`.
- **After `CREATE INDEX`, conditions on the indexed column can miss rows until
  the server restarts** (`BTREE` and `UNIQUE`, v1.60.6 to v1.62.23). There is no
  error, and a `DELETE` can remove rows that it should keep: with an index on
  `users.state`,
  **`DELETE FROM files WHERE owner NOT IN (SELECT id FROM users WHERE state >= 1)`
  also deletes files of users with state 1 who were added after the index**,
  because the inner `SELECT` doesn't find them. An index on one column is
  affected:
  - `<`, `>`, `>=`, `BETWEEN`, `IN` and `OR` on that column miss rows that were
    inserted or updated since `CREATE INDEX`, in `SELECT`, `UPDATE` and `DELETE`;
  - they also miss older rows that are on disk but not in memory, as after a
    restart or in a large table: in a test with 50,000 rows, `v >= 0` returned
    5,000;
  - a `SELECT` can return a row by a value that it no longer has.

  In our tests on v1.62.23, a primary and folders from v1.60.4 didn't have this problem.
  The query in the next entry shows whether your database can have it.

  The stored rows are right. So are `v = 10`, `HASH` indexes, primary keys and
  indexes on two columns, and `UNIQUE` still refuses duplicates. Creating the index
  after the rows doesn't help, because later rows are still missed. Until the fix,
  do one of these:
  - restart the server after every `CREATE INDEX`;
  - create the index with `USING HASH`;
  - remove the index: `DROP INDEX name ON table`.
- **While a transaction is open, queries don't use indexes** (measured in v1.62.24). The results
  are right, but on large tables the queries are much slower:
  - **Inside `BEGIN ... COMMIT`,** every `SELECT` and every `UPDATE` with a `WHERE` reads the
    whole table. Run single statements without `BEGIN`, and use a transaction only where several
    changes belong together. Check whether your framework or ORM opens a transaction for every
    request.
  - **On all other connections,** queries read the whole table too, as long as the transaction is
    open, even if it is idle. End each one soon with `COMMIT` or `ROLLBACK`.
- **`INSERT` into a large table with a `UNIQUE` column is slow** (measured in v1.60.6 to
  v1.62.23, not fixed in v1.62.24). This query returns `1` if your database is affected,
  and `0` if not:

  ```sql
  SELECT value FROM red.stats
  WHERE collection = 'red.memory_budget' AND metric = 'bounded_disk_residency';
  ```

  It works over HTTP and the PostgreSQL port. If your server requires a login, run it as
  the first administrator; in our test, other users got an error.

  **Affected are standalone databases that v1.60.6 or later created,** and older ones that
  were opened with `--bounded-disk-residency`. Folders from v1.52.0 and v1.60.4 stayed
  fast after an upgrade to v1.62.23, and so did a primary.

  Once the table is on disk, each new row reads the whole table. With about 39,000 rows,
  an `INSERT` of 500 rows took more than 20 seconds. In a table with a million rows, an
  `INSERT` of one row takes about 1.5 seconds, so smaller `INSERT`s don't solve it. A
  `PRIMARY KEY` column isn't affected, but other `UNIQUE` columns in the same table are.

  After 30 seconds, an HTTP client gets `request deadline expired during engine execution`.
  **The server continues, and all rows can still be saved.** Check whether they are there
  before you send them again.

  **Create a `HASH` index on the column:**

  ```sql
  CREATE UNIQUE INDEX users_email ON users (email) USING HASH;
  ```

  This also works for a table that is already slow, without a restart. In our tests,
  `INSERT` was then fast, and duplicates were still refused. Up to v1.62.23, don't leave
  out `USING HASH`, and don't use `BTREE`: such an index can miss rows (see the entry above).
- **From v1.62.24, range conditions can be slower than in v1.62.23** (a fix is planned). The
  results are correct. A condition with `BETWEEN`, `<`, `<=`, `>` or `>=` on a column with a
  `BTREE` index can read the whole table instead of the index:
  - **Small ranges, up to about 3% of the rows,** are slow until the first checkpoint after
    `CREATE INDEX`. Call `POST /checkpoint` once after you create the index,
    while no updates are running.
  - **Larger ranges** stay slow after a checkpoint, and there is no setting for this. In
    v1.62.23, they were just as slow after a restart.

  Conditions with `=` aren't affected.
- **Large tables with steady updates get slower, and their file grows** (measured in
  v1.62.23; a fix is planned). This affects tables with more than 32,768 rows, and old
  versions of updated rows count too. The automatic cleanup can't keep up. No data is
  lost, and there is no error. In our test with 100,000 rows and about 460 updates a
  second, the file grew from 62 to 781 MB in 30 minutes, and a `SELECT` over the table
  took 1.4 s instead of 0.2 s.

  To check a table, compare `entities` in `SHOW COLLECTIONS` with `SELECT COUNT(*)`. If it
  is much higher, stop the updates and call `POST /checkpoint` once a second until the two
  numbers match. With a login, this needs a user with the role `write` or `admin`. The file
  itself doesn't get smaller. A restart doesn't help. If you can't pause the updates, the
  table keeps growing until you can.

  On a primary, `POST /checkpoint` doesn't remove old versions. See the next entry.
- **On a primary, old versions of updated rows are never removed** (measured in v1.62.23;
  a fix is planned). The same is true for its replicas. This affects tables of any size,
  also when no replica is connected. Every `UPDATE` leaves one stored row behind, so the
  database folder, the memory use and the time to read a whole table keep growing. In our
  test, 900,000 updates in 30 minutes turned 100,000 stored rows into 1,000,000. Memory
  grew from 200 to 788 MB.

  `POST /checkpoint` doesn't remove the old versions while the server runs as a primary. To
  remove them, plan a short stop in which the server runs once without replication.

  **Nothing may write while replication is off (steps 2 and 3).** Existing replicas never
  get such a write, and there is no error or warning. If it happened, build the replicas
  again in empty folders.

  1. Stop all writes, and wait until the replicas have the same rows as the primary.
  2. Stop the primary. Start it on the same folder with the same options, but without
     `--role primary`.
  3. Call `POST /checkpoint` about once a second, until `entities` in `SHOW COLLECTIONS` is
     the same as `SELECT COUNT(*)` for each of your tables.
  4. Stop the server, and start it as a primary again. The replicas continue where they
     were. You don't have to build them again.

  This cleans up the primary only. The replicas keep their own old versions.
- **The write-ahead log can grow past 1 GB** (measured in v1.62.23). Outside a cluster, the
  size of the log alone doesn't start a checkpoint. In our test with 20,000 rows and 500
  updates a second, `data.rdb-uwal` grew to 1 GB in 30 minutes. Stop the updates, then call
  `POST /checkpoint`: it makes the log small again. In one measurement on a single server,
  one call took it from 227 MB to under 1 MB. It also works on a primary. There, a second
  log, `data.rdb.logical.wal`, stays as large as it was.
- **A `UNIQUE` index on a field or column named like an SQL word accepts duplicates if
  the name isn't in quotes** (measured in v1.62.23, not fixed in v1.62.24). There is no
  error, and `ON CONFLICT` then stores a second row or document. This affects document
  fields, and table columns that were created with quotes, such as `"key"`.

  Affected names, as far as we tested: `k`, `key`, `mode`, `level`, `priority`, `text`,
  `data`, `path`, `format` and `order`. These work: `type`, `name`, `email`, `status` and
  `user`.

  **Write the name in quotes when you create the index:**

  ```sql
  CREATE UNIQUE INDEX tokens_key ON tokens ("key") USING HASH;
  ```

  If you already have an index made without quotes:

  1. Look for duplicates:
     `SELECT key, COUNT(*) AS n FROM tokens GROUP BY key HAVING COUNT(*) > 1`.
  2. Remove the rows or documents that you don't want to keep.
  3. Drop the index with `DROP INDEX tokens_key ON tokens`, and create it again with
     quotes. While there are duplicates, this gives an error that names two of the rows.
- **`red restore` reports success when the tables don't exist, but the new tables have
  no constraints** (measured in v1.62.23, not fixed in v1.62.24). They
  have no primary key, no `UNIQUE`, no `NOT NULL`, no defaults, no indexes and no column
  types. They accept duplicates, compare dates as text, and `SUM` on a `DECIMAL` column
  returns `NULL`.

  **Create the tables and indexes before the import.** If you already imported without
  them, [these steps](https://github.com/reddb-io/reddb/blob/v1.62.24/docs/legacy/operations/cli-logical-export.md#export-and-import-rows) correct
  it.
- **After `red restore` into a new file, the first start with a login fails** (measured in
  v1.62.23, not fixed in v1.62.24). The server stops with `persistent database is marked
  bootstrapped but its authentication state is empty`. The rows are in the file, but you
  can't create an administrator for it.

  Start the new server and create the administrator **before** the import, and import only
  your own rows. [These steps](https://github.com/reddb-io/reddb/blob/v1.62.24/docs/legacy/operations/cli-logical-export.md#if-the-new-database-uses-a-login)
  also help if you already have the error.
- **After `red restore`, `SERIAL` and identity columns start at 1 again** (measured in
  v1.62.23, not fixed in v1.62.24). This also happens when you create the tables first,
  and there is no error. In a table without a primary key, a new row can get an `id` that
  already exists. With a primary key, such an `INSERT` fails.

  Before the import,
  [move the numbers forward](https://github.com/reddb-io/reddb/blob/v1.62.24/docs/legacy/operations/cli-logical-export.md#move-serial-and-identity-numbers-forward).
- **`red restore` refuses every row of a table with `GENERATED ALWAYS AS IDENTITY` or
  `timestamps = true`** (measured in v1.62.23, not fixed in v1.62.24). It lists an error
  for each row and ends with exit code 1. Before the import,
  [change the table definition](https://github.com/reddb-io/reddb/blob/v1.62.24/docs/legacy/operations/cli-logical-export.md#change-the-table-definitions).
- **`SHOW CREATE TABLE` doesn't show masks, tenancy or row policies** (measured in
  v1.62.23, not fixed in v1.62.24). If you use its answer to create a table in another
  database, bring them back yourself before users can reach it. Follow
  [these steps](https://github.com/reddb-io/reddb/blob/v1.62.24/docs/legacy/operations/cli-logical-export.md#move-tables-to-a-new-database).

  It also returns the default of a `DATE` column without quotes, as in
  `DEFAULT = 2025-01-01`. That statement gives a syntax error. Write
  `DEFAULT = '2025-01-01'`.

  Options such as `TTL`, `append_only`, `VERSIONED`, partitions and events are missing
  too, and a `VIRTUAL` column is shown as `STORED`. See
  [the full list](https://github.com/reddb-io/reddb/blob/v1.62.24/docs/legacy/operations/cli-logical-export.md#change-the-table-definitions).
- **`UPDATE ... WHERE id NOT IN (SELECT ...)` changes every row, and
  `UPDATE ... WHERE id IN (SELECT ...)` changes none** (measured in v1.62.23).
  There is no error. `SELECT` and `DELETE` run the inner `SELECT`. Until the fix,
  read the IDs of the rows that you want to change with a `SELECT`, and write one
  `UPDATE` for each: `UPDATE t SET n = 0 WHERE id = 4`.
- **`DELETE ... WHERE id NOT IN ($1, $2)` can delete every row** (measured in
  v1.51.1 to v1.62.23). When `id` is a `UUID` column, this statement deletes all
  sessions, also the two that it should keep:

  ```sql
  DELETE FROM sessions WHERE id NOT IN ($1, $2)
  ```

  There is no error. The server compares the text in `$1` with the stored `UUID`,
  and finds them different. One parameter in the list is enough. `SELECT` and
  `UPDATE` use the wrong rows in the same way. So do most other types, such as
  `DATE`, `TIMESTAMP`, `DECIMAL`, `MONEY`, `TIME`, `EMAIL`, `URL` and IP addresses,
  and numbers sent as text. A whole number for a `FLOAT` column is also different.
  Until the fix, put the type of the column around every parameter:

  ```sql
  DELETE FROM sessions WHERE id NOT IN (CAST($1 AS UUID), CAST($2 AS UUID))
  ```

  This is right for all the types above. For `TIMESTAMP`, send seconds since 1970.
  A value that isn't a `UUID` then gives an error, and a `NULL` in the list deletes
  nothing. For `UUID`, values in the text of the statement are right too:
  `id NOT IN ('6f1c...', '9b2e...')`. Your application must then quote and check
  them itself, so prefer `CAST`.

  Two more forms have this problem, with the same solution:
  - `NOT IN (SELECT ...)` when the two columns have different types, such as `UUID`
    and `TEXT`, or `DECIMAL` and `INT`. In a `DELETE`, write
    `id NOT IN (SELECT CAST(session_id AS UUID) FROM active)`;
  - a function around the column, such as `COALESCE(paid_on, due_on) NOT IN (...)`,
    also without parameters.
- **A condition on an `ENUM` column never finds its value, and `<>` and `NOT IN`
  match every row** (measured in v1.51.1 to v1.62.23). There is no error:
  **`DELETE FROM orders WHERE status <> 'paid'` deletes the paid orders too**, and
  `status = 'paid'` finds nothing. Until the fix, don't use an `ENUM` column in the
  condition of a `DELETE` or `UPDATE`. Use a `TEXT` column, or read `id` and
  `status` first and choose the ids in your application. `SELECT` returns the
  position of the value in the list, counted from 0. `COLOR`, `LATITUDE`,
  `LONGITUDE`, `BLOB` and `BYTEA` columns have the same problem, but are right with
  `CAST`, such as `color <> CAST($1 AS COLOR)`.
- **A condition on a date, a decimal or another typed column can match the wrong
  rows** (measured in v1.62.23). The server compares the stored number with your
  text character by character, without an error.
  **`DELETE FROM t WHERE created < '2025-06-01'` deletes every row when `created`
  is a `TIMESTAMP`, `TIMESTAMPTZ` or `TIMESTAMP_MS` column**, also with `$1`.
  `SELECT` is wrong in the same way: `created >= '2025-06-01'` finds nothing. The
  built-in `created_at` and `updated_at` behave like this too. Until the fix, write
  a date or time with `CAST`. **Before a `DELETE` or `UPDATE` with such a condition,
  choose the rows by their ID**, as described at the start of this list.

  | Column | Wrong | Write this instead |
  |---|---|---|
  | `TIMESTAMPTZ`, `TIMESTAMP_MS` | `created < '2025-06-01'`, `created < 1748736000000` | `created < CAST('2025-06-01T00:00:00Z' AS TIMESTAMPTZ)` |
  | `TIMESTAMP`, `created_at` | `created < '2025-06-01'` | seconds since 1970: `created < CAST(1748736000 AS TIMESTAMP)` |
  | `DATE` | `d < '2025-06-01'`, `d = '2025-06-01'` | `d < CAST('2025-06-01' AS DATE)` |
  | `DECIMAL`, `NUMERIC` | `amount < 50`, `amount = 50`, `ORDER BY amount` | `CAST(amount AS FLOAT) < 50`, `ORDER BY CAST(amount AS FLOAT)` |
  | `INT`, `BIGINT` | `n < '50'` | `n < 50`, without quotes |

  **Correction: until 23 December 2026 this page recommended a plain number of
  milliseconds for `TIMESTAMPTZ` and `TIMESTAMP_MS`. That isn't safe.** Dates from
  1970 to 9 September 2001 have fewer digits and count as later, so
  `DELETE ... WHERE created >= 1748736000000` also deletes a row from 1985.
  A plain number of seconds for `TIMESTAMP` is right with `<`, `<=`, `>`, `>=` and
  `BETWEEN`. With `=` or `IN` it can miss rows when the column has an index.
  In a list for `CAST(amount AS FLOAT) IN (...)`, write `7.0`, not `7`.

  `MIN` and `MAX` of a `DECIMAL` are wrong as well. With the amounts 100, 200 and
  7, `amount < 50` matches 100 and 200. `<`, `>`, `BETWEEN` and `ORDER BY` are also
  wrong for `MONEY`, `PORT`, `PHONE`, `SEMVER`, `LATITUDE`, `LONGITUDE`, IP
  addresses and networks. Don't use them in a `DELETE` or `UPDATE` there.

  **A `JOIN` finds no match between columns of different types**, such as
  `DECIMAL` and `INT`, `DATE` and `TIMESTAMP`, or `UUID` and `TEXT`. So
  `LEFT JOIN b ON a.v = b.v WHERE b.id IS NULL` returns every row of `a`, and
  `DELETE FROM a WHERE id IN (...)` with that query deletes all of them. Give both
  columns the same type first. `INT`, `BIGINT` and `FLOAT` are right with each
  other.

  **Versions after v1.62.23** read the text as a value of the column's type, also
  in `NOT IN`, for `ENUM` columns and in a join of two columns with different
  types. Text without a time zone is UTC, and a date alone is its midnight. Text
  that the type cannot hold, such as `created < 'yesterday'`, is an error. The
  `CAST` in the table above stays right.

  A plain number next to `TIMESTAMP` is always seconds. Next to `TIMESTAMPTZ` and
  `TIMESTAMP_MS`, its size tells the unit: below 10,000,000,000 it is seconds, then
  milliseconds, and from 300,000,000,000,000 on microseconds or nanoseconds. For
  milliseconds from September 1969 to April 1970, use `CAST` with a date.

  Still open in those versions:

  - On a subquery and in `HAVING`, write a number for an `INT` or `FLOAT` column
    without quotes, and compare `created_at` with seconds. An `ENUM` column gives
    an error there. Put its condition into the subquery.
  - Next to an expression, text that is no number is an error only in a write and
    only with `<`, `>` and `BETWEEN`. `DELETE FROM t WHERE COALESCE(n, 0) <> 'abc'`
    and `COALESCE(n, 0) NOT IN ('abc')` still delete every row. Compare the plain
    column instead: there, such text is refused.
  - A `TIME` column still accepts text that is no time. `c < 'abc'`, `c <> 'abc'`,
    `c >= ''` and `c NOT IN ('abc', '10:00:00')` can match every row, and a
    `DELETE` then removes them. Check the text before you send it.
  - A join of a `TEXT` column with a number finds only text that is written like
    the number: `'7'`, but not `'7.0'`.
  - A join of two `ENUM` columns compares the positions in their lists. Use it
    only when both lists are the same.
  - `CASE`, `EXISTS`, `MERGE` and `DELETE ... USING` give an error for many pairs
    of different types.
  - `GROUP BY` and `DISTINCT` keep `7` and `7.0` apart in a `DECIMAL_TEXT` column.
    `DECIMAL`, `NUMERIC` and `MONEY` are right.
  - A window function with `ORDER BY` on a `MONEY` column doesn't sort it.
- **A `DELETE` can remove every document when its condition uses a field inside an
  object. The documents are lost** (measured in v1.62.23). In a document collection,
  `DELETE` and `UPDATE` read such a field as empty, but `SELECT` reads it correctly. For
  documents like `{"deep": {"org": "globex"}}`, this statement deletes **all** documents,
  also those of `globex` and `umbra`:

  ```sql
  DELETE FROM docs WHERE deep.org NOT IN ('globex', 'umbra')
  ```

  `NOT (deep.org = 'globex')`, `NOT LIKE` and `IS NULL` do the same, and an `UPDATE` with
  these conditions changes every document. With `=`, `<>`, `IN`, `LIKE` and `IS NOT NULL`,
  nothing is deleted or changed, and there is no error.

  **Write the table name and `body.` in front of the field:**

  ```sql
  DELETE FROM docs WHERE docs.body.deep.org NOT IN ('globex', 'umbra')
  ```

  This still deletes documents without the field. To keep them, add
  `AND docs.body.deep.org IS NOT NULL`. The same is true for the examples in the next two
  entries.

  In a `SELECT` that gives the table an alias, write the alias instead, such as
  `d.body.deep.org`. Use this form only if your documents don't have their own field
  called `body`.

  In our tests, `SELECT`, `UPDATE` and `DELETE` then used the right documents with all of
  these conditions. **Running a `SELECT` with `deep.org` first is not a safe check:** it
  shows the right documents, and the `DELETE` still removes all of them. Fields at the
  top level of a document aren't affected, and neither are JSON columns in tables.
- **In a `JOIN`, a field inside an object is empty if you leave out the table name. A
  `DELETE` can then remove every document** (not new: measured in v1.52.0 to v1.62.23; a fix
  is planned). `body.` alone isn't enough here. In a `SELECT` with a `JOIN`, `deep.org` and
  `body.deep.org` have no value in the `WHERE`: `=` finds nothing, and `NOT IN` and
  `IS NULL` match every document. There is no error. This statement deletes **all**
  documents that have a row in `sales`, also those of `globex` and `umbra`:

  ```sql
  DELETE FROM docs WHERE id IN (
    SELECT docs.id FROM docs JOIN sales s ON s.doc_id = docs.id
    WHERE body.deep.org NOT IN ('globex', 'umbra'))
  ```

  **Write the table name or its alias first,** then `body.`:

  ```sql
  DELETE FROM docs WHERE id IN (
    SELECT docs.id FROM docs JOIN sales s ON s.doc_id = docs.id
    WHERE docs.body.deep.org NOT IN ('globex', 'umbra'))
  ```

  From v1.62.24, an `UPDATE` with the first subquery changes every such document too. Up to
  v1.62.23, it changes nothing.

  `JSON` columns in tables have the same problem in a `JOIN`. Write only the table name or
  alias there, without `body.`: `orders.info.city`.

  Use the same form in `ORDER BY`, with and without a `JOIN`. `ORDER BY deep.n` can sort
  documents in the wrong order, and a `DELETE` with `ORDER BY` and `LIMIT` in its subquery
  then removes the wrong ones. `ORDER BY docs.body.deep.n` is right.

  **In a `JOIN`, this form isn't enough for `GROUP BY` and for functions.** `GROUP BY
  docs.body.address.city` returns one group with `NULL`, `SUM` and `AVG` return `NULL`, and
  `COUNT` returns 0. Take the fields out of the object before the `JOIN`:

  ```sql
  SELECT d.city AS city, COUNT(*) AS c, SUM(d.n) AS total
  FROM (SELECT no, docs.body.address.city AS city, docs.body.address.n AS n FROM docs) d
  JOIN sales s ON s.doc_no = d.no
  GROUP BY d.city
  ```

  **With three or more tables in the `JOIN`, this form alone isn't enough.** See the next
  entry.
- **In a `JOIN` of three or more tables, a field inside an object is empty unless its table
  comes last. A `DELETE` can then remove every document** (not new: measured in v1.52.0 to
  v1.62.23; a fix is planned). This happens even when you write the table name or alias. It
  affects documents and `JSON` columns in tables, in `WHERE`, in `ORDER BY` and in the
  select list. `=` finds nothing, and `NOT IN` and `IS NULL` match every document. There is
  no error. This statement deletes **all** documents with a sale, also those of `globex` and
  `umbra`:

  ```sql
  DELETE FROM docs WHERE id IN (
    SELECT d.id FROM docs d JOIN sales s ON s.doc_id = d.id
    JOIN stores t ON t.id = s.store_id
    WHERE d.body.deep.org NOT IN ('globex', 'umbra'))
  ```

  From v1.62.24, an `UPDATE` with this subquery changes every such document too. Up to
  v1.62.23, it changes nothing.

  **Take the field out of the object before the `JOIN`:**

  ```sql
  DELETE FROM docs WHERE id IN (
    SELECT d.id FROM (SELECT id, docs.body.deep.org AS org FROM docs) d
    JOIN sales s ON s.doc_id = d.id
    JOIN stores t ON t.id = s.store_id
    WHERE d.org NOT IN ('globex', 'umbra'))
  ```

  If only one table has such fields, you can also put it last:

  ```sql
  DELETE FROM docs WHERE id IN (
    SELECT d.id FROM sales s JOIN stores t ON t.id = s.store_id
    JOIN docs d ON d.id = s.doc_id
    WHERE d.body.deep.org NOT IN ('globex', 'umbra'))
  ```

  For a `JSON` column in a table, leave out `body.`:
  `SELECT id, orders.info.city AS city FROM orders`. Top-level fields and ordinary columns
  aren't affected.
- **A table name or alias in another case than in `FROM` isn't recognized. A `DELETE` can
  then remove every row** (not new: measured in v1.52.0 to v1.62.23; a fix is planned).
  Upper and lower case count. After `FROM orders o`, `O.status` and `Orders.status` have no
  value, and there is no error. This applies to tables and documents. Both statements
  delete **every** row, also the orders that are `open` or `paid`:

  ```sql
  DELETE FROM orders WHERE Orders.status NOT IN ('open', 'paid')
  ```

  ```sql
  DELETE FROM orders WHERE id IN (
    SELECT o.id FROM orders o JOIN customers c ON c.order_id = o.id
    WHERE O.status NOT IN ('open', 'paid'))
  ```

  `IS NULL` does the same, and an `UPDATE` with `Orders.status NOT IN (...)` changes every
  row. In a `JOIN`, `=` and `ON` match nothing, and `ORDER BY O.n LIMIT 1` can return the
  wrong row.

  **Write the name exactly as in `FROM`,** here `orders.status` or `o.status`. Running a
  `SELECT` with `Orders.status` first is not a safe check: on a table, it can show no rows,
  and the `DELETE` still removes all of them.
- **A column, alias or index name in another case is taken as a new name, without an error.
  A `UNIQUE` index then accepts duplicates** (not new: measured in v1.62.23; a fix is
  planned). In a table `users` with the columns `email` and `n`:

  - `CREATE UNIQUE INDEX users_email ON users (Email)` protects nothing, and duplicates in
    `email` are accepted. You can see it in the answer: `0 entities indexed` on a table that
    has rows.
  - `UPDATE users SET N = 5` writes to a second column, `N`. The old value is still in `n`.
  - `INSERT INTO users (id, Email) ...` also writes to a second column, and `email` stays
    empty.
  - `ORDER BY total` doesn't sort by the alias `Total`. With `LIMIT`, you can get the wrong
    row.
  - `DROP INDEX USERS_EMAIL ON users` says that the index was dropped, but `users_email` is
    still there.
  - In a condition, it has the same effect as a misspelled column name:
    `DELETE FROM users WHERE Email IS NULL` deletes every row. See the entry "A misspelled
    column name can match every row".

  The same is true for document collections and their fields. **Write every name exactly as
  you created it.** To repair a `UNIQUE` index:

  1. Drop the wrong index: `DROP INDEX users_email ON users`.
  2. Find the duplicates, and correct or delete them:
     `SELECT email, COUNT(*) AS c FROM users GROUP BY email HAVING COUNT(*) > 1`.
  3. Create the index with the right name: `CREATE UNIQUE INDEX users_email ON users (email)`.
     If there are still duplicates, you get an error, and no index is created.
- **Up to v1.62.23, a `DELETE` can delete every row when it chooses its rows with a
  `JOIN` that has a subquery in its `WHERE`** (measured in v1.62.6 to v1.62.23). The
  subquery never runs, and there is no error. This statement deletes every user with
  an order, also the blocked ones:

  ```sql
  DELETE FROM users WHERE id IN (
    SELECT u.id FROM users u JOIN orders o ON o.user_id = u.id
    WHERE u.id NOT IN (SELECT user_id FROM blocked))
  ```

  `INSERT ... SELECT` writes too many rows in the same way. In a `SELECT` with a
  `JOIN`, `NOT IN (SELECT ...)` keeps every row, `IN`, `=` and `<>` with a subquery
  keep none, and a subquery in the select list gives `false` or `NULL`. Until you
  upgrade, put the condition in the `FROM`:
  `FROM (SELECT id FROM users WHERE id NOT IN (SELECT user_id FROM blocked)) u JOIN ...`.
  **v1.62.24 fixes these forms and refuses a subquery that uses `EXISTS`:** see the next
  entry.
- **Up to v1.62.23, a `DELETE` can delete every row when it chooses its rows with a
  `JOIN` and a `NOT IN (SELECT ...)` that uses `EXISTS`** (measured in v1.62.23). There
  is no error. This statement should keep the users with an active block, but it deletes
  every user with an order:

  ```sql
  CREATE VIEW blocked_now AS SELECT user_id FROM blocked b
    WHERE EXISTS (SELECT 1 FROM active a WHERE a.block_id = b.id);

  DELETE FROM users WHERE id IN (
    SELECT u.id FROM users u JOIN orders o ON o.user_id = u.id
    WHERE u.id NOT IN (SELECT user_id FROM blocked_now))
  ```

  The same happens with `NOT EXISTS`, and without a view when the `EXISTS` reads only
  its own table, such as `EXISTS (SELECT 1 FROM active WHERE active.block_id = 7)`.
  `INSERT ... SELECT` writes too many rows in the same way. **From v1.62.24, the server
  refuses these statements with an error.**

  A `SELECT` with the same condition shows the same wrong rows. If it shows a row that
  you want to keep, don't run the `DELETE`. A right result is no proof: up to
  v1.62.23, a `DELETE` can remove rows that the `SELECT` doesn't show. Use `IN` instead
  of `EXISTS`, and no `JOIN`:

  ```sql
  DELETE FROM users WHERE id IN (SELECT user_id FROM orders)
    AND id NOT IN (SELECT user_id FROM blocked
                   WHERE id IN (SELECT block_id FROM active))
  ```

  This `DELETE` is right in both versions. An `UPDATE` with this second condition
  changes nothing in v1.62.23 and is right in v1.62.24. From v1.62.24, `IN` instead of
  `EXISTS` is enough, also in the view, and the `JOIN` can stay.
- **Up to v1.62.23, `UPDATE ... SET` with a subquery inside `CASE` stores the wrong
  value in every row** (measured in v1.62.6 and v1.62.23), without an error.
  `SET state = CASE WHEN id IN (SELECT ...) THEN 'x' ELSE 'y' END` stores `'y'`
  everywhere. From v1.62.24, the server refuses this statement with an error. In
  every version, run the subquery first and write its values in the statement:
  `CASE WHEN id IN (1, 3) THEN 'x' ELSE 'y' END`.
- **In a `JOIN`, the columns of a `WITH` name have no value** (not new: measured in v1.52.0
  to v1.62.23; a fix is planned). There is no error. With `LEFT JOIN v`, the conditions
  `v.user_id IS NULL` and `v.total NOT IN (...)` match every row. A `JOIN` without `LEFT`
  can find no rows at all. Without a `JOIN`, `WITH` is right. **An `INSERT` can store wrong
  rows.** This one should copy the users without an order, but it copies every user:

  ```sql
  WITH v AS (SELECT user_id FROM orders)
  INSERT INTO inactive (id)
  SELECT u.id FROM users u LEFT JOIN v ON v.user_id = u.id
  WHERE v.user_id IS NULL
  ```

  An `UPDATE` that chooses its rows this way changes too few. Until the fix, write the query
  in `FROM`, on the left side of the `JOIN`. Instead of a `LEFT JOIN`, use a `RIGHT JOIN`:

  ```sql
  INSERT INTO inactive (id)
  SELECT u.id FROM (SELECT user_id FROM orders) v RIGHT JOIN users u ON v.user_id = u.id
  WHERE v.user_id IS NULL
  ```

  Name the columns in the outer `SELECT` instead of using `*`. If the query only picks
  columns, you can also join the table itself (`LEFT JOIN orders v ON ...`), or use
  `WHERE id NOT IN (SELECT user_id FROM orders)`.
- **`SUM` of an expression in a `JOIN`, and `AVG`, can lose digits of integers above
  9,007,199,254,740,992** (measured in v1.62.23, not fixed in v1.62.24). With a
  `BIGINT` column, `SUM(a.big + b.n)` in a `JOIN` and `AVG(big)` on one table can be
  wrong in the last digits, without an error. `SUM(big)` was right to the last digit in
  our tests, also in a `JOIN`. So write `SUM(a.big), SUM(b.n)` and add the two sums in
  your program.
- **A window function in `ORDER BY` is ignored, so a `DELETE` with `LIMIT` in its
  subquery can remove the wrong rows** (measured in v1.62.23, not fixed in v1.62.24 for
  `SELECT` and `DELETE`). There is no error. **Later versions refuse it.** This
  statement should delete the row with the highest `score`, but it deletes the row that
  is stored first:

  ```sql
  DELETE FROM runs WHERE id IN (
    SELECT id FROM runs ORDER BY ROW_NUMBER() OVER (ORDER BY score DESC) LIMIT 1)
  ```

  We saw it with `ROW_NUMBER()`, `RANK()` and `SUM(...) OVER`, also inside an
  expression and in a `JOIN`. When a column is enough, sort by it:
  `ORDER BY score DESC` is right. Otherwise, give the window function a name in a
  subquery and sort by that name. This is right in both versions:

  ```sql
  DELETE FROM runs WHERE id IN (
    SELECT id FROM (
      SELECT id, ROW_NUMBER() OVER (ORDER BY score DESC) AS r FROM runs) q
    ORDER BY r LIMIT 1)
  ```
- **A name from the select list is ignored inside an expression in `ORDER BY`**
  (measured in v1.62.23, not fixed in v1.62.24), without an error. With
  `SELECT id, score - 50 AS diff FROM runs ORDER BY ABS(diff) LIMIT 1`, you get the
  row that is stored first, not the one closest to 50. In a subquery, a `DELETE` then
  removes the wrong row. **From v1.62.24, an `UPDATE` changes the wrong row too;** up to
  v1.62.23, it changed none. Write the expression again, `ORDER BY ABS(score - 50)`, or
  use the name in an outer `SELECT`:
  `SELECT id FROM (SELECT id, score - 50 AS diff FROM runs) q ORDER BY ABS(diff) LIMIT 1`.
  The name alone, `ORDER BY diff`, is right. **Later versions refuse such an expression**
  when the table can't have a column of that name. In a collection that accepts any
  field, such as documents, it is still ignored.
- **`EXISTS` in the `ORDER BY` of a subquery is ignored** (measured in v1.62.23, not
  fixed in v1.62.24), without an error. With `LIMIT`, a `DELETE` can then remove the
  wrong row. Later versions refuse it.
  Sort by a column or a value instead.
- **A window function in a `SELECT` with a `JOIN` returns `NULL` in every row**
  (measured in v1.62.23, not fixed in v1.62.24). There is no error, and
  `INSERT ... SELECT` stores the `NULL` values. We saw it with `ROW_NUMBER()`,
  `RANK()` and `SUM(...) OVER`. Until the fix, run the window function in a subquery,
  as the first table of the `JOIN`:

  ```sql
  SELECT q.id, q.r, d.name
  FROM (SELECT id, dept, ROW_NUMBER() OVER (ORDER BY id) AS r FROM emp) q
  JOIN dep d ON d.id = q.dept
  ```

  The function then counts the rows of `emp` before the `JOIN`. If the `JOIN` leaves
  rows out or repeats them, the numbers have gaps or repeat too.
- **`EXISTS` and `NOT EXISTS` don't work in a nested `SELECT`.** Up to v1.62.23 (measured
  in v1.62.6 to v1.62.23), they find no rows in `FROM (SELECT ... WHERE EXISTS (...))`, in
  a `WITH` query and in a view that is used in a `JOIN`, without an error. In
  `IN (SELECT ... WHERE EXISTS (...))` the statement fails or finds no rows, so a
  `DELETE` can remove too few, and in the `NOT IN` of a `JOIN` it can remove every row:
  see the entry about `NOT IN` and `EXISTS` above. **From v1.62.24, all of these are an
  error.** In the `WHERE` of the outer `SELECT`, `EXISTS` works. In the nested `SELECT`,
  use `IN` or `NOT IN`: `WHERE id IN (SELECT user_id FROM orders)`.
- **In a subquery on documents, write the table name in front of each column**, such as
  `docs.name` (measured in v1.62.23). A name without a table is read from the
  documents, even when only the outer table has that column. The subquery then finds
  nothing, without an error.
- **A repeated statement can use the wrong values** (at least v1.60.0 to v1.62.23).
  The first run is right. A later run with the same text, or with other values,
  can read, change or delete the wrong rows, and there is no error. Another
  user's identical statement counts as the first run too. Known cases:
  - `IN (SELECT ...)` and `NOT IN (SELECT ...)`, also in `UPDATE` and `DELETE`;
  - `IS NULL` and `IS NOT NULL` after an expression, such as
    `LOWER(name) IS NULL` or `(n = 10) IS NOT NULL`;
  - `DISTINCT ON` with a value in its expression;
  - a `JOIN` with values in both `WHERE` and `HAVING`;
  - `NOT IN (1, NULL)` after the same statement ran without `NULL`;
  - a value in the select list together with `FROM (SELECT ... WHERE ...)`;
  - `MATCH ... WHERE a.name STARTS WITH`, `ENDS WITH` or `CONTAINS`.

  HTTP, RedWire, gRPC, MCP and simple queries on the PostgreSQL port are
  affected. Until the fix, end these statements with a comment, such as
  `DELETE FROM sessions WHERE user_id IN (SELECT ...) -- job`. A statement with
  such a comment always uses its own values.
- **A `SELECT` over a view can ignore the rest of the statement** (measured in v1.62.6
  and v1.62.23, not fixed in v1.62.24). `SELECT COUNT(*) FROM v`, `GROUP BY`,
  `ORDER BY`, `DISTINCT` and a shorter column list can return the rows of the view
  instead, without an error. `INSERT ... SELECT` then stores these rows. Until the
  fix, run the statement on the tables instead of the view. For `ORDER BY`,
  `DISTINCT` and a shorter column list, you can also put the view in a subquery:
  `SELECT id, age FROM (SELECT * FROM v) q ORDER BY age DESC`. With `COUNT(*)`, `SUM`
  and `GROUP BY`, that form gives an error. On a materialized view, each of these
  `SELECT` statements was right in our test, but its rows are as old as the last
  refresh.
- **A `JOIN` with a view that uses `GROUP BY` can show the same group several times**
  (measured in v1.62.23, not fixed in v1.62.24). There is no error. The same happens
  with a `WITH` query that uses `GROUP BY`. The view on its own gives the right rows,
  so run it separately and combine the rows in your program.
- **A filter on a view can be ignored** (measured in v1.62.6 to v1.62.23). A query
  on a view can return rows that its `WHERE` should leave out, without an error:
  always when the value is a parameter (`SELECT * FROM v WHERE z = $1`), and when
  the statement runs again with another value. **An application that separates
  tenants with such a filter shows the rows of other tenants.** The filter inside
  the view, row policies, `TENANT BY`, masks and permissions still apply, so row
  policies and `TENANT BY` on the table protect tenants. Until the fix, query the
  table instead, or put the view in a subquery:
  `SELECT * FROM (SELECT * FROM v) q WHERE z = $1`. Without parameters, a comment
  at the end of the statement also works.
- **Up to v1.62.23, `LIMIT` can return too few rows, or none.** There is no error,
  and it only happens without `ORDER BY`. There are two cases:
  - After a `DELETE`, the deleted rows can still count towards the `LIMIT`
    (v1.61.0 to v1.62.23). `SELECT id FROM jobs WHERE n >= 0 LIMIT 10` with a
    `BTREE` or `UNIQUE` index on `n` can then return nothing, although rows are
    left. It doesn't happen every time.
  - At least two conditions use an index and there is one more condition
    (measured in v1.51.1 to v1.62.23):
    `SELECT id FROM t WHERE a > 1 AND b < 2990 AND c = 3 LIMIT 10` with an index
    on `a` and one on `b`. With a two-column index made by
    `CREATE INDEX CONCURRENTLY`, one more condition is enough, and a `SELECT`,
    `UPDATE` or `DELETE` can stop after 200,000 rows.

  Until you upgrade, add `ORDER BY`, such as `ORDER BY id LIMIT 10`, and use
  `CREATE INDEX` without `CONCURRENTLY` for two or more columns.
- **The server can stop while several connections read at the same time**
  (v1.62.21 to v1.62.23). It ends with `query buffer released once` in the log.
  The cause is a wrong check in the memory accounting, not a memory error. It
  depends on timing. With six connections that read without a pause, it happened
  after about five minutes; under a lighter load it can take much longer. No known
  setting avoids it. Until the fix, let a service manager start the server again,
  such as systemd with `Restart=always`, or a container restart policy.
- **A misspelled column name can match every row** (measured in v1.49.1 to
  v1.62.23). There is no error. When the column is `status`,
  **`DELETE FROM orders WHERE stauts NOT IN ('open', 'paid')` deletes every row.**
  A column that doesn't exist counts as `NULL`, and these conditions are then true
  for all rows, in `SELECT`, `UPDATE` and `DELETE`:
  - `stauts NOT IN (...)`, `stauts NOT LIKE ...` and `stauts IS NULL`;
  - `NOT (stauts = ...)`, and `NOT` with `>`, `IN` or `BETWEEN`;
  - the same conditions after `AND`, such as `id > 0 AND stauts NOT IN (...)`.

  It also happens inside a subquery. This statement deletes every user (measured in
  v1.62.23), because the subquery finds nothing:

  ```sql
  DELETE FROM users WHERE NOT (id IN (SELECT user_id FROM orders WHERE stauts = 'open'));
  ```

  `stauts = ...` and `stauts <> ...` match no row. `SELECT id, stauts` shows `NULL`
  without an error, so a column that is `NULL` in every row can be a wrong name.
  Until the fix, check the names in a `DELETE` or `UPDATE` against the table.
- **Some comparisons give an error instead of an answer** (measured in v1.62.23).
  The message contains `not defined for` or `implicit cast`. Nothing is changed.

  | Condition | Columns with the error | Write this instead |
  |---|---|---|
  | `EXISTS (SELECT 1 FROM o WHERE o.c = t.c)`, also `NOT EXISTS` | `DATE`, `TIME`, `DECIMAL`, `MONEY`, `ENUM`, `EMAIL` | `CAST(o.c AS TEXT) = CAST(t.c AS TEXT)` |
  | `MERGE INTO t USING o ON t.c = o.c` | the same | the same `CAST` on both sides |
  | `CASE WHEN c < '2025-06-02' THEN ...` | `DATE`, `TIME` | `CASE WHEN CAST(c AS TEXT) < '2025-06-02' THEN ...` |
  | `CASE WHEN c < '2025-06-02' THEN ...` | `TIMESTAMPTZ` | `CASE WHEN c < CAST('2025-06-02T00:00:00Z' AS TIMESTAMPTZ) THEN ...` |
  | `CASE WHEN c < 10 THEN ...` | `DECIMAL` | `CASE WHEN CAST(c AS FLOAT) < 10 THEN ...` |

  Use these forms only when both columns have the same type.
- **A comparison with `NULL` can match every row** (measured in v1.62.23). In
  standard SQL, `n <> NULL` matches no row. In RedDB it matches every row that has
  a value in `n`, so **`DELETE FROM t WHERE n <> $1` deletes all of them when `$1`
  is `NULL`.** The same happens with `NOT (n = $1)` and `NOT (n > $1)`, and in
  `SELECT`, `UPDATE` and `ON CONFLICT DO UPDATE`. `NOT (n IN (10, $1))` matches
  every row except those with 10. `n NOT IN (10, NULL)` matches no row, as it
  should. `UPDATE ... FROM`, `DELETE ... USING` and `MERGE` follow standard SQL.
  Up to v1.62.23, check that a value isn't `NULL` before you use it with `<>` or
  `NOT` in a `DELETE` or `UPDATE`. Later versions return an error for such a write
  and change nothing. `SELECT` has not changed.
- **`n = NULL` matches the rows whose own value is `NULL`**, as `n IS NULL` does
  (measured in v1.62.23). In standard SQL it matches no row. So
  `DELETE FROM t WHERE n = $1` deletes the rows without an `n` when `$1` is
  `NULL`. Use `n IS NULL` when you want those rows.
  A list does the same: `n IN (10, NULL)` matches the rows with 10 and the rows
  without an `n`. Up to v1.62.23, some statements miss the rows without an `n`,
  for example with a `BTREE` or `UNIQUE` index on `n`, or with a negative number
  in the list. In later versions,
  **`DELETE FROM t WHERE n IN (10, NULL)` always deletes them too.** Leave `NULL`
  out of the list, and check each parameter before a `DELETE` or an `UPDATE`.
- **`SELECT *` can leave out a column that only some rows have** (measured in v1.52.0
  and v1.62.23, not fixed in v1.62.24). There is no error. RedDB takes the list of columns from a few rows of
  the answer. If none of them has a value for a column, the whole answer leaves it out.
  This happens with documents that have different fields, and with tables after
  `ADD COLUMN`, because older rows have no value there. Name the columns instead:
  `SELECT id, phone FROM users`. For documents, the complete document is still in the
  `body` field of the answer. Up to v1.62.23, restart the server first after
  `ADD COLUMN`, because of the problem near the top of this list.
- **`<>` and `NOT` also match rows whose own value is `NULL`** (measured in
  v1.62.23). `tag <> 'a'`, `NOT (tag = 'a')`, `tag NOT IN ('a')` and
  `tag NOT LIKE 'a%'` include the rows without a `tag`. Standard SQL leaves them
  out. To leave them out, add `AND tag IS NOT NULL`. A row policy follows the same
  rule, so [add the condition there too](../security/rls.md#hide-some-values).
  With `NOT enabled` and `NOT ILIKE`, up to v1.62.23 a `SELECT` leaves these rows
  out, but a `DELETE` or an `UPDATE` changes them. Later versions leave them out in
  all three.
- **Don't name a column `c` plus a number, such as `c0` or `c1`** (up to
  v1.62.23). A statement can read another column instead: `c1` means the second
  value of the row, whatever that column is called. After
  `CREATE TABLE t (mark TEXT, other TEXT, c1 TEXT)`,
  **`DELETE FROM t WHERE c1 = 'x'` deletes the rows whose `other` is `'x'`.**
  `UPDATE` misses rows that match, and in a graph or a document collection
  `UPDATE ... WHERE c1 IS NULL` changes every row. `SELECT ... WHERE`,
  `COUNT(*)`, `MAX` and `GROUP BY` are wrong in the same way. There is no error.
  If you already have such a column, write `COALESCE(c1, '') = 'x'` in the
  condition, and `COALESCE(c1, '') = ''` instead of `c1 IS NULL`.
- **After `ALTER TABLE ... RENAME COLUMN`, the existing rows show `NULL` under the
  new name** (measured in v1.62.23). The values are not lost: the rows keep them
  under the old name, also after an `UPDATE`, a restart or `red compact`. To
  rename a column, use the steps in
  [Rename a column safely](../migrations/cookbook.md#rename-a-column-safely)
  instead. If you already renamed `a` to `b`, copy the values:
  `UPDATE t SET b = a WHERE b IS NULL AND a IS NOT NULL`. This also fills rows
  whose `b` was set to `NULL` after the rename.
- **`ALTER TABLE ... DROP COLUMN` does not remove the values** (measured in
  v1.62.23). The existing rows keep them, and everyone who may read the table can
  still see them with `SELECT *` or by the old name. `VACUUM`, `VACUUM FULL`, a
  restart and `red compact` don't change that. A new column with the same name
  shows the old values again.

  To hide the values from queries, empty the column too. This also works if you dropped it
  long ago:

  ```sql
  UPDATE users SET phone = NULL;
  ALTER TABLE users DROP COLUMN phone;
  ```

  After the `UPDATE`, queries no longer show the values. **Old values can stay in the
  database file, also after `red compact`, and we have no tested way to remove them
  from it yet.** Treat the data folder as still containing them. Two other places also
  keep them:
  - **Backups** from before. Delete those yourself.
  - **A table with `VERSIONED = true`.** `AS OF` still shows the old values, and
    they stay in the file, also after `VACUUM FULL` and `red compact`. To hide them
    from `AS OF`, run `ALTER TABLE users SET VERSIONED = false` before the steps above.
    `AS OF` then gives an error for this table. **This doesn't delete the history: if
    you turn `VERSIONED` on again, `AS OF` can show the old values again** (measured in
    v1.62.23, not fixed in v1.62.24). We have no tested way to delete them.
- The SQL planner does not yet support arbitrary subqueries (`SELECT ... FROM (SELECT ...) AS alias` works; correlated subqueries in `WHERE` are partial).
- Natural language queries are best-effort and may misinterpret complex intent.
- Graph analytics compute over the full graph unless a projection is specified.
- Remote backends add significant latency.
- When several clients insert or update the same document at once with
  `INSERT INTO c DOCUMENT ... ON CONFLICT`, some statements fail with
  `serialization conflict` and change nothing. Run a failed statement again.
  With 8 clients writing to one key, about 28% of the statements failed this way.
- **Trees stop working after a restart** (not new: measured in v1.62.23 and v1.62.24; a fix
  is planned). With the default or the `embedded` storage preset, the tree calls of a graph
  (`TREE VALIDATE`, inserting, moving or deleting tree nodes) fail after the server was
  restarted. The message says that the root node is missing. No nodes or edges are lost, and
  normal reads of the graph return them. The `serverless` preset isn't affected.

  **After each start, change every node and every edge of the graph once, before you use the
  tree:**

  ```sql
  UPDATE forest NODES SET touched = 1;
  UPDATE forest EDGES SET touched = 1;
  ```

  Replace `forest` with the name of your graph. `touched` is a new property; any name that
  you don't use is fine. Run both statements without a `WHERE`. Then check the result with
  `TREE VALIDATE forest.org`, where `org` is the name of your tree. The property stays in
  every node and edge. Setting it again after the next start changes nothing else.

  **Don't run `DROP TREE` after a restart before you have run the two `UPDATE` statements.**
  It reports success, but leaves the nodes in the graph.
- **Tree commands get slower when the graph has more nodes** (measured in v1.62.24). All nodes
  of the graph count, not only those of the tree. With 2,000 other nodes in the graph, inserting
  a node took 12 ms, moving 11 ms, deleting 11 ms and `TREE VALIDATE` 2 ms. With 20,000 other
  nodes it was 39, 32, 30 and 12 ms. Keep a tree in a graph of its own if the other graph is large.
- **Up to v1.62.23, a condition on a column that was added to a graph can read it
  as `NULL`.** After `ALTER TABLE g ADD COLUMN town TEXT`, `WHERE town = 'Rio'`
  finds nothing in `SELECT`, `UPDATE` and `DELETE`.
  **`UPDATE g NODES SET ... WHERE town IS NULL` and `WHERE NOT (town = 'Rio')`
  change every node,** and `UPDATE g EDGES` every edge. There is no error. It
  happens at once with the first added column, and with all added columns after
  a restart. `MATCH` and `COUNT(*)` are right, so use one of them to see what a
  write should change. Later versions read the column correctly. Until you
  upgrade, write `COALESCE(town, '') = 'Rio'`, and `COALESCE(town, '') = ''`
  instead of `town IS NULL`.
- A unique index on a graph does not reject a second node with the same value.
  `INSERT INTO g NODE ... ON CONFLICT` adds another node instead of using the
  existing one.
- **Online backups with `RED_BACKEND=fs` or `nfs` can be in the wrong folder** (not new:
  measured in v1.62.23 and v1.62.24; a fix is planned). With an absolute path, such as
  `RED_FS_PATH=/mnt/backups/reddb`, only a copy of the newest backup arrives there. All
  snapshots go to the folder where the server was started, followed by that path. They can
  then be on the same disk as the database, and be lost together with it. The server still
  answers `"uploaded": true`. Look for the `.snapshot` files in
  `/mnt/backups/reddb/clusters/dev/snapshots`. If they aren't there, copy them from the start
  folder to a safe place and set `REDDB_LOCAL_BACKEND_ROOT=/`. Windows paths with a drive
  letter aren't affected. See
  [Check where your online backups are](../operations/backup.md#check-where-your-online-backups-are).
- **With `RED_LEASE_REQUIRED=true`, a restart after a crash can drop the newest rows** (not
  new: measured in v1.62.23 and v1.62.24, with a folder as the store). The server can load
  the older copy from the remote store over newer rows on its own disk. There is no error.
  A normal stop is safe: it updates the copy first.

  **After a crash, copy the data folder before you start the server again.** The newer rows
  are in that copy. To read them, start a server on it without `RED_LEASE_REQUIRED`.

  **This also happens with `RED_SERVERLESS_WAL_ARCHIVE=true`.** The server then starts with a
  copy that can be a few seconds older, and the newest confirmed rows may be missing. In our
  tests with a vault, the data folder still had them after the restart. If you have already
  restarted, stop the server, copy the data folder, and start a server without
  `RED_LEASE_REQUIRED` on the copy to read them.

  **After another server has taken over, don't start the old server on its old data folder.**
  Changes that it hadn't published can overwrite rows that the new server has already
  confirmed. Keep the old folder as a backup and start the old server with an empty one.
- **You have no regular backups if you relied on `RED_BACKUP_INTERVAL_SECS`** (not new:
  measured in v1.62.23 and v1.62.24). This variable has no effect, although several of our
  examples used it. Check the date of your newest `.snapshot` file. Where an online backup
  works, [turn on regular backups with two settings](../operations/backup.md#make-online-backups-regularly).
  Everywhere else, copy the stopped server regularly. The server never removes old online
  backups, and each one is a full copy, so delete old ones yourself before they fill the disk.
- Use a [stopped copy of the whole data folder](../operations/backup.md) as your
  backup, never only the `.rdb` file: such a copy can open without an error and
  have fewer rows. Online backup works only for a single file without a vault,
  and restores only to the moment of a backup. Official builds have no S3.
- **A prepared statement stops working after a change of definitions** (measured in v1.62.23
  and v1.62.24; a fix is planned). Over the PostgreSQL port and RedWire, a statement that was
  prepared before a `CREATE TABLE`, `DROP TABLE` or a similar change fails with
  `prepared_needs_replan`, also if the change was in a different table. Running it again
  doesn't help: prepare it again, or reconnect. Connection pools that keep prepared
  statements may have to reconnect too.
- **`SET TENANT` does not last over a network connection** (measured in
  v1.62.23). Over HTTP, RedWire and the PostgreSQL port the server answers with
  success, but the next statement has no tenant: it finds no rows, and an
  `INSERT` without the tenant column fails. No rows of another tenant are shown.
  Log in as a [user of the tenant](../security/multi-tenancy.md#users-of-a-tenant),
  or, on a server without login, write `WITHIN TENANT 'acme'` in front of each
  statement.
- **A `GRANT` does not allow a `JOIN`** (measured in v1.62.23). A user who may read
  every table still gets `403` for a `SELECT` with a `JOIN`, or from a view that
  contains one. [Attach a policy](../security/permissions.md#allow-a-join) that
  allows `select` on `database:*`. It opens no table.
- A row policy written for one kind of data, such as `ON DOCUMENTS OF c` or
  `ON NODES OF g`, also blocks rows that it allows. `UPDATE` and `DELETE` change
  nothing, and `SELECT` on a graph or a time series returns nothing. There is no
  error. Write `ON c` instead, which covers every kind of data in the collection.
- **Vectors and time series with a tenant row policy refuse a user's own rows**
  (measured in v1.62.23). With a policy such as
  `USING (metadata.tenant = CURRENT_TENANT())` on vectors, or `tags.tenant` on a
  time series, every `INSERT` by a user of the tenant fails with
  `denied by row-level security`. A separate `FOR INSERT` policy with the same
  condition doesn't help. **Don't use `FOR INSERT USING (true)` to get around it:**
  it checks no tenant, so a user can also write rows for another tenant.

  On vectors, `SELECT * FROM c` with such a policy also returns no rows, without an
  error. `VECTOR SEARCH` returns the rows that the policy allows.
- **A `LEFT`, `RIGHT` or `FULL JOIN` can leave out rows when a table has a row
  policy** (measured in v1.62.23). The rows without a match are missing, and there
  is no error. The same happens when only one of the tables is a `TENANT BY` table.
  Two `TENANT BY` tables with the same tenant column gave the right rows in our
  test. No hidden row is shown. To get the missing rows, run a second statement:

  ```sql
  SELECT o.id FROM orders o
  WHERE o.customer_id NOT IN (SELECT id FROM customers WHERE id IS NOT NULL)
  ```

  We didn't test this statement with orders whose `customer_id` is empty.
- **In a sharded cluster, a server that missed a `CREATE TABLE` accepts rows without the
  table's rules** (not new: measured in v1.62.23 and v1.62.24; a fix is planned). When the
  first row reaches that server, it makes the table by itself, without rules such as
  `DEFAULT` and `UNIQUE`. The rows that this server owns then lack their default values, and
  it accepts duplicates. There is no error. A queue that the server missed isn't found on it.

  This happens in three cases:

  1. A server is down during the `CREATE`, even if the `CREATE` answers ok.
  2. A server comes back with an empty disk.
  3. The `CREATE` is refused with
     `collection placement not committed by supervisor quorum`.

  **Create tables and queues while all servers of the cluster are up.** If it's too late for
  that:

  - **A server was down:** when it's back, and before anyone writes a row to the table, connect
    to that server and run `CREATE TABLE IF NOT EXISTS` with the same definition. We tested
    this with tables, not with queues.
  - **The `CREATE` was refused:** on the server that refused it, run `DROP TABLE` or
    `DROP QUEUE`, then the `CREATE` again. If `DROP` says `not found`, the `CREATE` is enough.
    `DROP` also deletes the rows that were already written to the table.
  - **A server came back with an empty disk:** we have no tested way to repair this.

  **Once the table has rows, `CREATE TABLE IF NOT EXISTS` answers ok but repairs nothing.**
  Missing default values and duplicates stay, and new rows can still break the rules.
- **In a cluster, some writes can be lost, although the server answers with success** (not new;
  a fix is planned). Create the table first with `CREATE TABLE`. Then write only with SQL over
  `POST /query`, or with `query()` of our clients. Other writes can be lost or change only a
  part of the rows:
  - `psql` and other PostgreSQL tools, and `COPY`;
  - `insert`, `bulkInsert` and `inputStream` of the clients;
  - the `/collections/…` addresses;
  - the first `INSERT` into a table that was not created before.

  If this happened to you, stop writing to that table and copy the data folders of all servers.

  **`SELECT` through the PostgreSQL port can also return only a part of the rows,** without an
  error, when the cluster has more servers than copies of each row
  ([`replication_factor`](https://docs.reddb.io/guide/cluster/#collection-replication)).
  Backups made with `pg_dump` can be incomplete for the same reason. Read with SQL over
  `POST /query`, and don't use `pg_dump` there.

  Single servers, and a primary with replicas, are not affected.
- **In a cluster, some statements read only a part of the rows** (not new; a fix is planned).
  This happens when a table has fewer copies than the cluster has servers, for example two
  copies on three servers. A `SELECT` on one table over `POST /query` is complete. These
  statements read only the rows that the asked server has, and give no error:
  - `JOIN`, `UNION`, `WITH`, a subquery in `FROM`, and views;
  - a subquery that computes a value, such as `(SELECT COUNT(*) FROM orders)`;
  - `VECTOR SEARCH` and `SEARCH SIMILAR`.

  In our test with 30 stored rows, a `JOIN` returned 20.

  **A `DELETE` whose condition contains such a subquery can delete a wrong row.** Don't use
  subqueries in `DELETE`. Read each table with its own `SELECT`, and combine the rows in your
  application. A table that has a copy on every server isn't affected. The number of copies
  ([`replication_factor`](https://docs.reddb.io/guide/cluster/#collection-replication)) is set
  before a table is created and can't be changed later.

  **Window functions are wrong in every cluster,** whatever the number of copies:
  `ROW_NUMBER() OVER (...)` counts the rows of each server on its own. Number the rows in your
  application. `SELECT DISTINCT` works only if the selected columns include the key column.
- **In a cluster, `ON DELETE CASCADE` can refuse a `DELETE` or leave child rows behind** (not
  new: measured in v1.62.23 and v1.62.24; a fix is planned). In our test with three servers and
  ten parents, seven `DELETE`s were refused with `foreign key violation`. Three deleted the
  parent, and one of those left its child row. **Delete the child rows first, then the parent.**
  Foreign keys without `CASCADE` work as described. A single server isn't affected.
- **`red delete` deletes nothing, although it reports `ok`** (measured in v1.62.23 and
  v1.62.24; a fix is planned). It answers `delete ok (0 rows affected)`. `DELETE` and `UPDATE`
  with `WHERE _entity_id = ...` also change nothing, although `SELECT` finds the row with that
  condition. **If you deleted data with `red delete`, check whether it is still there.** Use SQL
  with `rid`:

  ```sh
  red query 'DELETE FROM users WHERE rid = 1029' --path ./data.rdb
  ```

- **Over gRPC, a document that you read by its `rid` can arrive as invalid JSON** (measured in
  v1.62.23 and v1.62.24; a fix is planned). It happens with `SELECT * FROM events WHERE rid = 1029`
  on documents: the text in `result_json` contains the document in a binary form. The stored
  document is right. Use `WHERE rid IN (1029)`, or HTTP. Tables are not affected.
- **Don't name a table or collection `any`, `_any`, `entity`, `universal` or `mixed`**
  (measured in v1.62.24; a fix is planned). `SELECT ... FROM mixed` then also returns rows of
  other tables, while `COUNT(*)` is right. **Statements that read from it can delete all rows of
  another table:** in our test,
  `DELETE FROM keep WHERE id IN (SELECT id FROM entity)` removed every row of `keep`.

  If you have such a table, copy its rows to a table with another name:

  ```sql
  CREATE TABLE entity_new (id INTEGER, n TEXT);
  INSERT INTO entity_new (id, n)
  SELECT id, n FROM entity WHERE rcollection = 'entity' AND id IS NOT NULL;
  ```

  Keep both conditions: the first one leaves out the rows of other tables. For the second one,
  use a column that has a value in every row. Then compare `SELECT COUNT(*)` of both tables, and
  change every statement that reads from the old table. Start with `DELETE`, `UPDATE` and
  `INSERT ... SELECT`. Then remove the old table with `DROP TABLE entity`, not with `DELETE`.
- **A key/value collection can store a key twice, and a deleted key can come back** (not new:
  measured in v1.62.23 and v1.62.24; a fix is planned). There is no error. It happens when:
  - one `INSERT INTO c KV (key, value)` with a single row names a key that already exists;
  - two clients insert the same new key at the same moment with `INSERT ... KV`;
  - two open transactions write the same new key, also with `KV PUT`.

  `KV GET` then returns one of the two values. After `KV PUT` or `KV DELETE`, the other row is
  still there with its own value.

  **Write with `KV PUT`, outside a transaction.** If you need to insert many keys at once, let
  only one client do it, inside `BEGIN` and `COMMIT` on one connection. Without a transaction,
  an `INSERT` of many keys isn't stored as a whole if one of them already exists: after a crash,
  a part can be missing. It was also about 20 times slower in our test.

  To find such keys, and to repair one:

  ```sql
  SELECT key, COUNT(*) AS n FROM c GROUP BY key HAVING COUNT(*) > 1;
  DELETE FROM c WHERE key = 'theme';
  KV PUT c.theme = 'dark';
  ```

  The `DELETE` removes both rows, so note the value that you want to keep first.
- **`KV INCR` and `KV DECR` can lose counts while a transaction is open** (not new: measured in
  v1.62.23 and v1.62.24; a fix is planned). It happens when several connections change the same
  key at the same moment and any other connection has an open transaction, even an idle one that
  only reads. There is no error, and the key can be stored twice. `KV PUT` with `EXPIRE` or
  `TAGS` can also store a key twice then. Without an open transaction, all of these are right,
  and so is a plain `KV PUT c.k = 'text'`.

  Until then, count in a table. Every count was right in our tests:

  ```sql
  UPDATE counters SET n = n + 1 WHERE id = 7;
  ```

  [Keep transactions short](../query/make-queries-fast.md#keep-transactions-short): while one is
  open, these updates are much slower.
- **A query can miss a key while another connection overwrites it** (not new: measured in
  v1.62.23 and v1.62.24; a fix is planned). `SELECT ... FROM` a key/value collection missed such
  a key in about 1 of 200 reads. While a transaction is open, it can miss it every time.
  `KV GET` can also say that there is no value, but rarely. Nothing is lost: the next read after
  the write finds the key. Read keys that change often with `KV GET`, and read again if one seems
  to be missing. Or keep such values in a table and change them with `UPDATE`.
- **On a replica, approximate vector search can miss new vectors** (measured in v1.62.24; a fix
  is planned). `VECTOR SEARCH ... MODE APPROXIMATE` doesn't find vectors that arrive after the
  first approximate search on that replica. The vectors are stored. Use the default search,
  `MODE EXACT`: it found every vector in our tests. A restart only helps for the vectors that
  the replica has at that moment.
- **After a hard stop, approximate vector search can miss new vectors** (measured in v1.62.23 and
  v1.62.24; a fix is planned). If the server is killed while a transaction with inserted vectors
  is open, `VECTOR SEARCH ... MODE APPROXIMATE` can miss vectors that you insert after the
  restart. A normal restart doesn't help. The vectors are stored, and the default search and
  `MODE EXACT` find them. **Call `POST /checkpoint` once, while no updates are running:**
  after that, the search found all vectors in our tests.
- **Approximate vector search finds too little after deletes** (measured in v1.62.23 and v1.62.24;
  a fix is planned). After vectors were deleted, `VECTOR SEARCH ... MODE APPROXIMATE` can return
  fewer results than `LIMIT` asks for, or none, although matching vectors exist. A search with a
  `WHERE` is affected most, even with `LIMIT 1`. For collections where you delete vectors, use
  the default search, `MODE EXACT`. Its results are right.
- **`SEARCH CONTEXT ... DEPTH n` can leave out connected nodes of a graph** (measured in v1.62.23
  and v1.62.24; a fix is planned), without an error, after the first checkpoint or a restart.
  To read the neighbours of a node, use
  `GRAPH NEIGHBORHOOD 'alice' DEPTH 2 DIRECTION both`.
- **Binary answers over RedWire can contain `NULL` instead of a value** (measured in v1.62.23 and
  v1.62.24; a fix is planned). This affects columns of the types `BIGINT`, `DECIMAL`, `DATE`,
  `UUID`, `BLOB` and `EMAIL`, without an error. The stored data is right. Only programs that ask
  for binary answers are affected, such as those that call `query_binary_with` of the Rust
  client. The usual query calls of our clients don't. Use those.
- **Some driver calls are refused** (not new; a fix is planned). Over gRPC and HTTP, `insert`,
  bulk insert, `get` and `delete` by ID can return an error, depending on the driver. Nothing is
  stored in that case. Use `query()` with SQL, or RedWire. `get` over RedWire tells only whether
  the item exists. [See the table](../clients/drivers.md#which-calls-work).
- **The separate router doesn't work in a cluster that sets `REDDB_CLUSTER_VOTERS`**
  (measured in v1.62.22 and v1.62.23). It never becomes ready: `/health/ready`
  says `awaiting initial cluster topology`, and every query through it gets a
  `503`. Setting `REDDB_CLUSTER_VOTERS` on the router too doesn't help. The
  members themselves still work, so send requests directly to them. A member
  [forwards a request to the right member, or answers with a redirect](../architecture/cluster-sharding.md#routing).
  Clusters without `REDDB_CLUSTER_VOTERS` are not affected, and the Helm chart
  doesn't set it.
- **Priority queues ignore the priority.** Messages come in the order they arrived.
  For urgent messages, use [a second queue or `QUEUE LPUSH`](../data-models/queues.md#priority-queues).
- **`VOLATILE` fanout queues can skip messages, without an error** (measured in
  v1.62.23, not fixed in v1.62.24). When consumers and producers of a `FANOUT` queue with
  `LEASE_DURABILITY VOLATILE` start at the same time, for example after a restart, a group
  may never receive some of the messages pushed in that moment. The messages stay in the
  queue, but another restart doesn't deliver them. The same kind of queue can also deliver
  a message twice without a restart.

  With the default setting, `DURABLE`, we saw no loss in 30 restarts. Change
  such a queue to `DURABLE`:

  ```sql
  ALTER QUEUE events SET LEASE_DURABILITY DURABLE
  ```

  You can do this while the queue is in use. Messages that a consumer is working on at
  that moment are delivered again, and its `ACK` for them fails, so a message can be
  processed twice.

  The change doesn't bring back messages that were already skipped. To get those, run
  `QUEUE GROUP SEEK events billing TO EARLIEST`. That group then receives every message in
  the queue again.
- **Changing a `WORK` queue from `DURABLE` to `VOLATILE` can leave messages behind**
  (measured in v1.62.23, not fixed in v1.62.24). Messages that a worker has received but
  not acknowledged at the moment of the change are never delivered again, not even after a
  restart. They stay in the queue.

  Before the change, let the workers finish and acknowledge what they have. If it has
  already happened, change the queue to `DURABLE` again. The messages are delivered once
  their deadline has passed. See
  [Deliveries after a restart](../data-models/queues.md#deliveries-after-a-restart).
- **`ROLLBACK` doesn't undo every queue command. Messages can be lost** (not new: measured in
  v1.62.23 and v1.62.24; a fix is planned). With `COMMIT`, everything is right.

  **On a server that isn't a primary,** this affects messages that were stored before the last
  checkpoint or restart:

  | In a transaction, then `ROLLBACK` | What happens |
  |---|---|
  | `QUEUE POP`, `QUEUE ACK`, or a `QUEUE NACK` that uses up the last attempt | These messages are lost |
  | `QUEUE PURGE` | All messages of the queue are lost |
  | `QUEUE MOVE` | Refused with `message '…' is no longer available on queue '…'`. Nothing is lost |

  `QUEUE MOVE` is also refused for these messages outside a transaction.

  **After `QUEUE MOVE` and `ROLLBACK`, the messages can be in both queues** and are delivered
  twice. This happens with newer messages, and on a primary with all of them.

  **While a transaction with `QUEUE POP` is open, another consumer can get the same messages**
  with `QUEUE POP`, `QUEUE READ` or `QUEUE MOVE`. After the `COMMIT`, they were delivered
  twice. If both consumers use a transaction and both send `ROLLBACK`, the messages are lost.

  **Run queue commands outside a transaction.** Instead of `QUEUE MOVE`, read the messages,
  push them to the other queue, and then acknowledge them. If the work stops between the last
  two steps, a message can be in both queues.
- **`ROLLBACK` doesn't undo tree commands. Data can be lost** (not new: measured in v1.62.23 and
  v1.62.24; a fix is planned). After `TREE INSERT`, `TREE DELETE`, `TREE MOVE` or
  `TREE REBALANCE` and a `ROLLBACK`, the links between the existing nodes are gone.
  `TREE DELETE` also loses the node. After `DROP TREE`, the tree stays deleted. Run tree
  commands outside a transaction.
- **A crash can bring back queue messages that a transaction had already removed** (not new:
  measured in v1.62.23 and v1.62.24). `QUEUE ACK`, `QUEUE POP`, `QUEUE PURGE` and
  `QUEUE MOVE` inside `BEGIN … COMMIT` can be lost if the server is killed or loses power
  after the `COMMIT`. This also applies to a `QUEUE NACK` that uses up the last attempt. After
  the restart, the messages are delivered again. Other changes in the same transaction, such as
  an `INSERT`, are kept, so the same work can be done twice.

  On a single server, this happens when it stops right after the `COMMIT`. On a primary, it
  can still happen much later. A normal stop is safe.

  **Store the result first, then run `QUEUE ACK` outside a transaction.** If the server stops
  between the two steps, the message is delivered again. So save its ID with the result, and
  skip messages that you have already handled.
- **On a primary with replicas, a queue read can fail and still use up a delivery** (not
  new: measured in v1.62.23; a fix is planned). This happens when the primary can't write its
  replication log, for example because the disk is full. `QUEUE READ` then answers `404` with
  `queue '...' not found`, but the server has already counted the delivery. The message
  comes back when its lock ends, by default after 30 seconds, with one attempt used.
  After as many failed reads as the queue allows attempts, 3 by default, the message goes to
  the dead-letter queue. Without a dead-letter queue, it is removed, although no consumer has
  seen it. `QUEUE ACK` can give the same error although the message is acknowledged.

  Free disk space first, and give queues with important messages a dead-letter queue.

  A `WORK` queue created with `LEASE_DURABILITY VOLATILE` doesn't have this problem when it
  is read. But after a restart, every message that was received and not acknowledged is
  delivered again at once, and its attempts start again at 1. See
  [Deliveries after a restart](../data-models/queues.md#deliveries-after-a-restart). Don't
  change an existing queue to `VOLATILE` while workers still hold messages, see the entry
  above.
- **After a restart, some `red.*` views are empty or incomplete, although the data is
  complete** (not new: measured in v1.62.23 and v1.62.24; a fix is planned). This happens
  with the default and the `embedded` storage preset, not with `serverless`.

  **To look for stuck messages, use `QUEUE PENDING <queue> GROUP <group>`,** not
  `red.queue_pending`. After a restart, that view can be empty while messages are pending,
  and `red.queues` then shows `total_pending` 0.

  These also show wrong numbers after a restart:

  - `red.graphs`: 0 nodes and no labels
  - `red.documents`: 0 documents
  - `red.columns`: the fields of documents are missing
  - `red.timeseries`: `downsample_policies` is `NULL`
  - `red.stats` and `SHOW STATS`: rows are missing
  - `GET /catalog`: 0 entities

  After new writes, the numbers can look right again but count only what was added since the
  restart. To count rows, use `SELECT COUNT(*)` on the collection.
- **Some changes send no event to a subscribed queue** (measured in v1.62.23, not fixed
  in v1.62.24). The change is stored, and there is no error:
  - an inserted graph node;
  - `KV DELETE`.

  Later `UPDATE` and `DELETE` statements on graph nodes do send events. A
  second `KV PUT` on the same key sends an `insert` event, although the key already
  existed. Tables aren't affected.

  Until this is fixed, let the program that makes such a change also put a message in the
  queue with `QUEUE PUSH`.

  These are two separate statements. If the second one fails, the change is stored
  without a message. Your own message also has no `event_id`, so your reader can't use
  that field to detect a repeated message.
- `EVENTS BACKFILL` can miss rows after a restart or a checkpoint, without an
  error. [Compare the counts](../query/events.md).
- **Over RedWire, a `QueryBinary` request can miss rows on a server without a login**
  (measured in v1.52.0 and v1.62.23, not fixed in v1.62.24). It can happen to:
  - rows that you inserted one at a time with a column left out, after the next restart
  - rows that you inserted after `DROP COLUMN` and `ADD COLUMN`

  `SELECT ... WHERE id = 2` then finds nothing, although the row exists. After
  `DROP COLUMN` and `ADD COLUMN`, a query can also return the wrong rows if the table has
  an index on two columns and the query has a condition on a third column and sorts by it
  with `DESC`. We saw this on an in-memory server.

  The stored data is right. Use HTTP or `QueryWithParams` requests, as the current
  JavaScript client does. Rebuilding the index or restarting the server doesn't help.
- After RedDB has saved a node to disk (at a checkpoint or a restart), `INSERT INTO g EDGE`
  doesn't find it by its label (measured in v1.62.23 and v1.62.24; a fix is planned). Use the
  IDs of the nodes, [as in the quickstart](../getting-started/quickstart-graph.md#3-connect-them-with-weighted-edges).
- `ROLLBACK MIGRATION` is always refused. To undo a migration, write a new one
  that reverses the change. Up to v1.62.23, the command could also remove rows
  that others had written to versioned tables. If you used it, compare those
  tables with a backup. Don't revert the commit of a migration by hand: that
  removes the same rows.
- After `POST /indexes/rebuild`, `/health`, `/ready` and `/ready/query` can answer 503 until
  the next `POST /checkpoint`, also after a restart (measured in v1.62.23 and v1.62.24). One
  empty table is enough. Reads and writes still work, and `/health/ready` and `/health/live`
  still answer 200, but a load balancer may stop sending requests. Send `POST /checkpoint`
  after the rebuild, while no updates are running.
- After `POST /export`, `/health` and `/ready` answer 503 until the next
  `POST /checkpoint`, also after a restart (not new: measured in v1.62.23, not fixed in
  v1.62.24). Reads and writes still work, and `/health/ready` and `/health/live` still answer
  200. Send `POST /checkpoint` after every export, while no updates are running.
- `POST /indexes/{name}/warmup` always fails for a graph or vector index, and
  marks it as `failed` (measured in v1.62.23). Searches still work. The next
  write followed by a checkpoint clears the mark.
- **The SQL function `EMBED()` stores `NULL` without an error when it can't get an
  embedding** (measured in v1.62.23, not fixed in v1.62.24), for example when the provider
  refuses the request or can't be reached. It also doesn't use a key from the vault, only
  the environment variable, such as `REDDB_OPENAI_API_KEY`. `ASK` and `AUTO EMBED` do use
  the vault.

  Set the variable and restart the server. Then find the rows without an embedding and
  fill them in:

  ```sql
  SELECT id FROM kb WHERE embedding IS NULL;
  UPDATE kb SET embedding = EMBED(body) WHERE embedding IS NULL;
  ```

- **The `TTL` of a hypertable never deletes old rows** (not new: measured in v1.62.23, not
  fixed in v1.62.24). `TTL`, `HYPERTABLE_SET_TTL` and `HYPERTABLE_DROP_CHUNKS_BEFORE` leave
  all rows stored. `COUNT(*)` and `SUM` still include them, but a `SELECT` with a filter on
  the time column can leave them out. There is no error. The functions `drop_chunks` and
  `add_retention_policy`, which earlier versions of this documentation named, don't exist.

  **For a new hypertable, use `RETENTION` instead.** It deletes each row 90 days after its
  insertion, not by its time column (tested in v1.62.24):

  ```sql
  CREATE HYPERTABLE access_log TIME_COLUMN ts CHUNK_INTERVAL '1d' RETENTION 90 d;
  ```

  **In an existing hypertable, delete the rows yourself:**

  ```sql
  ALTER TABLE access_log SET APPEND_ONLY = false;
  DELETE FROM access_log WHERE ts < 1714000000000000000;
  ALTER TABLE access_log SET APPEND_ONLY = true;
  ```

  `CREATE TIMESERIES … RETENTION` also deletes rows, counted from their insertion.
  **Never use `RETENTION 0` or a negative value:** every new row disappears at once, without an
  error. To keep all rows, leave `RETENTION` out.
  `CREATE METRICS … RETENTION` deletes samples only when you call `POST /retention/apply`.
  `ALTER COLLECTION … SET RETENTION` on a time series and `POST /logs/{name}/retention`
  succeed without an error, but delete nothing.
  See [Expiry and Retention](../data-models/partition-ttl.md).
- **`SUM` over a time range of a hypertable can change from a whole number to a `FLOAT`**
  (in versions since v1.62.20; a fix is planned). The sum itself stays right. But once newer
  rows have started the next chunk and a checkpoint has run, a calculation with the sum can
  give another result: `270 / 4` is `67` before that and `67.5` after it. Dividing by `4.0`
  doesn't avoid this. Give the sum a fixed type in an outer query:

  ```sql
  SELECT CAST(s AS FLOAT) / 4 AS quarter
  FROM (SELECT SUM(value) AS s FROM cpu WHERE ts BETWEEN 2 AND 7) x;
  ```

  Use `CAST(s AS INTEGER)` if you want a whole number.
- **In a stream with a retention period, a row without `created_at` doesn't appear in
  `SELECT`** (not new: measured in v1.62.23, not fixed in v1.62.24). The row is stored, and
  `COUNT(*)` includes it. Always write `created_at` in the `INSERT`, with `NOW()`.
- **Aggregates from `CA_REGISTER` and models from `MODEL_REGISTER` are gone after a restart
  in versions up to v1.62.24.** `CA_QUERY` and `ML_CLASSIFY` then return `NULL` without an
  error. In those versions, register both again after every start. Later versions keep them,
  except on a read-only server or a replica. The results of an aggregate are not kept in any
  version, so run `CA_REFRESH` after a start.

Window functions, CTEs (including recursive), and basic aggregates
are **landed** — earlier revisions of this doc listed them as
pending. See
[`window.rs`](../../../crates/reddb-engine/src/query/executors/window.rs),
[`cte.rs`](../../../crates/reddb-server/src/storage/query/executors/cte.rs),
and
[`aggregation.rs`](../../../crates/reddb-engine/src/query/executors/aggregation.rs)
for the surface.

## Planned for Future Releases

- Full multi-model history-store MVCC rollout
- Distributed query execution + production automatic sharding runtime (see
  [distributed-roadmap.md](../architecture/distributed-roadmap.md))
- Multi-region active-active replication
- Persistent vector index formats (HNSW, IVF saved to disk)
- SQL DDL for hypertables, continuous aggregates, projections
  (engines shipped; parser wiring in the next sprint cycle)
- SIMD / parallel paths wired through the SQL planner (library
  shipped)
