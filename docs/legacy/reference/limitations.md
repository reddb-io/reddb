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
| Persistent binary index formats | In progress | Being hardened |
| Streaming query results | Not supported | Full result sets only |
| PG wire binary result format | Not supported | `Parse`/`Bind` extended query is supported; result rows are emitted in text format. |
| Subqueries in a `JOIN` | Limited | `FROM (SELECT ...) q JOIN users u ON ...` works. A subquery on the right side of the `JOIN`, and `EXISTS` in its `WHERE`, are syntax errors. Use a [view](../query/views.md) or a `WITH` name with a column list there, and `IN` instead of `EXISTS`. |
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

One SQL statement can have at most 1 MiB of text and 8,192 words, values and punctuation marks.
The rows of an `INSERT` and the values of an `IN` list have limits of their own: up to 65,536
values in all rows together, and about 16,000 values in all lists together. A longer
statement fails with `parser token limit exceeded` or `input exceeds maximum size`, and changes
nothing. You can split a long `IN` list into several statements.

**Don't split a `NOT IN` list into several `DELETE`s or `UPDATE`s.** Each one also changes
the rows that only the other lists name. `DELETE ... WHERE id NOT IN (1, 2)` followed by
`DELETE ... WHERE id NOT IN (3, 4)` deletes every row. Read the IDs first, choose the rows
to delete in your application, and use `IN` with those.

For more rows at once, use [bulk insert](../query/insert.md#bulk-insert). See also
[the limits of the parser](../security/parser-limits.md).

## Known Issues

**Before a `DELETE` or `UPDATE` with a condition from this list, choose the rows by
their ID.** A `SELECT` with the same condition isn't a safe test, because the
`DELETE` can remove rows that the `SELECT` doesn't show. So read the rows with their IDs,
check them, and then name these rows in the statement:

```sql
SELECT id, status FROM orders;
DELETE FROM orders WHERE id IN (2, 3);
```

- **Over HTTP, a write that takes longer than 30 seconds answers `503`, but it can still
  finish.** Don't repeat it before you have checked the rows.
  [What to do](../api/http.md#long-statements).
- **The configuration file sets the values of a new database only.** This is the file
  `/etc/reddb/config.json`, or the one in `REDDB_CONFIG_FILE`. A database that exists already
  keeps its stored values, and the log names the settings of the file that don't count. Change
  those with `SET CONFIG` or `PUT /config`. A block named `"red"` around the settings is
  ignored completely.

  Two settings never come from the file: set the durability mode with `REDDB_DURABILITY`, and
  the limit for slow queries with `RED_SLOW_QUERY_THRESHOLD_MS`. `SHOW CONFIG` shows the stored
  value, which the server doesn't use for these two.
- **On a server with policies, `/metrics`, `/admin/status` and `/admin/audit` answer `401` if
  `RED_ADMIN_TOKEN` is set,** even with the right token. A database that
  you created with `red bootstrap` already has a policy. In this state, policies can't be
  changed over HTTP either. Change them with SQL, or start the server without
  `RED_ADMIN_TOKEN`.

  If your server requires a login and uses policies, leave `RED_ADMIN_TOKEN` unset. Read these
  addresses with the login or an API key of an administrator without a tenant.
  [Example for Prometheus](../operations/monitoring.md#prometheus-with-a-login).
- **`AS OF` is ignored inside a subquery or a `WITH` query, so a `DELETE` can remove
  rows that it should keep.** The inner
  query reads the current rows, and there is no error. This statement should delete only
  rows that existed at the tag `v1`, but it also deletes rows that were added later:

  ```sql
  DELETE FROM users WHERE id IN (SELECT id FROM users AS OF TAG 'v1');
  ```

  With `NOT IN`, it deletes nothing. An `UPDATE` or `ON CONFLICT DO UPDATE ... WHERE` with
  `AS OF` in a subquery is an error and changes nothing. In the same way,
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
- **A whole number like `2.0` in a JSON document is stored as the integer 2, so a division
  with it can lose its fraction.** There is no error. With `n` = 5, `n / two` is 2 instead
  of 2.5, also in `WHERE` and `UPDATE ... SET`. Write `n / CAST(two AS FLOAT)`. A
  parameter `2.0` keeps its type.
- **A switch to `sync` with `SET CONFIG durability.mode` is lost at a restart, and a
  crash can then lose confirmed rows.**
  This happens if the server starts with `REDDB_DURABILITY=async_window(1000)` or
  `async`. After the restart it uses that mode again, but `SHOW CONFIG durability.mode`
  still shows `sync`. In our test with `async_window(1000)`, a killed server lost all 40
  rows that it had just confirmed. With `async`, rows can be lost too.

  **To change the mode for good, change `REDDB_DURABILITY` and restart the server.**
  Without this variable, the server starts with `sync`, which is safe.

  | Way to set the mode | Result |
  |---|---|
  | `REDDB_DURABILITY` | works at every start |
  | `SET CONFIG durability.mode` | lasts only until the next restart |
  | `PUT /config/durability.mode` | no effect, although the answer is `200` |
  | `durability.mode` in the configuration file | no effect |
  | `REDDB_DURABILITY_MODE` | no effect |

  `SHOW CONFIG` shows the saved value, not the active mode. The option of a table,
  `WITH (durability = '...')`, is separate.
- **A database created by a single server can't be started as a primary.** With
  `--role primary`, the start stops with
  `Invalid database: prepared disk-resident database requires a disk-resident writer`. This
  affects databases created with the default storage settings or the preset `embedded`, as in
  our Docker examples.

  **Nothing is lost.** Start the server without `--role primary`, and all rows are there.

  **Will you need a replica later?** Then create the database with `--role primary` from the
  beginning. To move an existing database to a primary, create the new one first, and then
  [move the tables](../operations/cli-logical-export.md#move-tables-to-a-new-database) as
  described
  [for a database with replicas](../operations/cli-logical-export.md#if-the-new-database-will-have-replicas).
- **Don't copy the primary's data folder to make a replica.** Rows
  that were deleted can come back on it, without an error. Start a new replica with an
  empty folder instead. This is only about replicas: a
  [stopped copy](../operations/backup.md) is still the right backup of a single server.
- **On a replica, a read of a large table can miss a few rows while `UPDATE`s arrive from
  the primary.** In a table with 100,000
  rows, 3 of 30 reads missed one to four rows, without an error. The table itself was
  complete, and a later read showed all rows. `COUNT(*)` was right every time.

  We didn't see this with 200 or 5,000 rows, and never on a primary or a standalone
  server. **Read from the primary when every row matters,** for example for an export or
  for bills.
- **Automatic failover can lose confirmed rows. Don't set `REDDB_SUPERVISOR_PEERS`
  for a primary with replicas.** Two servers can accept writes as primary at the same time.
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
  `RESET` leave wrong data in `main` on replicas.** Rows that you update or delete on a branch
  disappear from `main` there. Merged rows don't arrive. After a `RESET`, the table can look
  empty after the next change, and new rows stay hidden. If the replica takes over, it stays
  like that. The primary isn't affected.

  After each of these, start each replica again with an empty data folder and wait until it
  has caught up. **After a `RESET`, or a `MERGE` into a `main` that has no new checkpoint of
  its own, even the new replica is only right at its start:** rows that you update or delete
  later stay there in their old form. Don't read these collections from a replica then, and
  start it again with an empty folder right before a planned takeover.
- **After a manual promotion, a replica can miss rows and still report `healthy`.** This
  happens if it keeps its old folder, gets the new term, and has rows that the promoted server
  never received. Start every other server with an empty folder and the new term: follow
  [the promotion steps](../operations/runbook.md#3-failover-and-promotion). Without the new
  term, a server gets no new rows. Its status is `connecting`, with
  `incoming term 1 is behind current term 2`, but `/health/ready` still answers `200`.
- **A replica that reports `stalled_gap` has stopped.** Check `GET /replication/status` on
  each replica. A replica in this state gets no more changes, and it can miss changes that the
  primary confirmed. The primary keeps them all. **Don't promote this replica.** Make sure that
  the primary has free disk space, and then build the replica again from an empty folder. See
  [Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).
- **On a primary, a transaction with more than about 4 MiB of changes fails** with
  `transaction replication buffer limit exceeded`, and changes nothing. Run `ROLLBACK`,
  and split the change into smaller transactions.
- **While a transaction is open, queries don't use indexes.** The results
  are right, but on large tables the queries are much slower:
  - **Inside `BEGIN ... COMMIT`,** every `SELECT` and every `UPDATE` with a `WHERE` reads the
    whole table. Run single statements without `BEGIN`, and use a transaction only where several
    changes belong together. Check whether your framework or ORM opens a transaction for every
    request.
  - **On all other connections,** queries read the whole table too, as long as the transaction is
    open, even if it is idle. End each one soon with `COMMIT` or `ROLLBACK`.
- **`INSERT` into a large table with a `UNIQUE` column is slow** on a server that isn't a
  primary. Once the table is on disk, each new row reads the whole table. With about 39,000
  rows, an `INSERT` of 500 rows took more than 20 seconds. In a table with a million rows, an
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
  `INSERT` was then fast, and duplicates were still refused.
- **On a primary, old versions of updated rows are never removed.** The same is true for its
  replicas. This affects tables of any size, also when no replica is connected. Every `UPDATE`
  leaves one stored row behind, so the database folder, the memory use and the time to read a
  whole table keep growing. In our test, 900,000 updates in 30 minutes turned 100,000 stored
  rows into 1,000,000. Memory grew from 200 to 788 MB.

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
- **The write-ahead log can grow past 1 GB.** Outside a cluster, the
  size of the log alone doesn't start a checkpoint. In our test with 20,000 rows and 500
  updates a second, `data.rdb-uwal` grew to 1 GB in 30 minutes. Stop the updates, then call
  `POST /checkpoint`: it makes the log small again. In one measurement on a single server,
  one call took it from 227 MB to under 1 MB. It also works on a primary. There, a second
  log, `data.rdb.logical.wal`, stays as large as it was.
- **Queries don't use an index on a nested name such as `meta.level` if an older version made
  it.** The answers are right, and a `UNIQUE` index still refuses duplicates. To make the
  queries fast, drop the index and create it again.
- **Comparisons with a date, a decimal or another typed column have some limits.** RedDB reads
  text next to such a column as a value of its type. Text without a time zone is UTC, and a
  date alone is its midnight. Text that the type can't hold, such as `created < 'yesterday'`,
  is an error. A plain number next to `TIMESTAMP` is always seconds. Next to `TIMESTAMPTZ` and
  `TIMESTAMP_MS`, its size tells the unit: below 10,000,000,000 it is seconds, then
  milliseconds, and from 300,000,000,000,000 on microseconds or nanoseconds. For
  milliseconds from September 1969 to April 1970, use `CAST` with a date.

  These cases are different:

  - On a subquery and in `HAVING`, write a number for an `INT` or `FLOAT` column
    without quotes, and compare `created_at` with seconds. An `ENUM` column gives
    an error there. Put its condition into the subquery.
  - A join of a `TEXT` column with a number finds only text that is written like
    the number: `'7'`, but not `'7.0'`.
  - A join of two `ENUM` columns compares the positions in their lists. Use it
    only when both lists are the same.
  - `CASE`, `EXISTS`, `MERGE` and `DELETE ... USING` give an error for many pairs
    of different types.
  - `GROUP BY` and `DISTINCT` keep `7` and `7.0` apart in a `DECIMAL_TEXT` column.
    `DECIMAL`, `NUMERIC` and `MONEY` are right.
  - A window function with `ORDER BY` on a `MONEY` column doesn't sort it.
- **In a `JOIN`, a field inside an object is empty if you leave out the table name. A `DELETE`
  can then remove every document.** `body.` alone isn't enough here. In a `SELECT` with a
  `JOIN`, `deep.org` and `body.deep.org` have no value in the `WHERE`: `=` finds nothing, and
  `NOT IN` and `IS NULL` match every document. There is no error. This statement deletes
  **all** documents that have a row in `sales`, also those of `globex` and `umbra`:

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

  An `UPDATE` with the first subquery is an error and changes nothing.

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
  comes last. A `DELETE` can then remove every document.** This happens even when you write
  the table name or alias. It affects documents and `JSON` columns in tables, in `WHERE`, in
  `ORDER BY` and in the select list. `=` finds nothing, and `NOT IN` and `IS NULL` match every
  document. There is no error. This statement deletes **all** documents with a sale, also
  those of `globex` and `umbra`:

  ```sql
  DELETE FROM docs WHERE id IN (
    SELECT d.id FROM docs d JOIN sales s ON s.doc_id = d.id
    JOIN stores t ON t.id = s.store_id
    WHERE d.body.deep.org NOT IN ('globex', 'umbra'))
  ```

  An `UPDATE` with this subquery changes every such document too.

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
  then remove every row.**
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
- **`CREATE INDEX` with the name of an existing index on the table replaces that index,
  without an error.** When the old one was `UNIQUE`, the table accepts duplicates from then
  on. Use a new name for every index, or `CREATE INDEX IF NOT EXISTS`, which leaves the old
  index as it is. `SHOW INDEXES ON users` lists the names.
- **A column, alias or index name in another case is taken as a new name, without an error.
  A `UNIQUE` index then accepts duplicates.** In a table `users` with the columns `email` and `n`:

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
- **`UPDATE ... SET` refuses a subquery inside `CASE`.**
  `SET state = CASE WHEN id IN (SELECT ...) THEN 'x' ELSE 'y' END` is an error and changes
  nothing. Run the subquery first and write its values in the statement:
  `CASE WHEN id IN (1, 3) THEN 'x' ELSE 'y' END`.
- **In a `JOIN`, the columns of a `WITH` name without a column list have no value.** There is
  no error. With `LEFT JOIN v`, the conditions `v.user_id IS NULL` and `v.total NOT IN (...)`
  match every row, and an `INSERT` or `DELETE` can then take all rows. **Write the names of
  the columns after the `WITH` name.** This copies the users without an order:

  ```sql
  WITH v (user_id) AS (SELECT user_id FROM orders)
  INSERT INTO inactive (id)
  SELECT u.id FROM users u LEFT JOIN v ON v.user_id = u.id
  WHERE v.user_id IS NULL
  ```

  Without `(user_id)`, it copies every user. A statement without a `JOIN` is right in both
  forms.
- **`AVG` can lose digits of integers above 9,007,199,254,740,992,** without an error. `SUM` is
  right to the last digit. If you need every digit, select `SUM(big)` and `COUNT(big)`, and
  divide them in your program.
- **`ORDER BY` doesn't take a window function, or a name from the select list inside an
  expression.** Such a statement is an error and changes nothing. `ORDER BY diff` works with
  `score - 50 AS diff`. Instead of `ORDER BY ABS(diff)`, write `ORDER BY ABS(score - 50)`. Give
  a window function a name in a subquery and sort by that name:

  ```sql
  DELETE FROM runs WHERE id IN (
    SELECT id FROM (
      SELECT id, ROW_NUMBER() OVER (ORDER BY score DESC) AS r FROM runs) q
    ORDER BY r LIMIT 1)
  ```
- **A window function in a `SELECT` with a `JOIN` returns `NULL` in every row.**
  There is no error, and
  `INSERT ... SELECT` stores the `NULL` values. We saw it with `ROW_NUMBER()`,
  `RANK()` and `SUM(...) OVER`. Run the window function in a subquery,
  as the first table of the `JOIN`:

  ```sql
  SELECT q.id, q.r, d.name
  FROM (SELECT id, dept, ROW_NUMBER() OVER (ORDER BY id) AS r FROM emp) q
  JOIN dep d ON d.id = q.dept
  ```

  The function then counts the rows of `emp` before the `JOIN`. If the `JOIN` leaves
  rows out or repeats them, the numbers have gaps or repeat too.
- **In a subquery on documents, write the table name in front of each column,** such as
  `docs.name`. A name without a table is read from the
  documents, even when only the outer table has that column. The subquery then finds
  nothing, without an error. Only `EXISTS` and `NOT EXISTS` refuse a name that can
  belong to both.
- **A misspelled column name can match every row.** There is no error. When the column is `status`,
  **`DELETE FROM orders WHERE stauts NOT IN ('open', 'paid')` deletes every row.**
  A column that doesn't exist counts as `NULL`, and these conditions are then true
  for all rows, in `SELECT`, `UPDATE` and `DELETE`:
  - `stauts NOT IN (...)`, `stauts NOT LIKE ...` and `stauts IS NULL`;
  - `NOT (stauts = ...)`, and `NOT` with `>`, `IN` or `BETWEEN`;
  - the same conditions after `AND`, such as `id > 0 AND stauts NOT IN (...)`.

  It also happens inside a subquery. This statement deletes every user with an order:

  ```sql
  DELETE FROM users WHERE id IN (SELECT user_id FROM orders WHERE stauts IS NULL);
  ```

  `stauts = ...` and `stauts <> ...` match no row. `SELECT id, stauts` shows `NULL`
  without an error, so a column that is `NULL` in every row can be a wrong name.
  Check the names in a `DELETE` or `UPDATE` against the table.
- **Some comparisons give an error instead of an answer.**
  The message contains `not defined for` or `implicit cast`. Nothing is changed.

  | Condition | Columns with the error | Write this instead |
  |---|---|---|
  | `EXISTS (SELECT 1 FROM o WHERE o.c = t.c)`, also `NOT EXISTS` | `DATE`, `TIME`, `DECIMAL`, `MONEY`, `ENUM`, `EMAIL` | `CAST(o.c AS TEXT) = CAST(t.c AS TEXT)` |
  | `MERGE INTO t USING o ON t.c = o.c` | the same | the same `CAST` on both sides |
  | `CASE WHEN c < '2025-06-02' THEN ...` | `DATE`, `TIME` | `CASE WHEN CAST(c AS TEXT) < '2025-06-02' THEN ...` |
  | `CASE WHEN c < '2025-06-02' THEN ...` | `TIMESTAMPTZ` | `CASE WHEN c < CAST('2025-06-02T00:00:00Z' AS TIMESTAMPTZ) THEN ...` |
  | `CASE WHEN c < 10 THEN ...` | `DECIMAL` | `CASE WHEN CAST(c AS FLOAT) < 10 THEN ...` |

  Use these forms only when both columns have the same type.
- **`<>` and `NOT` with the value `NULL` match every row that has a value.** In standard SQL,
  `n <> NULL` matches no row. In RedDB, a `SELECT` with `n <> $1`, `NOT (n = $1)` or
  `NOT (n > $1)` returns all of these rows when `$1` is `NULL`, and `NOT (n IN (10, $1))`
  returns every row except those with 10. **`DELETE`, `UPDATE` and `ON CONFLICT DO UPDATE` with
  such a condition are an error and change nothing.** `n NOT IN (10, NULL)` matches no row, as
  it should. `UPDATE ... FROM`, `DELETE ... USING` and `MERGE` follow standard SQL.
- **`n = NULL` matches the rows whose own value is `NULL`,** as `n IS NULL` does. In standard
  SQL it matches no row. So `DELETE FROM t WHERE n = $1` deletes the rows without an `n` when
  `$1` is `NULL`. Use `n IS NULL` when you want those rows. A list does the same:
  **`DELETE FROM t WHERE n IN (10, NULL)` deletes the rows with 10 and the rows without an
  `n`.** Leave `NULL` out of the list, and check each parameter before a `DELETE` or an
  `UPDATE`.
- **`body` can show only one field of a document that an earlier version changed with
  `UPDATE ... SET body.note = ...`.** The new value was stored in a second object. The other
  fields are still there with their old values: name them, as in `SELECT id, note FROM docs`.
  This shows the affected documents, with the new values in `body`:

  ```sql
  SELECT rid, id, body FROM docs WHERE body.body IS NOT NULL
  ```

  Write the new values once again, for example with `UPDATE docs SET note = 'b' WHERE id = 1`.
  Then remove the second object with a [`PATCH`](../data-models/documents.md#updating-documents):
  `{"operations": [{"op": "unset", "path": "/body/body"}]}`.
- **`SELECT *` can leave out a column that only some rows have.** There is no error. RedDB
  takes the list of columns from a few rows of the answer. If none of them has a value for a
  column, the whole answer leaves it out. This happens with documents that have different
  fields, and with tables after `ADD COLUMN`, because older rows have no value there. Name the
  columns instead: `SELECT id, phone FROM users`. For documents, the complete document is
  still in the `body` field of the answer.
- **`<>` and `NOT` also match rows whose own value is `NULL`.** `tag <> 'a'`,
  `NOT (tag = 'a')`, `tag NOT IN ('a')` and `tag NOT LIKE 'a%'` include the rows without a
  `tag`. Standard SQL leaves them out. To leave them out, add `AND tag IS NOT NULL`. A row
  policy follows the same rule, so
  [add the condition there too](../security/rls.md#hide-some-values). `NOT enabled` and
  `NOT ILIKE` leave these rows out.
- **After `ALTER TABLE ... RENAME COLUMN`, the existing rows show `NULL` under the
  new name.** The values are not lost: the rows keep them
  under the old name, also after an `UPDATE`, a restart or `red compact`. To
  rename a column, use the steps in
  [Rename a column safely](../migrations/cookbook.md#rename-a-column-safely)
  instead. If you already renamed `a` to `b`, copy the values:
  `UPDATE t SET b = a WHERE b IS NULL AND a IS NOT NULL`. This also fills rows
  whose `b` was set to `NULL` after the rename.
- **`ALTER TABLE ... DROP COLUMN` does not remove the values.** The existing rows keep them,
  and everyone who may read the table can still see them with `SELECT *` or by the old name.
  `VACUUM`, `VACUUM FULL`, a restart and `red compact` don't change that. A new column with
  the same name shows the old values again.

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
  - **A table with `VERSIONED = true`.** `AS OF` still shows the old values, and they stay in
    the file, also after `VACUUM FULL` and `red compact`. To hide them from `AS OF`, run
    `ALTER TABLE users SET VERSIONED = false` before the steps above. `AS OF` then gives an
    error for this table. **This doesn't delete the history: if you turn `VERSIONED` on again,
    `AS OF` can show the old values again.** We have no tested way to delete them.
- The SQL planner does not yet support arbitrary subqueries
  (`SELECT ... FROM (SELECT ...) AS alias` works; correlated subqueries in `WHERE` are
  partial).
- Natural language queries are best-effort and may misinterpret complex intent.
- Graph analytics compute over the full graph unless a projection is specified.
- Remote backends add significant latency.
- **Tree commands get slower when the graph has more nodes.** All nodes
  of the graph count, not only those of the tree. With 2,000 other nodes in the graph, inserting
  a node took 12 ms, moving 11 ms, deleting 11 ms and `TREE VALIDATE` 2 ms. With 20,000 other
  nodes it was 39, 32, 30 and 12 ms. Keep a tree in a graph of its own if the other graph is large.
- A unique index on a graph does not reject a second node with the same value.
  `INSERT INTO g NODE ... ON CONFLICT` adds another node instead of using the
  existing one.
- Use a [stopped copy of the whole data folder](../operations/backup.md) as your
  backup, never only the `.rdb` file: such a copy can open without an error and
  have fewer rows. Online backup works only for a single file without a vault. Official
  builds have no S3.
- **`SET TENANT` does not last over a network connection.** Over HTTP, RedWire and the
  PostgreSQL port the server answers with success, but the next statement has no tenant: it
  finds no rows, and an `INSERT` without the tenant column fails. No rows of another tenant
  are shown. Log in as a [user of the tenant](../security/multi-tenancy.md#users-of-a-tenant),
  or, on a server without login, write `WITHIN TENANT 'acme'` in front of each statement.
- **A `GRANT` does not allow a `JOIN`.** A user who may read
  every table still gets `403` for a `SELECT` with a `JOIN`, or from a view that
  contains one. [Attach a policy](../security/permissions.md#allow-a-join) that
  allows `select` on `database:*`. It opens no table.
- A row policy written for one kind of data, such as `ON DOCUMENTS OF c` or
  `ON NODES OF g`, also blocks rows that it allows. `UPDATE` and `DELETE` change
  nothing, and `SELECT` on a graph or a time series returns nothing. There is no
  error. Write `ON c` instead, which covers every kind of data in the collection.
- **In a sharded cluster, a server that missed a `CREATE TABLE` accepts rows without the
  table's rules.** When the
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
- **In a cluster, write with SQL.** The calls without SQL are refused there, and the message
  names `query()` and `POST /query`. This applies to the HTTP and gRPC calls that create,
  change or delete single rows, documents, nodes, edges, vectors and keys, to PostgreSQL
  `COPY ... FROM` and to bulk streams over RedWire. **Create each table with `CREATE TABLE`
  before you write to it:** the first `insert` over RedWire into a table that doesn't exist
  creates it on one server only.
- **In a cluster, some statements need a copy of the table on every server.** When a table has
  fewer copies than the cluster has servers, for example two copies on three servers, a
  `JOIN`, `UNION`, `WITH`, view or subquery that reads it is refused, and the message names the
  table. Read each table with its own `SELECT`, and combine the rows in your application. The
  number of copies
  ([`replication_factor`](https://docs.reddb.io/guide/cluster/#collection-replication)) is set
  before a table is created and can't be changed later.

  **`VECTOR SEARCH` and `SEARCH SIMILAR` aren't refused:** on such a collection, they search
  only the vectors of the server that is asked, without an error.

  **Window functions (`OVER (...)`), `SELECT DISTINCT` and `DISTINCT ON`** follow the same rule.
  Statements that compare only rows with the same key work with any number of copies.
- **In a cluster, `ON DELETE CASCADE` can refuse a `DELETE` or leave child rows behind.** In
  our test with three servers and ten parents, seven `DELETE`s were refused with
  `foreign key violation`. Three deleted the parent, and one of those left its child row.
  **Delete the child rows first, then the parent.** Foreign keys without `CASCADE` work as
  described. A single server isn't affected.
- **`DELETE` and `UPDATE` with `WHERE _entity_id = ...` change nothing,** without an error,
  although a `SELECT` with this condition finds the row. Use `rid`:
  `DELETE FROM users WHERE rid = 1029`.
- **Don't name a table or collection `any`, `_any`, `entity`, `universal` or `mixed`.**
  `SELECT ... FROM mixed` then also returns rows of other tables, while `COUNT(*)` is right.
  **Statements that read from it can delete all rows of another table:** in our test,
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
- **A query can miss a key while another connection overwrites it.** `SELECT ... FROM` a
  key/value collection missed such a key in about 1 of 200 reads. While a transaction is open,
  it can miss it every time. `KV GET` can also say that there is no value, but rarely. Nothing
  is lost: the next read after the write finds the key. Read keys that change often with
  `KV GET`, and read again if one seems to be missing. Or keep such values in a table and
  change them with `UPDATE`.
- **Some driver calls are refused.** Over gRPC and HTTP, `get` and `delete` by ID can return an
  error, depending on the driver. Use `query()` with SQL, or RedWire. `get` over RedWire tells
  only whether the item exists. [See the table](../clients/drivers.md#which-calls-work).
- **The separate router doesn't work in a cluster that sets `REDDB_CLUSTER_VOTERS`.** It never
  becomes ready: `/health/ready` says `awaiting initial cluster topology`, and every query
  through it gets a `503`. Setting `REDDB_CLUSTER_VOTERS` on the router too doesn't help. The
  members themselves still work, so send requests directly to them. A member
  [forwards a request to the right member, or answers with a redirect](../architecture/cluster-sharding.md#routing).
  Clusters without `REDDB_CLUSTER_VOTERS` are not affected, and the Helm chart doesn't set it.
- **Priority queues ignore the priority.** Messages come in the order they arrived. For urgent
  messages, use [a second queue or `QUEUE LPUSH`](../data-models/queues.md#priority-queues).
- **Some changes send no event to a subscribed queue.** The change is stored, and there is no error:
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
- `ROLLBACK MIGRATION` is always refused. To undo a migration, write a new one
  that reverses the change. Don't revert the commit of a migration by hand: that
  can also remove rows that others wrote to versioned tables.
- `POST /indexes/{name}/warmup` always fails for a graph or vector index, and
  marks it as `failed`. Searches still work. The next
  write followed by a checkpoint clears the mark.
- **The `TTL` of a hypertable never deletes old rows.** `TTL`, `HYPERTABLE_SET_TTL` and
  `HYPERTABLE_DROP_CHUNKS_BEFORE` leave all rows stored. `COUNT(*)` and `SUM` still include
  them, but a `SELECT` with a filter on the time column can leave them out. There is no error.
  The functions `drop_chunks` and `add_retention_policy`, which earlier versions of this
  documentation named, don't exist.

  **For a new hypertable, use `RETENTION` instead.** It deletes each row 90 days after its
  insertion, not by its time column:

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
- **The results of an aggregate from `CA_REGISTER` aren't kept over a restart.** Run
  `CA_REFRESH` after a start. A read-only server or a replica also doesn't keep aggregates and
  models that you register there: register them again after every start.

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
