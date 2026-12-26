# Migration Cookbook

Recipes for common real-world migration patterns. Each recipe is a
self-contained problem and solution.

---

## Rename a column safely

**Problem:** You need to rename `user_name` to `display_name` in `users`.
Applications read and write the column. You cannot cut over instantaneously
without downtime.

**Solution:** Add the new column, backfill it, keep both in sync with a
trigger, then drop the old column in a later migration after all application
code has been updated.

**Phase 1: Add the new column**

```sql
CREATE MIGRATION add_display_name
AS
  ALTER TABLE users ADD COLUMN display_name TEXT;
```

**Phase 2: Backfill from the old column**

```sql
CREATE MIGRATION backfill_display_name BATCH 5000 ROWS
DEPENDS ON add_display_name
AS
  UPDATE users
  SET display_name = user_name
  WHERE display_name IS NULL
    AND user_name IS NOT NULL;
```

Keep the second condition. Without it, the migration fails if a row was inserted without
`user_name`.

**Phase 3: Apply phases 1 and 2**

```sql
APPLY MIGRATION add_display_name;
APPLY MIGRATION backfill_display_name;
```

At this point, both columns exist and are in sync. Deploy application code
that writes to `display_name`. Old code still reads and writes `user_name`.

**Phase 4: Drop the old column (after all code is updated)**

```sql
CREATE MIGRATION drop_user_name NO ROLLBACK
DEPENDS ON backfill_display_name
AS
  ALTER TABLE users DROP COLUMN user_name;

APPLY MIGRATION drop_user_name;
```

`NO ROLLBACK` because values that users wrote to `user_name` after the backfill
cannot be reconstructed from `display_name` alone.

Change views and event conditions that name `user_name` before applying the
last migration. On an ordinary table, `DROP COLUMN` removes the values from
the current rows. Copies can remain in the database file and older backups.
See [Known Issues](../reference/limitations.md#known-issues).

---

## Add a NOT NULL column with a backfill

**Problem:** You want to add `status TEXT NOT NULL DEFAULT 'active'` to
`orders`, but the table has 20 million rows and you cannot afford a full
table lock for the duration of a bulk update.

**Solution:** Add the column as nullable, backfill in batches, then add
the `NOT NULL` constraint.

**Step 1: Add column as nullable**

```sql
CREATE MIGRATION add_orders_status
AS
  ALTER TABLE orders ADD COLUMN status TEXT;
```

**Step 2: Backfill in batches**

```sql
CREATE MIGRATION backfill_orders_status BATCH 10000 ROWS
DEPENDS ON add_orders_status
AS
  UPDATE orders
  SET status = 'active'
  WHERE status IS NULL;
```

**Step 3: Add the NOT NULL constraint**

```sql
CREATE MIGRATION constrain_orders_status
DEPENDS ON backfill_orders_status
AS
  ALTER TABLE orders ALTER COLUMN status SET NOT NULL;
  ALTER TABLE orders ALTER COLUMN status SET DEFAULT 'active';
```

`SET NOT NULL` is an error while a row has no value in the column, for example one that was
inserted after step 2. Give these rows a value with the `UPDATE` of step 2, and apply step 3
again.

**Apply in order:**

```sql
APPLY MIGRATION *;
```

RedDB applies the three migrations in dependency order. The batch step
processes rows in 10,000-row chunks, so the full table lock is never held
for more than one batch at a time.

---

## Populate a new denormalized column in batches

**Problem:** You have `orders` with `user_id` and a `users` table. You want
to add `user_email` to `orders` for fast reads without joining every time.

**Solution:** Add the column, then backfill from the join.

```sql
CREATE MIGRATION add_order_user_email
AS
  ALTER TABLE orders ADD COLUMN user_email TEXT;

CREATE MIGRATION backfill_order_user_email BATCH 5000 ROWS
DEPENDS ON add_order_user_email
AS
  UPDATE orders o
  SET user_email = (
    SELECT email FROM users WHERE id = o.user_id
  )
  WHERE o.user_email IS NULL;

APPLY MIGRATION *;
```

Note that the scanner will detect both `orders` and `users` in the
backfill migration's body (via the subquery `FROM users`). If there are
other migrations that touch `orders` or `users`, you may see an ambiguity
warning and need to add explicit `DEPENDS ON` clauses.

---

## Remove a deprecated table

**Problem:** `legacy_sessions` is no longer used. You want to remove it.
The table has no foreign keys pointing to it. This is irreversible.

**Solution:**

```sql
CREATE MIGRATION drop_legacy_sessions NO ROLLBACK
AS
  DROP TABLE legacy_sessions;

APPLY MIGRATION drop_legacy_sessions;
```

`NO ROLLBACK` because the data is permanently destroyed. If you later
discover the table was still needed, you cannot recover via rollback — you
would need a backup.

**Safer approach if unsure:** archive instead of drop.

```sql
CREATE MIGRATION archive_legacy_sessions NO ROLLBACK
AS
  CREATE TABLE legacy_sessions_archive AS SELECT * FROM legacy_sessions;
  DROP TABLE legacy_sessions;
```

This preserves the data in an archive table while removing the operational
table. The archive can be dropped later once you are confident no data is
needed.

---

## Coordinate migrations across multiple feature branches

**Problem:** Engineer A is on `feature/add-scores` adding a `score` column.
Engineer B is on `feature/add-ranks` adding a `rank` column. Both need to
merge to `main`. `add-ranks` logically depends on `add-scores`.

**Solution:** Engineer B adds an explicit `DEPENDS ON` clause that references
Engineer A's migration name. When both branches are merged, the dependency
is enforced during application.

**Engineer A on `feature/add-scores`:**

```sql
CREATE MIGRATION add_score_column
AS
  ALTER TABLE users ADD COLUMN score INT NOT NULL DEFAULT 0;
```

**Engineer B on `feature/add-ranks`:**

```sql
CREATE MIGRATION add_rank_column
DEPENDS ON add_score_column
AS
  ALTER TABLE users ADD COLUMN rank INT;

CREATE MIGRATION populate_ranks BATCH 2000 ROWS
DEPENDS ON add_rank_column
AS
  UPDATE users
  SET rank = (
    SELECT count(*) + 1 FROM users u2
    WHERE u2.score > users.score
  )
  WHERE rank IS NULL;
```

**After both branches are merged to `main`:**

```sql
APPLY MIGRATION *;
```

RedDB's topological sort resolves the ordering: `add_score_column` runs
first (no deps), then `add_rank_column` (depends on `add_score_column`),
then `populate_ranks` (depends on `add_rank_column`).

If `add_score_column` does not exist when `add_rank_column` is registered
(because Engineer A's branch has not merged yet), `CREATE MIGRATION` with
`DEPENDS ON add_score_column` returns:

```
ERROR: unknown migration 'add_score_column' referenced in DEPENDS ON
```

This is a signal to Engineer B to either wait for the merge or register
the dependency on the fly after the merge.

---

## Undo a migration that caused a problem

**Problem:** A migration was applied to production and broke something. You need
to undo it quickly.

[`ROLLBACK MIGRATION`](./commands.md#rollback-migration) is always refused, so
undo it with a new migration.

**Step 1: Find the migration and what it did**

```sql
SELECT name, status, applied_at, vcs_commit_hash
FROM red_migrations
WHERE status = 'applied'
ORDER BY applied_at DESC
LIMIT 5;

EXPLAIN MIGRATION <name>;
```

**Step 2: Apply a migration that reverses it**

```sql
CREATE MIGRATION undo_<name> DEPENDS ON <name> AS
  <statements that reverse the change>;
APPLY MIGRATION undo_<name>;
```

If the migration changed or deleted rows, take the old values from a commit made
before it, or from a backup:

```sql
SELECT <affected columns> FROM <affected table>
AS OF COMMIT '<hash of the commit before the migration>';
```

**Step 3: Check the data**

```sql
SELECT <affected columns> FROM <affected table> LIMIT 10;
```

---

## Split a column into two columns

**Problem:** `full_name TEXT` needs to be split into `first_name TEXT` and
`last_name TEXT`. Names are formatted as "First Last" (single space).

```sql
-- Step 1: Add new columns
CREATE MIGRATION split_full_name_add_columns
AS
  ALTER TABLE users ADD COLUMN first_name TEXT;
  ALTER TABLE users ADD COLUMN last_name TEXT;

-- Step 2: Backfill by splitting on space
CREATE MIGRATION split_full_name_backfill BATCH 5000 ROWS
DEPENDS ON split_full_name_add_columns
AS
  UPDATE users
  SET
    first_name = split_part(full_name, ' ', 1),
    last_name  = split_part(full_name, ' ', 2)
  WHERE first_name IS NULL;

-- Step 3: Add NOT NULL constraints once backfilled
CREATE MIGRATION split_full_name_constrain
DEPENDS ON split_full_name_backfill
AS
  ALTER TABLE users ALTER COLUMN first_name SET NOT NULL;
  ALTER TABLE users ALTER COLUMN last_name  SET NOT NULL;

-- Step 4: Drop the old column (only after all code is migrated)
CREATE MIGRATION split_full_name_drop_old NO ROLLBACK
DEPENDS ON split_full_name_constrain
AS
  ALTER TABLE users DROP COLUMN full_name;

-- Apply steps 1–3 now; defer step 4 until application code no longer reads full_name
APPLY MIGRATION split_full_name_add_columns;
APPLY MIGRATION split_full_name_backfill;
APPLY MIGRATION split_full_name_constrain;
```

---

## Index creation on a large table

To add an index on `events(created_at)`, schedule a maintenance window that
can accommodate a scan of the table. RedDB holds the table's index topology
write lock while it fills and publishes the index. Writers that need the
same lock wait for the build to finish.

```sql
CREATE MIGRATION add_events_created_index
AS
  CREATE INDEX idx_events_created_at ON events (created_at);
```

To keep writers active, issue `CREATE INDEX CONCURRENTLY IF NOT EXISTS
idx_events_created_at ON events (created_at)` in autocommit. This form builds
a non-unique B-tree on one or more declared table columns. The build reserves
memory for a private resident index and publishes it after reconciling concurrent
changes. If a checkpoint replaces the source or the bounded change history
expires, retry the statement (SQLSTATE `40001`).
For details about coordination with writers, see
[Index topology admission](../architecture/index-topology-admission.md).

---

## Backfill from an external source via a temporary staging table

**Problem:** You need to import a CSV of new data into an existing table.
Some people in the file may already be in the table.

**Solution:** Load the file into a staging table, copy only the new people, check who
was left out, and then drop the staging table. The example needs a `users` table with
`email`, `name` and `external_id`.

```sql
-- Step 1: Create a staging table
CREATE MIGRATION create_import_staging
AS
  CREATE TABLE import_users_staging (
    external_id TEXT PRIMARY KEY,
    email TEXT UNIQUE,
    name TEXT,
    imported_at TIMESTAMP DEFAULT now()
  );

-- Step 2: (Load the CSV into staging — done outside migrations)
-- See https://github.com/reddb-io/reddb/blob/main/docs/legacy/api/ingest.md#a-csv-file

-- Step 3: Copy the people whose external_id and email are both new
CREATE MIGRATION import_users_from_staging
DEPENDS ON create_import_staging
AS
  INSERT INTO users (email, name, external_id)
  SELECT s.email, s.name, s.external_id
  FROM import_users_staging s
  LEFT JOIN users same_id ON same_id.external_id = s.external_id
  LEFT JOIN users same_email ON same_email.email = s.email
  WHERE same_id.external_id IS NULL
    AND same_email.email IS NULL;

-- Step 4: Drop the staging table (irreversible)
CREATE MIGRATION drop_import_staging NO ROLLBACK
DEPENDS ON import_users_from_staging
AS
  DROP TABLE import_users_staging;
```

Apply the first two migrations, and load the CSV between them:

```sql
APPLY MIGRATION create_import_staging;
-- (load CSV here)
APPLY MIGRATION import_users_from_staging;
```

Before you drop the staging table, look for people who were left out. This query
returns everyone whose `external_id` isn't in `users`, because a user with the same
email already exists:

```sql
SELECT s.external_id, s.email
FROM import_users_staging s
LEFT JOIN users u ON u.external_id = s.external_id
WHERE u.external_id IS NULL;
```

When you no longer need those rows, drop the table:

```sql
APPLY MIGRATION drop_import_staging;
```

The import has no `BATCH`, because
[a batched body must be a single `UPDATE`](./data-migrations.md#the-loop-body-requirement).
