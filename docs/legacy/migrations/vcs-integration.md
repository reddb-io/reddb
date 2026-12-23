# VCS Integration

Every applied migration creates a VCS commit. This is not a log entry or
an audit row — it is a full commit in RedDB's version-control layer,
carrying the same semantics as any other VCS commit: it is immutable,
content-addressed, and can be compared or used as a
time-travel target.

See [Git for Data — Overview](/vcs/overview.md) for background on RedDB's
VCS layer.

---

## What happens when you apply a migration

When `APPLY MIGRATION <name>` succeeds:

1. The SQL body executes.
2. On commit, the engine calls `vcs.commit` with the message:
   `migration: apply <name>`
3. The resulting commit hash is written to `red_migrations.vcs_commit_hash`.
4. `status` is updated to `'applied'` and `applied_at` is set.

If the VCS commit fails after the migration body has executed, the command
returns an error, marks the migration `failed`, and records the commit error in
`red_migrations.error`. The migration is not marked `applied` with an empty
commit hash.

### Commit message format

| Scenario | Commit message |
|---|---|
| Plain apply | `migration: apply add_verified_at` |
| Apply with `FOR TENANT` context | `migration: apply backfill_scores` |

Migration status and commit hash are global today. Native per-tenant commit
tracking is not implemented yet.

### Reading the commit hash

```sql
SELECT name, vcs_commit_hash, applied_at
FROM red_migrations
WHERE status = 'applied'
ORDER BY applied_at;
```

```
 name                  | vcs_commit_hash | applied_at
-----------------------+-----------------+---------------------
 add_verified_at       | a3f91c2d...     | 2026-05-01 10:01:03
 backfill_verified_at  | b72e4401...     | 2026-05-01 10:01:03
```

---

## Undo a migration

Write a new migration that reverses the change.
[`ROLLBACK MIGRATION`](./commands.md#rollback-migration) is always refused.

> [!WARNING]
> Don't revert the commit of a migration by hand. It also holds every other
> change to versioned tables since the commit before it, so `REVERT` and `RESET`
> also remove rows that others wrote in that time. Compare each table with
> versions first, [as shown below](#inspecting-migration-history-via-vcs-log).

---

## Time-travel to a pre-migration state

Because each migration creates a commit, you can query the exact state
of a collection at any point in the migration history:

```sql
-- State before backfill_verified_at ran (column exists, values are null)
SELECT id, verified_at
FROM users
AS OF COMMIT 'a3f91c2d...'
LIMIT 5;
```

```
 id | verified_at
----+-------------
  1 | null
  2 | null
  3 | null
```

```sql
-- State after backfill_verified_at ran (column populated)
SELECT id, verified_at
FROM users
AS OF COMMIT 'b72e4401...'
LIMIT 5;
```

```
 id | verified_at
----+---------------------
  1 | 2026-04-01 09:00:00
  2 | 2026-04-01 09:00:01
  3 | 2026-04-01 09:00:02
```

This is useful for incident investigation: you can pinpoint exactly which
migration introduced a data state and query against the exact snapshot.

You can also reference the commit by a branch or tag if you tagged it:

```sql
-- Tag the commit after a release
red vcs tag v2.3.0 b72e4401

-- Later, query against that tag
SELECT count(*) FROM users AS OF TAG 'v2.3.0';
```

---

## Current VCS scope

Applied migrations create normal VCS commits, but migration definitions are not
branch-scoped today. `red_migrations` is a global system collection: if you
register a migration on a feature branch and then check out `main`, that
migration definition is still visible through `SELECT * FROM red_migrations`.

### Workflow

```sql
-- Create a feature branch
-- (from CLI or via VCS commands)
```

```bash
red vcs branch feature/add-scores
red vcs checkout feature/add-scores
```

```sql
-- Register and apply on the feature branch
CREATE MIGRATION add_score_column
AS
  ALTER TABLE users ADD COLUMN score INT NOT NULL DEFAULT 0;

APPLY MIGRATION add_score_column;
```

The migration definition is global immediately. The apply step still creates a
`migration: apply add_score_column` commit through the VCS layer, but schema
state and data reconciliation are not isolated behind a branch-local migration
registry.

### Merge and conflict detection status

When you merge the feature branch into `main`:

```bash
red vcs merge feature/add-scores
```

`MigrationConflict` is not emitted by `red vcs merge` today. Merge conflict
materialization covers VCS-opted user collections; it does not derive
schema-aware conflicts from migration bodies or block the merge because two
migrations touched the same collection.

Use explicit `DEPENDS ON` edges after both migration definitions exist. If one
branch references a migration that has not been registered yet,
`CREATE MIGRATION ... DEPENDS ON ...` fails with an unknown migration error, so
register the prerequisite first or add the dependent migration after both
definitions are available.

### Why this matters

The current contract makes migration ordering explicit instead of pretending
branch-local schema merge blocking exists. Until branch-scoped migration
metadata lands, review migrations that touch the same collection and encode the
chosen order with `DEPENDS ON`.

---

## Inspecting migration history via VCS log

```bash
# Show all migration commits
red vcs log | grep "migration:"
```

```
commit a3f91c2d... migration: apply add_verified_at
commit b72e4401... migration: apply backfill_verified_at
commit c90d5512... migration: apply add_verified_at
commit d481aa73... migration: apply backfill_verified_at
```

You can also compare a table between two commits. Stop the server first, because the
command opens the file itself:

```bash
red vcs impact a3f91c2d b72e4401 \
  "SELECT id, verified_at FROM users ORDER BY id" --path data.rdb
```

It prints the rows that differ: `-` for the first commit, `+` for the second one.

---

## Collections that must be VCS-opted-in

For `AS OF COMMIT` queries on collections touched by migrations to work,
those collections must be opted into VCS versioning:

```sql
ALTER TABLE users SET VERSIONED = true;
```

System collections (`red_migrations`, `red_migration_deps`) are versioned
automatically. User collections require explicit opt-in. See
[Git for Data — Walkthrough](/vcs/walkthrough.md) for details.

If you attempt `AS OF COMMIT` on a non-versioned collection, the engine
returns:

```
ERROR: AS OF requires a versioned collection — 'users' has not opted in.
Call ALTER TABLE users SET VERSIONED = true first.
```
