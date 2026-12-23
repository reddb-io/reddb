# Views & Materialized Views

RedDB supports both virtual views (query rewriting) and materialized
views (cached results with refresh policies).

## Regular views

Stored SQL that executes on every reference:

```sql
CREATE VIEW active_users AS
  SELECT id, email, last_seen
  FROM users
  WHERE status = 'active';

SELECT * FROM active_users;
-- last_seen is a TIMESTAMP: 1767225600 is 2026-01-01 00:00 UTC, in seconds
SELECT * FROM active_users WHERE last_seen > 1767225600;
```

> [!WARNING]
> **Don't use `COUNT(*)`, `GROUP BY`, `ORDER BY`, `DISTINCT` or a shorter column list
> on a view yet.** The answer can be the rows of the view instead, without an error.
> Run such a statement on the tables, or on a
> [materialized view](#materialized-views), whose rows are as old as the last refresh.
> **Don't join a view either:** the rows are wrong, and a `DELETE` that uses such a
> `JOIN` can delete every row. Join the table itself or a materialized view. See the
> [known issues](../reference/limitations.md#known-issues).

Outer `WHERE`, `LIMIT`, and `OFFSET` clauses merge into the view's
body — a `SELECT * FROM active_users WHERE last_seen > 1767225600`
evaluates `status = 'active' AND last_seen > 1767225600` against
the base table, not a two-pass scan.

`CREATE OR REPLACE VIEW` updates an existing definition and flushes
the plan / result caches so subsequent queries see the new body:

```sql
CREATE OR REPLACE VIEW active_users AS
  SELECT id, email, last_seen, tenant_id
  FROM users
  WHERE status = 'active' AND deleted_at IS NULL;
```

Drop (also clears caches):

```sql
DROP VIEW IF EXISTS active_users;
```

### Stacked views

Views can reference other views. The rewriter merges each outer
predicate into the body recursively, so filters compose cleanly:

```sql
CREATE VIEW error_events AS
  SELECT * FROM events WHERE severity = 'error';

CREATE VIEW auth_errors AS
  SELECT * FROM error_events WHERE module = 'auth';

SELECT * FROM auth_errors;
-- evaluates severity = 'error' AND module = 'auth' on events
```

### Nested views

The rewriter descends `TableSource::Subquery` recursively, so views
that reference other views work:

```sql
CREATE VIEW acme_users AS
  SELECT * FROM active_users WHERE tenant_id = 'acme';

SELECT * FROM acme_users;
-- rewrites to: SELECT * FROM (SELECT ... FROM (SELECT ... FROM users ...))
```

## Materialized views

Cache query results, refresh on demand:

```sql
CREATE MATERIALIZED VIEW user_stats AS
  SELECT
    tenant_id,
    count(*) AS total,
    count(*) FILTER (WHERE status = 'active') AS active_count,
    max(last_seen) AS last_activity
  FROM users
  GROUP BY tenant_id;

-- read the cache (fast)
SELECT * FROM user_stats;

-- manual refresh
REFRESH MATERIALIZED VIEW user_stats;
```

### Schedule a refresh

By default the stored rows change when you run `REFRESH MATERIALIZED VIEW`.
To refresh on a schedule, put `REFRESH EVERY` after the defining query.
This view counts all events per service and refreshes once an hour.

```sql
CREATE MATERIALIZED VIEW service_activity AS
SELECT service, COUNT(*) AS hits
FROM events
GROUP BY service
REFRESH EVERY 1 h;
```

The interval controls when the query runs. It does not filter the rows
to the last hour. For a dashboard that must reflect each write immediately,
use a regular view.

### Whose rights a refresh uses

A materialized view stores its rows once, for everyone who may read the view.
While authentication is enabled:

- Creating the view requires the right to read what its query reads.
- The view records the user who created it. Every refresh, scheduled or manual,
  reads as that user with the rights the user has at that moment. It does not
  matter who runs `REFRESH`. Row policies, `TENANT BY` and `MASKED` columns
  apply as they do to that user. With an API key that has a lower role than its
  user, refreshes keep to the role of the key.
- When the user loses a right the query needs, is disabled or is deleted, the
  refresh fails. The stored rows stay as they are. The error is in
  `last_error` of `red.materialized_views` and in the server log.
- `CREATE OR REPLACE MATERIALIZED VIEW` makes the caller the new owner. When the
  owner or the definition changes, the view is empty until its next refresh.
- A view created by a user of a tenant belongs to that tenant. Only its users,
  as far as their policies allow, and platform administrators can read,
  refresh, replace, change or drop it. For everyone else it is not listed. To
  share a view between tenants, create it as a user without a tenant.

A view created while authentication was disabled, or by a version that did not
record an owner, is not refreshed until you recreate it with
`CREATE OR REPLACE MATERIALIZED VIEW`. Until then users of a tenant cannot use
it, and only a platform administrator can recreate it for them. Users without a
tenant still get its stored rows, so check that all of them may see these.

## Views with RLS and tenancy

Regular views inherit the RLS policies of their source tables at evaluation
time. A view over a tenant-scoped table is automatically
tenant-scoped:

```sql
CREATE TABLE orders (id INT, org TEXT, placed_at TIMESTAMP) TENANT BY (org);

CREATE VIEW recent_orders AS
  SELECT * FROM orders WHERE placed_at > now() - interval '7 days';

SET TENANT 'acme';
SELECT * FROM recent_orders;   -- only 'acme' orders
```

A regular view gives no rights of its own. To read it, a user needs the right to
read its tables, and can then read those tables directly too. So a view does not
hide a column. Use a [column policy or a mask](../security/permissions.md) for
that.

## When to use which

| Need | Choose |
|------|--------|
| Logical rename / projection of columns | Regular view |
| Hide columns from clients | A [column policy or a mask](../security/permissions.md) |
| Precompute an expensive aggregate | Materialized view |
| Refresh cached dashboards at fixed intervals | Materialized view with `REFRESH EVERY` |
| Always-fresh reads | Regular view |
| Keep results after the source rows expire | Write the summary to a separate table |

## Limitations

- View definitions live in memory — persist across restart is on the
  roadmap (materialized-view cache already writes to `red.config`).
- No indexable materialized views yet (read-only cache).
- `WITH (security_barrier = true)` PG option not yet honoured —
  predicates are always pushed through the rewrite.

## See also

- [SELECT](select.md)
- [Row Level Security](../security/rls.md)
