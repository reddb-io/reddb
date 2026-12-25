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

Use a view like a table: with its own `WHERE`, `GROUP BY`, `ORDER BY` and `LIMIT`, in a
`JOIN`, and in a subquery. This gives each active user the sum of their paid orders:

```sql
CREATE VIEW order_totals AS
  SELECT user_id, SUM(total) AS total
  FROM orders
  WHERE state = 'paid'
  GROUP BY user_id;

SELECT u.email, t.total
FROM active_users u
LEFT JOIN order_totals t ON t.user_id = u.id
ORDER BY u.id;
```

**The server forgets regular views when it stops.** Keep their `CREATE VIEW` statements and
run them again after each start. Until then, a statement that reads the view fails with
`404 not found`. Materialized views stay.

`CREATE OR REPLACE VIEW` changes the definition. The next query uses the new one:

```sql
CREATE OR REPLACE VIEW active_users AS
  SELECT id, email, last_seen, tenant_id
  FROM users
  WHERE status = 'active' AND deleted_at IS NULL;
```

A view can't have the name of a table or another collection. To rename its columns, use `AS`
in the `SELECT`. `CREATE VIEW v (a, b) AS` is a syntax error.

### Writes

A view takes no writes, and neither does a materialized view. `INSERT`, `UPDATE` and `DELETE`
fail with `active_users is a view and takes no writes; write to the collections it reads`.
You can use a view in the condition of a write to a table:

```sql
DELETE FROM sessions WHERE user_id NOT IN (SELECT id FROM active_users);
```

### The `rid` of a row

`SELECT *` on a view returns the columns of the view, without the `rid`. Ask for it by name.
You can also search by it:

```sql
SELECT rid, email FROM active_users WHERE rid = $1;
```

When each row of the view is one row of a table, this is the `rid` of that row. When the view
groups rows, `rid` is `NULL`.

Remove a view:

```sql
DROP VIEW IF EXISTS active_users;
```

### Views that read other views

A view can read another view. All conditions apply together:

```sql
CREATE VIEW error_events AS
  SELECT * FROM events WHERE severity = 'error';

CREATE VIEW auth_errors AS
  SELECT * FROM error_events WHERE module = 'auth';

SELECT * FROM auth_errors;
-- the events with severity = 'error' AND module = 'auth'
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

- Regular views are gone after a restart. Create them again.
- A view can't have an index. Create it on the table that the view reads.
- `CREATE VIEW v WITH (security_barrier = true)` is a syntax error.

## See also

- [SELECT](select.md)
- [Row Level Security](../security/rls.md)
