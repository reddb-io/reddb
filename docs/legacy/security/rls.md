# Row-Level Security (RLS)

RedDB implements PostgreSQL-style row-level security: arbitrary
boolean predicates that gate every read and mutation on a table,
evaluated per-row against session state.

## Quick reference

```text
CREATE POLICY policy_name
  ON [<kind> OF] table_or_collection_name
  [FOR SELECT|INSERT|UPDATE|DELETE|ALL]
  [TO role_name]
  USING (predicate_expression);

DROP POLICY [IF EXISTS] policy_name ON collection_name;

ALTER TABLE collection_name ENABLE  ROW LEVEL SECURITY;
ALTER TABLE collection_name DISABLE ROW LEVEL SECURITY;
```

`<kind>` is one of `NODES`, `EDGES`, `VECTORS`, `MESSAGES`, `POINTS`,
`DOCUMENTS`, or `TABLE` (default). Kind-scoped policies only gate
the matching entity kind — a `NODES` policy never filters a table
SELECT on the same collection.

Use `ENABLE ROW LEVEL SECURITY` to activate policies on a table.
`TENANT BY` activates row-level security automatically.

## Gate model

RedDB's RLS uses PG's permissive-default evaluation:

- For a given `(table, role, action)`, collect every application policy that
  matches.
- Combine predicates with `OR` — a row passes if **any** policy
  accepts it.
- AND the combined predicate into the user's `WHERE` before execution.
- For a table with declarative tenancy, also require the row's tenant to
  match the session tenant.
- With tenancy alone, the tenant check is sufficient. Once application
  policies are required, zero matches for the action and role deny access.

When RLS is disabled on a table, policies remain defined but are
ignored.

## Examples

### Per-user ownership

Quote the table name `"documents"` here. An unquoted `DOCUMENTS` after
`ON` starts a kind-scoped policy such as `ON DOCUMENTS OF notes`.

```sql
CREATE POLICY own_rows
  ON "documents"
  USING (owner_id = CURRENT_USER());

ALTER TABLE "documents" ENABLE ROW LEVEL SECURITY;
```

### Role-scoped policies

Different policies for different roles:

```sql
-- analysts see everything non-draft
CREATE POLICY analyst_read
  ON "documents"
  FOR SELECT
  TO analyst
  USING (status != 'draft');

-- editors see their drafts + published
CREATE POLICY editor_read
  ON "documents"
  FOR SELECT
  TO editor
  USING (status = 'published' OR owner_id = CURRENT_USER());

ALTER TABLE "documents" ENABLE ROW LEVEL SECURITY;
```

A logged-in `analyst` gets only the analyst policy. A logged-in
`editor` gets only the editor policy. An unauthenticated session
matches neither — zero rows.

### Multi-tenant with shared public rows

Each tenant sees its own rows **plus** rows marked public:

```sql
CREATE POLICY tenant_or_public
  ON articles
  USING (org = CURRENT_TENANT() OR visibility = 'public');

ALTER TABLE articles ENABLE ROW LEVEL SECURITY;
```

### Action-specific policy

Read and delete gated differently:

```sql
CREATE POLICY read_own
  ON orders
  FOR SELECT
  USING (customer_id = CURRENT_USER());

CREATE POLICY cancel_own_pending
  ON orders
  FOR DELETE
  USING (customer_id = CURRENT_USER() AND status = 'pending');

ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
```

### Per-entity-kind policies

RLS works across every data model, not just tables. Target the kind
explicitly with `ON <kind> OF <collection>`:

```sql
-- graph nodes
CREATE POLICY own_nodes ON NODES OF social
  USING (properties.owner = CURRENT_USER());

-- graph edges
CREATE POLICY my_relations ON EDGES OF social
  USING (properties.visibility = 'public');

-- vector collections (metadata-scoped)
CREATE POLICY tenant_vecs ON VECTORS OF articles
  USING (metadata.tenant = CURRENT_TENANT());

-- queue messages (payload-scoped)
CREATE POLICY my_jobs ON MESSAGES OF jobs
  USING (payload.user_id = CURRENT_USER());

-- timeseries points (tag-scoped)
CREATE POLICY my_hosts ON metrics
  USING (tags.host IN ('web-1', 'web-3'));

ALTER TABLE jobs ENABLE ROW LEVEL SECURITY;
ALTER TABLE metrics ENABLE ROW LEVEL SECURITY;
```

The last policy says `ON metrics`, because `ON POINTS OF metrics` also hides the points
that it allows. [Known Issues](../reference/limitations.md#known-issues) lists the other
kinds with this problem.

At the moment, a policy with `IN (SELECT ...)` doesn't work on a table or a time series:
it hides every row, or the statement fails. List the values, or compare a column with
`CURRENT_TENANT()` or `CURRENT_USER()`.

The predicate evaluates against the entity's native fields —
`properties` for nodes/edges, `metadata` for vectors, `payload`
JSON for queue messages, `tags` for timeseries points. Dotted
paths work on any of them (same resolver as
[Multi-Tenancy dotted paths](multi-tenancy.md#dotted-paths—json-native-tenancy)).

Legacy `TABLE` policies on the same collection still apply to
non-tabular reads for backwards compatibility — `CREATE TABLE ...
TENANT BY (col)` installs its auto-policy under `TABLE` and the
evaluator applies it to any kind.

## Session context in policies

Policies typically reference one of the built-in session scalars:

| Scalar | Source |
|--------|--------|
| `CURRENT_USER()` / `SESSION_USER()` / `USER` | Auth thread-local (username) |
| `CURRENT_ROLE()` | Auth thread-local (role name) |
| `CURRENT_TENANT()` | Session tenant handle |

These are marked `Volatile` in the function catalog so the planner
never constant-folds them across rows.

## Relationship with declarative tenancy

`CREATE TABLE ... TENANT BY (col)` installs a reserved policy named
`__tenant_iso` automatically. With tenancy alone, the tenant predicate
limits reads and writes to the active tenant. Adding an application policy
or explicitly enabling row-level security also requires a matching policy
for the action and role. The tenant predicate is mandatory for every action.

```sql
CREATE TABLE articles (id INT, org TEXT, visibility TEXT) TENANT BY (org);
-- implicit policy __tenant_iso: USING (org = CURRENT_TENANT())

CREATE POLICY public_reads
  ON articles
  FOR SELECT
  USING (visibility = 'public');
-- Only public articles in the active tenant are visible. No writes are allowed.
```

Dropping the last application policy keeps access closed, including after restart.
When upgrading from a release with volatile policy definitions, reapply the
original SQL once before accepting traffic. Older releases
did not persist evidence that a tenant table had a custom policy unless RLS
was also enabled explicitly. Review publications that previously used the
automatic tenant policy to share rows across tenants.

See [Multi-Tenancy](multi-tenancy.md) for the declarative form.

## Observability

`ALTER TABLE ... ENABLE ROW LEVEL SECURITY` persists the toggle to
the `rls.enabled.{table}` key in `red.config`. On a persistent database,
`CREATE POLICY` records the definition in the database and `DROP POLICY`
records its removal. Run each as an autocommit statement.
On open, RedDB validates and compiles the definitions
before serving requests. An invalid stored definition stops the open.

On a serverless deployment, policies travel with the database snapshot and WAL.
A replacement worker recovers the policy version at the database's recovery
point. [Serverless WAL archive and RPO](../deployment/serverless.md#wal-archive-and-rpo)

## Limitations

- SQL UPDATE checks its UPDATE policy against both the existing row and
  the proposed row before publication. For a state transition such as
  `ready` to `claimed`, authorize both states and select the source state
  in the query. There is no separate `WITH CHECK` clause yet.
- A `LEFT`, `RIGHT` or `FULL JOIN` with a table that has a policy can leave out the
  rows without a match. See the
  [known issues](../reference/limitations.md#known-issues) for a second statement
  that finds them.
- `BYPASSRLS` privilege for admin users is planned.

## See also

- [Multi-Tenancy](multi-tenancy.md)
- [Transactions & MVCC](../query/transactions.md)
- [Auth Overview](overview.md)
