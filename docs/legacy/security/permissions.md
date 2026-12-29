# Permissioning Handbook

This handbook is the practical guide for designing RedDB permissions across
users, groups, tenants, collections, tables, documents, KV, graphs, vectors,
time-series, and queues.

Use it together with:

- [Policies](policies.md) for the JSON policy format, evaluator, simulator,
  conditions, and SQL/HTTP policy management API.
- [Permission Recipes](/guides/permissions-cookbook.md) for copyable patterns
  across tables, documents, KV, graphs, vectors, time-series, and queues.
- [Users, Groups, and Legacy Roles](rbac.md) for bootstrap, users, tokens,
  API keys, groups, and legacy coarse roles.
- [Row Level Security](rls.md) for per-row and per-entity predicates.
- [Data Model Overview](/data-models/overview.md) for the collection-first
  mental model.

## Read this first

RedDB permissioning has two jobs:

1. Decide whether a principal can run a verb on a resource.
2. Decide which individual entities inside that resource are visible or
   writable.

Those are intentionally separate:

| Need | Mechanism |
|---|---|
| "Can Alice read orders at all?" | IAM-style policy statement on `table:orders` or `collection:orders` |
| "Can Alice read only her tenant's orders?" | RLS predicate, usually `tenant_id = CURRENT_TENANT()` |
| "Can Alice read orders but not PII fields?" | Column/resource deny through `ColumnPolicyGate` |
| "Can this worker enqueue jobs but not pop them?" | Queue resource policy once queue IAM hooks are wired; today role gate + service account separation |
| "Can this service use only one IP range and expire next Friday?" | Policy `condition` block |

The design rule is:

> Use policies for coarse action/resource authorization. Use RLS for
> entity-level filtering. Use tenants to make the resource namespace explicit.

## Request lifecycle

```mermaid
flowchart TD
  C[Client request] --> I[Authenticate identity]
  I --> P[Load direct, group, and PUBLIC policies]
  P --> D{Explicit deny?}
  D -->|yes| X[Deny and audit matched sid]
  D -->|no| A{Explicit allow?}
  A -->|no| N[Default deny]
  A -->|yes| CND{Conditions pass?}
  CND -->|no| N
  CND -->|yes| COARSE[Coarse action/resource allow]
  COARSE --> RLS{Entity filtering needed?}
  RLS -->|yes| F[Apply RLS / tenant predicate]
  RLS -->|no| RUN[Run query or API call]
  F --> RUN
```

Keep the two decisions separate when designing access:

| Question | Best tool | Why |
|---|---|---|
| Can this principal call this operation on this resource at all? | IAM-style policy | Fast, auditable, simulatable, Git-friendly. |
| Which rows/documents/nodes/edges/vectors/messages are visible? | RLS / tenancy | Depends on entity content and session context. |
| Does this need a temporary or network-bound exception? | Policy condition | `expires_at`, `source_ip` and `time_window` live with the statement. |
| Does this path lack a direct IAM hook today? | Service-account split, safe view, or RLS | Keeps production behavior honest while the canonical vocabulary stays stable. |

## Current enforcement map

The policy vocabulary is intentionally broader than the first set of runtime
hooks. The simulator can evaluate any `kind:name` resource, but the runtime
only checks policies on the surfaces that have been wired.

| Surface | IAM policy checked today | RLS checked today | Fallback gate | Notes |
|---|---:|---:|---|---|
| SQL `SELECT table` | Yes, `select` on `table:<name>` plus `column:<table>.<column>` | Yes | Legacy GRANT/RBAC until first policy | Covers explicit projections and `SELECT *` expansion. |
| SQL `FROM ANY` and `SELECT … WHERE …` without `FROM` | Yes, `select` on the source name and on every collection it reads | Yes | Legacy GRANT/RBAC until first policy | Returns only the rows a direct read of each collection would return. See [Reading across collections](#reading-across-collections). |
| SQL `INSERT table` | Yes, `insert` on `table:<name>` plus target `column:<table>.<column>` | Tenancy auto-fill and RLS where applicable | Legacy GRANT/RBAC until first policy | Also covers `INSERT ... DOCUMENT/KV/NODE/EDGE/VECTOR` because those parse as inserts into a collection. `ON CONFLICT DO UPDATE` also needs what an `UPDATE` of the same columns needs, and `select` if it has `RETURNING`, even if no row conflicts. |
| SQL `UPDATE table` | Yes, `update` on `table:<name>` plus `SET` target `column:<table>.<column>` | Yes | Legacy GRANT/RBAC until first policy | Any denied target column blocks the update. Use RLS for row ownership checks. |
| SQL `DELETE table` | Yes, `delete` on `table:<name>` | Yes | Legacy GRANT/RBAC until first policy | Use RLS for row ownership checks. |
| SQL joins | Yes, `select` on `database:*` plus source table and column projection checks | Per-table RLS during execution | Legacy GRANT/RBAC until first policy | Join aliases resolve back to source tables for column denies. |
| Policy management DDL/API | Yes, `policy:*` actions on `policy:<id>` | No | Admin role before IAM is enabled | Includes create, drop, attach, detach, simulate. |
| `GRANT/REVOKE` compatibility | Translates user/PUBLIC grants to synthetic IAM policies | No | Admin role | `GRANT TO GROUP` legacy syntax is still rejected; use policy groups. |
| SQL DDL (`CREATE TABLE`, `CREATE QUEUE`, indexes, etc.) | Not yet | No | Role gate | Use service accounts and deployment controls for DDL today. |
| Document JSON-path `SELECT` | Yes, `select` on `table:<collection>` plus `column:<collection>.<json-column>.<path>` | Yes | Legacy GRANT/RBAC until first policy | Covers nested path, base JSON column, and wildcard document projections. |
| SQL graph commands (`MATCH`, graph analytics) | `MATCH ... RETURN` property projection checks `table:graph` and `column:graph.<property>`; graph analytics remain role-gated | RLS for graph entity policies where the query path applies them | Role gate | Use RLS on `NODES`/`EDGES` plus separate service accounts. |
| SQL vector search | `VECTOR SEARCH` result `content` checks `table:<collection>` and `column:<collection>.content`; vector-specific resource verbs are not yet direct IAM hooks | RLS on vector entities where the search path applies it | Role gate | Use RLS on `VECTORS OF <collection>` for tenant/metadata filtering. |
| Timeseries `SELECT` | Yes, `select` on `table:<name>` plus projected fields such as `column:metrics.tags` | Yes | Legacy GRANT/RBAC until first policy | Column denies apply to timeseries result fields. |
| SQL queue commands | Not yet as queue-specific IAM resources | RLS on messages where the command path applies it | Role gate | Use dedicated worker accounts. |
| Direct HTTP collection endpoints | Yes, the action on `collection:<name>`; for `select`, `insert`, `update` and `delete` a right on `table:<name>`, such as a `GRANT`, counts too | Not consistently | HTTP bearer role gate | GET/HEAD/OPTIONS, `/query`, `/query/explain` and searches need the role `read`; other methods need `write`. |
| `/admin/*` and `/metrics` | Admin token first, then policy handlers where applicable | No | `RED_ADMIN_TOKEN` | If `RED_ADMIN_TOKEN` is set, it bypasses user auth for operator continuity. |

When this table says "not yet", still use the canonical resource names below
in policies, tests, and simulation. That keeps policy documents stable while
the missing hooks are wired.

Use the status words consistently:

| Status | Meaning |
|---|---|
| Runtime-enforced | A live SQL/API path calls the IAM evaluator today. |
| RLS-enforced | Entity-level visibility is controlled by row/entity predicates. |
| Simulator/audit vocabulary | The resource name is valid and stable, but the live path may not check it yet. |
| Role-gated today | The path still relies on legacy role/admin gates or operational controls. |

### Reading across collections

`FROM ANY` (also `ALL`, `ENTITY`, `UNIVERSAL`, `MIXED`) and `SELECT … WHERE …`
without a `FROM` read every collection the caller may read:

- A collection that the caller could not read with `SELECT * FROM <collection>`
  is left out. The statement does not fail because of it.
- Row policies and `TENANT BY` apply to each row, and `MASKED` columns stay
  masked.
- When a policy denies a named column of a collection, such as
  `column:orders.ssn`, the whole collection is left out. When the denial uses a
  wildcard for the collection, such as `column:*.ssn`, only the rows that have
  that field are left out.
- An entry of a CONFIG collection is left out when a policy denies
  `config:read` on it.
- Vault collections are never included.
- While authentication is enabled, a materialized view cannot be created from,
  or refreshed from, this source: its stored rows would be shared by callers
  with different rights. Name the collections instead.

### Reading a CONFIG collection as a table

`GET CONFIG`, `LIST CONFIG` and `HISTORY CONFIG` apply `config:read` to each
entry. Any other read of a CONFIG collection, such as
`SELECT * FROM <collection>`, a subquery, or the row and scan APIs, is refused
when a policy denies `config:read` on at least one of its entries. Use
`LIST CONFIG <collection>` to get the permitted ones.

## Permission layers

Evaluation is easier to reason about if you keep the layers distinct.

| Layer | Purpose | Example |
|---|---|---|
| Authentication | Prove who the caller is | API key, session token, SCRAM |
| Principal | The user/service account identity | `alice`, `svc_ingest`, `tenant/acme/alice` |
| Group | Shared policy attachment target | `analysts`, `tenant_admins`, `ingest_workers` |
| Legacy role | Coarse compatibility fallback | `read`, `write`, `admin` |
| IAM policy | Explicit allow/deny on action/resource | allow `select` on `table:orders` |
| Conditions | Context gates attached to a statement | `source_ip`, `expires_at`, `time_window` |
| RLS | Entity-level predicate | `tenant_id = CURRENT_TENANT()` |
| Tenancy | Namespace and auto-RLS | `SET TENANT 'acme'`, `TENANT BY (tenant_id)` |

The most common production shape is:

```text
service account -> group -> policies -> collection/table access -> RLS tenant filter
```

## Principals and groups

### Users

Users are identities. Prefer one user per human and one service account per
automation workload.

Recommended naming:

| Kind | Pattern | Example |
|---|---|---|
| Human | `<name>` | `alice` |
| Tenant human | tenant-scoped user | `acme/alice` in audit output |
| Service account | `svc_<purpose>` | `svc_ingest`, `svc_billing_api` |
| Break-glass | `breakglass_<ticket>` or policy id | `breakglass_incident_7421` |

Create users through the auth surface, then attach policies:

```bash
curl -sX POST http://127.0.0.1:5000/auth/users \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"username":"svc_ingest","password":"...","role":"write"}'

curl -sX PUT http://127.0.0.1:5000/admin/users/svc_ingest/policies/ingest-orders \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

### Groups

Groups are policy attachment sets, not login identities.

```sql
ATTACH POLICY 'analyst' TO GROUP analysts;
ALTER USER alice ADD GROUP analysts;
ALTER USER alice DROP GROUP analysts;
```

HTTP equivalent:

```http
PUT    /admin/groups/analysts/policies/analyst
DELETE /admin/groups/analysts/policies/analyst
PUT    /admin/users/alice/groups/analysts
DELETE /admin/users/alice/groups/analysts
```

Recommended group design:

| Group | Purpose |
|---|---|
| `readers` | Generic read-only access to low-risk collections |
| `analysts` | Read analytical tables and vectors, no writes |
| `ingest_workers` | Insert-only data ingestion |
| `queue_workers` | Queue processing service accounts |
| `<tenant>_admins`, one for each tenant | Rows of their own tenant, and tables with the tenant's prefix |
| `policy_admins` | Can manage policy documents, not necessarily data |

### PUBLIC

`GRANT ... TO PUBLIC` is supported for compatibility. Internally RedDB
translates it to a synthetic IAM policy attached to an implicit public policy
group that every principal belongs to.

Use PUBLIC sparingly. It is better for bootstrap/demo data than production
authorization.

```sql
GRANT SELECT ON TABLE product_catalog TO PUBLIC;
REVOKE SELECT ON TABLE product_catalog FROM PUBLIC;
```

### GRANT by a tenant administrator

A platform administrator can grant any privilege to any user. A user with the
`admin` role that belongs to a tenant has these limits:

- The recipient must be a user of the same tenant, written `<tenant>.<user>`,
  or `PUBLIC`, which then means the users of that tenant.
- The administrator can only grant privileges it holds. An allow with
  `expires_at`, `valid_from`, `time_window`, `source_ip` or `mfa` does not
  count, because the grant itself has no condition.
- A deny that could touch the same object blocks the grant. `GRANT ALL` is
  blocked by any such deny, whatever its action: name the privileges instead.
- `REVOKE ... FROM PUBLIC` removes only the grants made for that tenant.

Grants issued before these limits existed stay in effect. Review the
`_grant_*` policies attached to tenant users and revoke the ones a platform
administrator did not intend.

### GRANT with a column list

A column list is only supported for `UNMASK`, as in
`GRANT UNMASK (email) ON TABLE customers TO support`. With any other privilege
the statement is refused. To open part of a table, grant the table and deny the
other columns with a policy on `column:<table>.<column>`.

Versions that accepted the list for other privileges ignored it and granted the
whole table. Review those grants and revoke the ones that open too much.

### Masks on graphs, vectors and time series

A mask works on the fields of these models too. Declare the field with
`ALTER TABLE net ADD COLUMN email TEXT MASKED WITH EMAIL`. For a graph it then
applies to nodes and edges, in `SELECT`, `MATCH` and the `GRAPH` commands. For
a time series, a mask on the name of a tag hides that tag, also inside `tags`. A
condition such as `WHERE m.email = '...'` compares with the masked value, so it
finds nothing for a user without `UNMASK`.

**The commands of key-value collections and queues don't apply masks yet.**
`KV GET` and `QUEUE PEEK` show the stored value to every user who may run them,
also when `SELECT` on the same collection shows the mask. Don't let a user run
these commands on a collection with values that they must not see.

### Masked columns in writes

A user without `UNMASK` can write to a table with a `MASKED` column, and can
set that column. A statement that would show its stored value is refused:

- one that copies it to another column, as in `SET note = email`
- one that chooses its rows by it: in the `WHERE` of `UPDATE`, `DELETE` or
  `ON CONFLICT DO UPDATE`, in the `ON` of `MERGE`, or in `ORDER BY`. The number
  of changed rows would tell whether a guess is right.

An application that runs `UPDATE users SET active = false WHERE email = '...'`
with a masked `email` needs the right to read it:
`GRANT UNMASK (email) ON TABLE users TO app`. Selecting the row by another
column, such as `id`, needs no such right. In a document, name the field:
`body.id` works, but `body` and a function of `body` count as every field.

If a masked column is `UNIQUE`, an `INSERT` that fails because of it still tells
that the value exists.

### The first GRANT on a server

Until a server has its first grant or access policy, most rights come from the
role of each user, and the roles `read`, `write` and `admin` can read every column.
The first grant or policy ends that: from then on, also after you delete the last
policy, users can only do what a grant or a policy allows. `UNMASK` is the
exception, because it opens no object. It never changes the rights of others.

The administrator can lose rights too. An administrator has no policy if you
created it with `POST /auth/bootstrap`, or with `REDDB_USERNAME` and
`REDDB_PASSWORD` but without the preset `production`. In v1.62.23:

- A first access policy locks it out, for example with
  `CREATE POLICY '<id>' AS '...'` or `PUT /admin/policies/<id>`. It can't even attach
  that policy. A row policy (`CREATE POLICY ... ON ... USING ...`) doesn't do this.
- A first `GRANT ALL ON DATABASE main TO root` leaves it only the rights on rows.
  It can no longer create tables or use `JOIN`, `KV PUT`, `QUEUE PUSH` or
  `SET CONFIG`.

Is your administrator already locked out? Don't delete the database. The next
release notes will have the steps to get back in.

If you plan to use grants or policies on a new server, start it with
[the preset `production`](../deployment/first-boot.md#bootstrap-presets). It gives
the administrator a policy that allows everything.

Before you give the first grant for anything else, list what every user needs
and grant all of it in one go:

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON DATABASE main TO app, worker;
GRANT SELECT ON DATABASE main TO reports;
```

These grants cover reading each collection and changing the rows of tables. They
don't cover a [`JOIN`](#allow-a-join), adding documents, vectors or time-series
points, `KV PUT`, queue commands, or commands such as `CREATE TABLE` and
`SET CONFIG`. A user that runs those needs an access policy too. For writes, its
resource is `collection:<name>`, and `queue:<name>` for a queue.

### Allow a JOIN

Once a server uses grants or policies, a `SELECT` with a `JOIN`, or from a view
that contains one, needs `select` on `database:*`. No `GRANT` gives this right,
not even `GRANT ALL ON DATABASE`, and without it the user gets `403`. Allow it
with a policy:

```sql
CREATE POLICY 'joins' AS '{
  "id": "joins",
  "version": 1,
  "statements": [
    { "effect": "allow", "actions": ["select"], "resources": ["database:*"] }
  ]
}';
ATTACH POLICY 'joins' TO USER app;
```

This policy opens no table. The user still needs the right to read every table in
the `JOIN`. We tested this in v1.62.23 with a table that the user had no right to
read and with one that a policy denied: `INNER`, `LEFT`, `RIGHT`, `FULL` and
`CROSS` joins, views and rankings all refused it.

The policy also lets the user run `ASK`, which sends requests to your AI provider.

## Resource naming

Resources use the shape:

```text
kind:name
```

The kernel accepts any non-empty `kind:name` pair. The names below are the
canonical vocabulary RedDB docs, tests, policy simulator calls, and future
runtime hooks should use.

### Database, schema, table, column

| Resource | Meaning | Example |
|---|---|---|
| `database:*` | Whole database instance | `database:*` |
| `schema:<schema>.*` | Every object in a schema | `schema:billing.*` |
| `table:<table>` | Table or table-like collection | `table:orders` |
| `table:<schema>.<table>` | Schema-qualified table | `table:billing.invoices` |
| `<kind>:tenant/<tenant>/<name>` | Explicit tenant-qualified resource | `table:tenant/acme/orders` |
| `column:<table>.<column>` | Column in a table | `column:users.email` |
| `column:<schema>.<table>.<column>` | Schema-qualified column | `column:billing.invoices.total` |
| `column:<table>.<json-column>.<path>` | Document JSON path | `column:docs.body.ssn` |

Table resources are the coarse prerequisite for data access. Column resources
are enforced by the `ColumnPolicyGate` for resolved projections and write
targets: table allow is required, explicit column deny wins, and column
default-deny inherits the table allow. See
[Column Enforcement Coverage](column-enforcement-coverage.md) for the complete
runtime matrix.

### Collection umbrella

Collections are the logical containers behind most models.

| Resource | Meaning | Example |
|---|---|---|
| `collection:<name>` | All entities in one collection | `collection:orders` |
| `collection:<prefix>*` | Collection family | `collection:tenant_acme_*` |
| `collection:*` | Every collection | `collection:*` |

Use `collection:<name>` for model-agnostic policies and simulation. Use a
more specific resource kind when the permission is tied to a model-specific
operation.

### Documents

Documents are user-facing JSON records in a collection.

| Resource | Meaning | Example |
|---|---|---|
| `document:<collection>/*` | Every document in a collection | `document:logs/*` |
| `document:<collection>/<id>` | One document entity | `document:logs/123` |
| `document-field:<collection>.<path>` | JSON path or generated field | `document-field:profiles.ssn` |

Use RLS when the rule depends on document content:

```sql
CREATE POLICY own_docs ON docs
  USING (body.owner_id = CURRENT_USER());

ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
```

A mask covers one top-level field of a document. It doesn't cover a field with the same
name inside an object, such as `deep.email`. To protect that field, mask the whole object
(`deep`), or deny the column `column:docs.deep.email`.

Mask the whole object:

```sql
ALTER TABLE docs ADD COLUMN deep TEXT MASKED WITH REDACT;
```

Users without `UNMASK` then can't read or filter the other fields of `deep` either. Searches
such as `SEARCH CONTEXT` leave out a collection with a mask, for administrators too.

Or deny the column, with this statement in the policy of the user:

```json
{ "effect": "deny", "actions": ["select"], "resources": ["column:docs.deep.email"] }
```

`SELECT *` and `SELECT deep` are then refused for this user. The other fields can still be
read by name, such as `SELECT deep.city FROM docs`.

### Key-value

To limit a whole key/value collection, write the rule for `table:<collection>`. To allow
access, name `table:<collection>` and `collection:<collection>` in the same rule. To limit
single keys, use a row policy on the column `key`.

| Rule | Example |
|---|---|
| A whole collection | `table:config` together with `collection:config` |
| Single keys | `CREATE POLICY app1_keys ON config USING (key LIKE 'app1/%')`, then `ALTER TABLE config ENABLE ROW LEVEL SECURITY` |

Action mapping:

| KV operation | Policy action |
|---|---|
| get/list | `select` |
| put | `insert` and `update`, also for a new key: the answer does not tell whether the key exists |
| put with `IF NOT EXISTS` | `insert` |
| `KV INCR`, `KV CAS` | `insert` and `update` |
| delete key | `delete` |

See the [recipe for one prefix](../guides/permissions-cookbook.md#5-key-value-writer-for-one-prefix)
for a complete example.

### Graphs

Graphs have nodes and edges inside a collection.

| Resource | Meaning | Example |
|---|---|---|
| `graph:<collection>` | Whole graph collection | `graph:social` |
| `node:<collection>/*` | Every node in a graph | `node:social/*` |
| `node:<collection>/<label>` | Nodes by label | `node:social/user` |
| `node:<collection>/<label>/<id>` | One node | `node:social/user/42` |
| `edge:<collection>/*` | Every edge in a graph | `edge:social/*` |
| `edge:<collection>/<type>` | Edges by relationship type | `edge:social/follows` |
| `path:<collection>/*` | Path/traversal result | `path:social/*` |
| `graph-analytics:<collection>/<algorithm>` | Analytics command | `graph-analytics:social/pagerank` |

Recommended graph model:

- Use IAM/RBAC to decide whether the principal may run graph commands.
- Use one RLS policy `ON <collection>` for ownership, tenant and visibility.
  It covers the nodes and the edges. Name a property directly, such as
  `tenant`: with `properties.tenant`, `SELECT` returns no rows.
- Use separate service accounts for graph analytics if analytics can reveal
  structure from otherwise hidden edges.

Example RLS:

```sql
-- covers the nodes and the edges
CREATE POLICY visible_graph ON social
  USING (
    tenant = CURRENT_TENANT()
    OR visibility = 'public'
  );

ALTER TABLE social ENABLE ROW LEVEL SECURITY;
```

### Vectors and embeddings

Vectors live in collections and often carry metadata used for authorization.

| Resource | Meaning | Example |
|---|---|---|
| `vector:<collection>/*` | Every vector in a collection | `vector:docs/*` |
| `vector:<collection>/<id>` | One vector entity | `vector:docs/982` |
| `vector-index:<collection>/<index>` | Native vector index | `vector-index:docs/hnsw` |
| `embedding:<collection>/*` | Semantic embedding family | `embedding:docs/*` |

Action mapping:

| Vector operation | Policy action |
|---|---|
| search/read vector | `select` |
| insert embedding | `insert` |
| refresh/rebuild vector index | `alter` or DDL role gate today |
| delete embedding | `delete` |

Use RLS on vector metadata for tenant isolation:

```sql
CREATE POLICY tenant_vectors ON docs
  USING (metadata.tenant = CURRENT_TENANT());

ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
```

### Time-series

Time-series collections store native points and optional retention/downsample
metadata.

| Resource | Meaning | Example |
|---|---|---|
| `timeseries:<name>` | Series/collection | `timeseries:cpu_metrics` |
| `point:<series>/*` | Every point in a series | `point:cpu_metrics/*` |
| `point:<series>/<timestamp>` | Point or time bucket | `point:cpu_metrics/2026-04-26T10:00:00Z` |
| `retention:<series>` | Retention policy | `retention:cpu_metrics` |
| `downsample:<series>/<policy>` | Downsample policy | `downsample:cpu_metrics/1h_avg` |

Action mapping:

| Time-series operation | Policy action |
|---|---|
| query points | `select` |
| ingest points | `insert` |
| backfill/rewrite points | `update` |
| delete/drop old points | `delete` |
| retention/downsample DDL | `alter` or DDL role gate today |

RLS example:

```sql
CREATE POLICY host_points ON cpu_metrics
  USING (tags.tenant = CURRENT_TENANT());

ALTER TABLE cpu_metrics ENABLE ROW LEVEL SECURITY;
```

### Queues and messages

Queues represent work distribution, so model permissions around the lifecycle
of a message.

| Resource | Meaning | Example |
|---|---|---|
| `queue:<name>` | Queue object | `queue:jobs` |
| `message:<queue>/*` | Every message in a queue | `message:jobs/*` |
| `message:<queue>/<id>` | One message | `message:jobs/123` |
| `consumer-group:<queue>/<group>` | Consumer group | `consumer-group:jobs/email_workers` |
| `dlq:<queue>` | Dead-letter queue | `dlq:jobs` |

Action mapping:

| Queue operation | Policy action |
|---|---|
| inspect queue/read messages | `select` |
| enqueue | `insert` |
| ack/nack/retry/dead-letter mutation | `update` |
| purge/delete message | `delete` |
| create/drop/alter queue | `create`, `drop`, `alter` or DDL role gate today |

Use separate accounts for producers and workers:

```text
svc_job_producer -> insert on queue:jobs
svc_job_worker   -> select/update on queue:jobs and message:jobs/*
svc_job_admin    -> delete/alter on queue:jobs
```

### Indexes, views, functions, and admin resources

| Resource | Meaning | Example |
|---|---|---|
| `index:<collection>/<index>` | Physical or declared index | `index:orders/idx_orders_customer` |
| `view:<name>` | View or materialized view | `view:customer_summary` |
| `function:<name>` | Scalar/stored function | `function:hash_pwd` |
| `policy:<id>` | Policy document | `policy:analyst` |
| `user:<username>` | Platform user lifecycle target | `user:cloud-admin` |
| `user:tenant/<tenant>/<username>` | Tenant user lifecycle target | `user:tenant/acme/alice` |
| `admin:<surface>` | Admin surface | `admin:audit` |
| `lease:<name>` | Replication/lease control | `lease:primary` |

Policy management actions are wired today:

```json
{
  "version": 1,
  "id": "policy-admin",
  "statements": [
    {
      "sid": "manage-policies",
      "effect": "allow",
      "actions": ["policy:*"],
      "resources": ["policy:*"]
    }
  ]
}
```

Policies and groups are managed by an administrator of the server.

User lifecycle actions are also wired today. Protect platform-owned accounts
with explicit Deny statements instead of relying on ownership flags:

```json
{
  "version": 1,
  "id": "cloud-admin-protection",
  "statements": [
    {
      "sid": "protect-cloud-admin",
      "effect": "deny",
      "actions": [
        "user:delete",
        "user:disable",
        "user:password:change",
        "user:role:update"
      ],
      "resources": ["user:cloud-admin"]
    }
  ]
}
```

## Action vocabulary by model

The policy validator has a compact action list. RedDB maps model-specific
verbs onto these generic actions:

| Model | Read action | Create/append action | Mutate action | Remove action | Admin/DDL action |
|---|---|---|---|---|---|
| Tables | `select` | `insert` | `update` | `delete` / `truncate` | `create`, `alter`, `drop` |
| Documents | `select` | `insert` | `update` | `delete` | `create`, `alter`, `drop` on collection/table |
| KV | `select` | `insert` | `update` | `delete` | `alter` on collection |
| Graph nodes | `select` | `insert` | `update` | `delete` | `alter` on graph/collection |
| Graph edges | `select` | `insert` | `update` | `delete` | `alter` on graph/collection |
| Vector embeddings | `select` | `insert` | `update` | `delete` | `alter` on index |
| Time-series points | `select` | `insert` | `update` for backfill | `delete` | `alter` on retention/downsample |
| Queues | `select` | `insert` enqueue | `update` ack/nack/retry | `delete` purge | `create`, `alter`, `drop` |
| Policies | n/a | `policy:put` | `policy:attach` / `policy:detach` | `policy:drop` | `policy:*` |
| Users | n/a | `user:create` | `user:update`, `user:disable`, `user:password:change`, `user:role:update` | `user:delete` | `user:*` |
| Admin | `admin:audit-read` | n/a | `admin:reload`, `admin:lease-promote` | n/a | `admin:*` |

Do not create new verbs in policy JSON unless the validator knows them. Use
resource kinds to express model detail, not custom actions like `kv:get` or
`queue:ack`.

KV action review (#252): normal KV verbs intentionally stay on the generic
action vocabulary. `KV GET` is `select` on `table:<collection>`, `KV PUT` is
`insert` and `update` (only `insert` with `IF NOT EXISTS`), `KV DELETE` is
`delete`, and counter/CAS mutations use `insert` and `update`. The only KV-specific action in the live policy contract is
`kv:invalidate`, because tag invalidation is a model-specific bulk operation
that is neither a normal row delete nor a table-wide truncate.

## Recommended policy patterns

### 1. Read one table

```json
{
  "version": 1,
  "id": "orders-read",
  "statements": [
    {
      "sid": "read-orders",
      "effect": "allow",
      "actions": ["select"],
      "resources": ["table:orders"]
    }
  ]
}
```

Attach:

```sql
ATTACH POLICY 'orders-read' TO GROUP analysts;
ALTER USER alice ADD GROUP analysts;
```

### 2. Read a schema, write one table

```json
{
  "version": 1,
  "id": "billing-operator",
  "statements": [
    {
      "sid": "read-billing",
      "effect": "allow",
      "actions": ["select"],
      "resources": ["table:billing.*"]
    },
    {
      "sid": "write-invoices",
      "effect": "allow",
      "actions": ["insert", "update"],
      "resources": ["table:billing.invoices"]
    }
  ]
}
```

### 3. Ingest-only service account

```json
{
  "version": 1,
  "id": "events-ingest",
  "statements": [
    {
      "sid": "append-events",
      "effect": "allow",
      "actions": ["insert"],
      "resources": ["table:events"]
    }
  ]
}
```

This account cannot read the data it writes unless you add `select`.

### 4. Tenant-matched admin

Use [Recipe 2 of the policy page](policies.md#recipe-2--tenant-admin-no-cross-tenant). It names the allowed actions, the shared
tables and the tenant's own tables, with one policy and one group for each tenant.

Pair with declarative tenancy:

```sql
CREATE TABLE orders (
  id INT,
  tenant_id TEXT,
  total DECIMAL
) TENANT BY (tenant_id);

SET TENANT 'acme';
```

### 5. KV config reader

Canonical policy shape:

```json
{
  "version": 1,
  "id": "config-reader",
  "statements": [
    {
      "sid": "read-config-kv",
      "effect": "allow",
      "actions": ["select"],
      "resources": ["table:config", "collection:config"]
    }
  ]
}
```

Name both resources: `table:config` covers SQL, and `collection:config` covers
`/collections/config/kvs/<key>`.

### 6. KV writer for one prefix

```json
{
  "version": 1,
  "id": "session-cache-writer",
  "statements": [
    {
      "sid": "write-sessions",
      "effect": "allow",
      "actions": ["insert", "update", "delete"],
      "resources": ["table:sessions", "collection:sessions"]
    },
    {
      "sid": "no-global-config",
      "effect": "deny",
      "actions": ["*"],
      "resources": ["table:config"]
    }
  ]
}
```

This rule covers the whole collection. To limit the user to one prefix, add a row policy:

```sql
CREATE POLICY session_keys ON sessions USING (key LIKE 'session:%');
ALTER TABLE sessions ENABLE ROW LEVEL SECURITY;
```

### 7. Document collection with owner RLS

```json
{
  "version": 1,
  "id": "docs-app",
  "statements": [
    {
      "sid": "docs-crud",
      "effect": "allow",
      "actions": ["select", "insert", "update", "delete"],
      "resources": ["document:docs/*", "table:docs"]
    }
  ]
}
```

```sql
CREATE POLICY own_docs ON docs
  USING (body.owner_id = CURRENT_USER());

ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
```

### 8. Graph social reader

```json
{
  "version": 1,
  "id": "social-graph-reader",
  "statements": [
    {
      "sid": "read-social-graph",
      "effect": "allow",
      "actions": ["select"],
      "resources": [
        "graph:social",
        "node:social/*",
        "edge:social/*",
        "table:social"
      ]
    }
  ]
}
```

```sql
-- covers the nodes and the edges
CREATE POLICY visible_graph ON social
  USING (visibility = 'public'
         OR owner_id = CURRENT_USER());

ALTER TABLE social ENABLE ROW LEVEL SECURITY;
```

### 9. Graph analytics service account

Analytics can reveal hidden structure, so isolate it from ordinary readers.

```json
{
  "version": 1,
  "id": "graph-analytics",
  "statements": [
    {
      "sid": "pagerank-social",
      "effect": "allow",
      "actions": ["select"],
      "resources": [
        "graph:social",
        "graph-analytics:social/pagerank",
        "node:social/*",
        "edge:social/*"
      ]
    },
    {
      "sid": "office-hours-only",
      "effect": "deny",
      "actions": ["select"],
      "resources": ["graph-analytics:social/*"],
      "condition": {
        "time_window": { "from": "17:00", "to": "09:00", "tz": "UTC" }
      }
    }
  ]
}
```

For now, treat this as canonical policy vocabulary plus service-account
documentation; graph-specific runtime hooks should use these names when wired.

### 10. Vector RAG reader with metadata RLS

```json
{
  "version": 1,
  "id": "rag-reader",
  "statements": [
    {
      "sid": "read-doc-vectors",
      "effect": "allow",
      "actions": ["select"],
      "resources": ["vector:docs/*", "embedding:docs/*", "table:docs"]
    }
  ]
}
```

```sql
CREATE POLICY tenant_vecs ON docs
  USING (metadata.tenant = CURRENT_TENANT());

ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
```

### 11. Vector ingestion service

```json
{
  "version": 1,
  "id": "embedding-writer",
  "statements": [
    {
      "sid": "write-embeddings",
      "effect": "allow",
      "actions": ["insert", "update"],
      "resources": ["vector:docs/*", "embedding:docs/*", "table:docs"]
    }
  ]
}
```

Do not give this account `select` unless it must read back embeddings.

### 12. Time-series writer and reader

Writer:

```json
{
  "version": 1,
  "id": "metrics-writer",
  "statements": [
    {
      "sid": "insert-metrics",
      "effect": "allow",
      "actions": ["insert"],
      "resources": ["timeseries:cpu_metrics", "point:cpu_metrics/*", "table:cpu_metrics"]
    }
  ]
}
```

Reader:

```json
{
  "version": 1,
  "id": "metrics-reader",
  "statements": [
    {
      "sid": "read-metrics",
      "effect": "allow",
      "actions": ["select"],
      "resources": ["timeseries:cpu_metrics", "point:cpu_metrics/*", "table:cpu_metrics"]
    }
  ]
}
```

Tenant/host filter:

```sql
CREATE POLICY tenant_metrics ON cpu_metrics
  USING (tags.tenant = CURRENT_TENANT());

ALTER TABLE cpu_metrics ENABLE ROW LEVEL SECURITY;
```

### 13. Queue producer and worker

Producer:

```json
{
  "version": 1,
  "id": "job-producer",
  "statements": [
    {
      "sid": "enqueue-jobs",
      "effect": "allow",
      "actions": ["insert"],
      "resources": ["queue:jobs", "message:jobs/*", "table:jobs"]
    }
  ]
}
```

Worker:

```json
{
  "version": 1,
  "id": "job-worker",
  "statements": [
    {
      "sid": "read-and-ack-jobs",
      "effect": "allow",
      "actions": ["select", "update"],
      "resources": [
        "queue:jobs",
        "message:jobs/*",
        "consumer-group:jobs/email_workers"
      ]
    }
  ]
}
```

### 14. Policy administrator

```json
{
  "version": 1,
  "id": "policy-admin",
  "statements": [
    {
      "sid": "manage-authz",
      "effect": "allow",
      "actions": ["policy:*"],
      "resources": ["policy:*"]
    }
  ]
}
```

This is not the same as data admin. A policy admin can manage policy
documents and attachments. Give data access separately.
Policies and groups are managed by an administrator of the server.

### 15. Break-glass access

```json
{
  "version": 1,
  "id": "break-glass-2026-04-26-incident-7421",
  "statements": [
    {
      "sid": "temporary-admin",
      "effect": "allow",
      "actions": ["*"],
      "resources": ["*"],
      "condition": {
        "expires_at": "2026-04-26T18:00:00Z",
        "source_ip": ["10.0.0.0/8"]
      }
    }
  ]
}
```

Attach to a single human user, never to a broad group. Include the incident
or ticket id in the policy id and `sid`.

## RLS recipes by model

RLS is where RedDB becomes precise. Policies answer "can this principal touch
the resource"; RLS answers "which entities inside it".

| Model | RLS target | Typical predicate field |
|---|---|---|
| Table rows | `ON TABLE table_name` or default `ON table_name` | `tenant_id`, `owner_id`, `status` |
| Documents | `ON collection` | `body.tenant`, `body.owner_id` |
| KV | Treat as table/document shape | `key`, `value.tenant`, generated columns |
| Graph nodes and edges | `ON collection` | `tenant`, `visibility` |
| Vectors | `ON collection` | `metadata.tenant`, `metadata.source` |
| Queue messages | `ON queue` | `payload.tenant`, `payload.owner_id` |
| Time-series points | `ON series` | `tags.tenant`, `tags.host` |

A predicate with `<>`, `NOT` or `NOT IN` can also show entities whose field is
`NULL` or missing. See [Hide some values](rls.md#hide-some-values).

### Tenant isolation everywhere

```sql
CREATE POLICY tenant_rows ON orders
  USING (tenant_id = CURRENT_TENANT());

CREATE POLICY tenant_docs ON docs
  USING (body.tenant = CURRENT_TENANT());

-- a graph: covers the nodes and the edges
CREATE POLICY tenant_graph ON social
  USING (tenant = CURRENT_TENANT());

CREATE POLICY tenant_vectors ON embeddings
  USING (metadata.tenant = CURRENT_TENANT());

CREATE POLICY tenant_jobs ON jobs
  USING (payload.tenant = CURRENT_TENANT());

CREATE POLICY tenant_points ON metrics
  USING (tags.tenant = CURRENT_TENANT());
```

Enable RLS on each affected collection:

```sql
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
ALTER TABLE social ENABLE ROW LEVEL SECURITY;
ALTER TABLE embeddings ENABLE ROW LEVEL SECURITY;
ALTER TABLE jobs ENABLE ROW LEVEL SECURITY;
ALTER TABLE metrics ENABLE ROW LEVEL SECURITY;
```

## How to simulate decisions

Use the simulator for every policy before attaching it:

```sql
SIMULATE alice ACTION select ON table:orders;
SIMULATE alice ACTION insert ON table:orders;
SIMULATE alice ACTION select ON 'table:config';
SIMULATE alice ACTION select ON 'node:social/user';
SIMULATE alice ACTION select ON 'vector:docs/123';
SIMULATE alice ACTION update ON 'message:jobs/abc';
```

HTTP:

```http
POST /admin/policies/simulate
```

```json
{
  "principal": "alice",
  "action": "select",
  "resource": { "kind": "table", "name": "orders" },
  "ctx": {
    "source_ip": "10.0.0.5",
    "current_tenant": "acme"
  }
}
```

Simulator output tells you:

- whether the request is allowed
- which policy matched
- which `sid` matched
- whether deny/default-deny/admin-bypass decided the result

## Design checklist

Before shipping a permission set, answer these:

1. Which principal is this for: human, service account, tenant admin, or
   break-glass?
2. Should access be direct user attachment or group attachment?
3. What is the narrowest resource kind that names the data?
4. Is the operation coarse enough for IAM, or does it need RLS?
5. Does this policy need `expires_at`, `source_ip` or `time_window`?
6. What happens after the first policy is created and the cluster becomes
   deny-by-default?
7. Have you simulated allow, explicit deny, and default deny cases?
8. Does the HTTP path you are using enforce policy today, or only role gate?
9. Are direct collection endpoints and SQL endpoints aligned for this use
   case?
10. Are wildcard statements paired with explicit deny or strong conditions?

## Anti-patterns

Avoid these unless you have a documented reason:

| Anti-pattern | Better |
|---|---|
| Attach a broad policy directly to many users | Attach to a group |
| Use `actions:["*"], resources:["*"]` without conditions | Scope resource, add `expires_at`/`source_ip` |
| Put tenant ids only in collection names | Use `SET TENANT` and RLS too |
| Rely on PUBLIC in production | Use a group with explicit membership |
| Reuse one service account for read and write paths | Split `svc_ingest`, `svc_reader`, `svc_worker` |
| Use column denies as row/entity predicates | Use RLS for row, document, node, edge, vector, point, or message filtering |
| Give graph analytics to every graph reader | Use a separate analytics account |
| Give queue producers `select/update` | Producers usually need only `insert` |

## Migration from legacy roles and GRANT

Migration order:

1. Inventory users and API keys.
2. Create named policies for real use cases.
3. Attach policies to groups.
4. Add users to groups.
5. Convert `GRANT`-generated `_grant_*` policies into named policies.
6. Simulate common and denied actions.
7. Remove broad direct user attachments.

Legacy `GRANT` is still useful as a bridge:

```sql
GRANT SELECT ON TABLE orders TO alice;
GRANT SELECT ON TABLE product_catalog TO PUBLIC;
REVOKE SELECT ON TABLE orders FROM alice;
```

But named policies are better for production because they are stable,
reviewable, and group-friendly.

## See also

- [Policies](policies.md)
- [Permission Recipes](/guides/permissions-cookbook.md)
- [Users, Groups, and Legacy Roles](rbac.md)
- [Row Level Security](rls.md)
- [Multi-Tenancy](multi-tenancy.md)
- [Tables & Rows](/data-models/tables.md)
- [Documents](/data-models/documents.md)
- [Key-Value](/data-models/key-value.md)
- [Graphs](/data-models/graphs.md)
- [Vectors & Embeddings](/data-models/vectors.md)
- [Time-Series](/data-models/timeseries.md)
- [Queues & Deques](/data-models/queues.md)
