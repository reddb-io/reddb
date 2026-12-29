# Column Enforcement Coverage

Final state after #265-#269.

Column policy enforcement uses the shared `ColumnPolicyGate`. Table or
collection access is still the coarse prerequisite: a column allow does not
replace a missing table allow. Once the coarse action/resource check allows the
operation, explicit column denies win for the projected or written fields.

## Runtime coverage

| Surface | Status | Resource examples | Notes |
|---|---|---|---|
| Relational `SELECT` projection | Complete | `table:users`, `column:users.email` | Covers explicit projections, `SELECT *` expansion, schema-qualified tables, table aliases, and join output fields. |
| Relational joins | Complete | `database:*`, `table:users`, `table:orders`, `column:users.email` | The existing join privilege still uses `database:*`; projected fields are resolved back to their source table before column checks. |
| `INSERT` target columns | Complete | `table:orders`, `column:orders.secret` | Covers explicit target lists, multi-row inserts, and implicit tenant auto-fill targets. Omitted denied columns do not block the insert. |
| `UPDATE SET` target columns | Complete | `table:accounts`, `column:accounts.secret` | Any denied target blocks the whole update, including multi-column updates. Tenant-qualified policy context is honored. |
| Document JSON-path projection | Complete | `column:docs.body.secret`, `column:docs.body.nested.secret`, `column:docs.*` | Covers nested path projection, base document column projection, and wildcard document projection. |
| Vector search result content | Complete | `table:embeddings`, `column:embeddings.content` | Applies to SQL `VECTOR SEARCH` result `content` projection. |
| Timeseries `SELECT` fields | Complete | `table:metrics`, `column:metrics.tags` | Applies to projected timeseries fields such as `tags`. |
| Graph `MATCH` properties | Complete | `table:graph`, `column:graph.secret`, `column:social.secret` | `column:graph.<property>` covers every graph, `column:<graph>.<property>` a single one. A `MATCH` that returns or tests the property is refused. `RETURN m` leaves it out. |

## Decision rules

- Table allow is required before column checks can allow a projection or write.
- To hide a column, deny it. A user who can read the table can read every column
  that no policy denies, also if another policy allows only some columns.
- Explicit column deny supersedes table, schema, database, or wildcard allows.
- `SELECT *` expands to visible source columns before the result is returned; a
  deny on any expanded column blocks the query instead of silently dropping it.
- Joins resolve aliases back to source tables before checking `column:<table>.<column>`.
- JSON document paths use `column:<table>.<json-column>.<path>`. For a document
  collection, `column:docs.body.email` and `column:docs.email` mean the same
  field.
- A deny on a nested field also covers the object that holds it. With
  `column:profiles.body.payment.card_number` denied, `payment` is refused and
  `payment.brand` is not.
- A deny also covers every generated column that is computed from the column,
  `STORED` or `VIRTUAL`. To let someone read only the derived value, allow it by
  its own name, for example `column:pay.last4`.
- Tenant-qualified policies continue to resolve through the same tenant context
  used by table policies.

## Reads that return whole rows

A read that names no columns returns every field, so a deny on one of them
refuses the read. Name the columns you need in a `SELECT` instead.

- The collection scan over HTTP, gRPC and MCP, a single row over HTTP, version
  diffs and the log query return an error. It doesn't name the column, because
  the reader may not know that it exists.
- `SELECT *`, `SELECT body`, a function of `body` and `RETURNING *` return the
  same error. `COUNT(*)` works.
- Search, ASK and `FROM any` leave the collection out of their results.
- A write over HTTP, gRPC or MCP still works, but its reply leaves out the
  changed row.
- KV commands and routes don't check column policies. To protect the values of a
  key-value collection, deny the whole collection.

A deny on one collection, such as `column:docs.email`, always refuses its whole
rows. A deny with a pattern, such as `column:*.email`, refuses them only if a row
holds that field. To find out, `SELECT *` and `SELECT body` may read the whole
collection first. The time limit for queries still applies. For large
collections, name the collection in the policy, as in `column:docs.email`.

## Canonical sensitive-field denies

Read-side PII deny:

```json
{
  "sid": "deny-pii-read",
  "effect": "deny",
  "actions": ["select"],
  "resources": [
    "column:*.email",
    "column:*.phone",
    "column:*.ssn",
    "column:*.tax_id",
    "column:*.date_of_birth",
    "column:*.passport_number",
    "column:*.password_hash",
    "column:*.api_key"
  ]
}
```

Document JSON-path deny:

```json
{
  "sid": "deny-profile-pii",
  "effect": "deny",
  "actions": ["select"],
  "resources": [
    "column:profiles.body.email",
    "column:profiles.body.ssn",
    "column:profiles.body.payment.card_number"
  ]
}
```

Write-side deny for protected fields:

```json
{
  "sid": "deny-sensitive-writes",
  "effect": "deny",
  "actions": ["insert", "update"],
  "resources": [
    "column:users.ssn",
    "column:accounts.password_hash",
    "column:tenant/acme/events.tenant_id"
  ]
}
```

## Still separate from column enforcement

Column enforcement does not replace model-level IAM hooks or RLS. DDL, KV
commands by key, queue-specific commands, graph analytics jobs, and
vector-specific resource verbs may still rely on their documented role gates or
model-specific controls. Use the [Permissioning Handbook](permissions.md) for
the broader authorization map.
