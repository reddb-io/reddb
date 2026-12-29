# UPDATE

The `UPDATE` statement modifies RedDB items in a collection. The collection's
model is resolved from the catalog, so table, document, and KV updates are all
written **unmarked** — RedDB knows whether a collection holds rows, documents,
or KV pairs. Only graph updates carry a marker: a graph collection holds both
nodes and edges, so `NODES` / `EDGES` says which record kind an update targets.

Prefer positional parameters for values in `SET` and `WHERE`:

```ts
const sql = "UPDATE users SET age = $1 WHERE name = $2";
const params = [31, "Alice"];
await db.query(sql, params);
```

The parameterized-query design is tracked in
[ADR #352](https://github.com/reddb-io/reddb/issues/352).

## Syntax

```sql
UPDATE collection_name [NODES|EDGES]
SET field1 = value1 [, field2 += value2, ...]
[WHERE condition]
[ORDER BY field [ASC|DESC] LIMIT n]
[RETURNING * | field [, field ...]]
```

Target meanings:

| Marker | Item kind | Notes |
|:-------|:----------|:------|
| _(none)_ | `row` / `document` / `kv` | Model resolved from the catalog. On a document collection, dotted `SET a.b.c = …` paths address nested body fields |
| `NODES` | `node` | Updates mutable graph node properties |
| `EDGES` | `edge` | Updates mutable graph edge properties; `from_rid` and `to_rid` are immutable |

> The `DOCUMENTS` / `ROWS` / `KV` markers were removed (ADR 0067): the catalog
> already knows the collection's model, so they were redundant. Writing one is
> rejected with a didactic error pointing at the unmarked form.

## Examples

### Update Rows

```sql
UPDATE users SET age = $1 WHERE name = $2
```

```sql
UPDATE users
SET active = true
WHERE rid = $1
RETURNING rid, name, active
```

### Update Documents, KV, and Graph Items

Document and KV updates are unmarked — the catalog resolves the model. On a
document collection a dotted `SET a.b.c = …` path **deep-merges** into the
document body: intermediate objects are created as needed, sibling keys are
preserved, and the flattened top-level read surface (and `RETURNING`) reflect
the change immediately.

```sql
UPDATE events
SET reviewed = true, attempts += 1
WHERE event_type = 'login'
RETURNING rid, kind, reviewed, attempts
```

```sql
-- Deep merge: creates `user.address` if absent, keeps other user fields.
UPDATE events
SET user.address.city = 'SP'
WHERE event_type = 'login'
RETURNING body
```

A nested `SET` may not introduce a reserved envelope name (`rid`, `collection`,
`kind`, `tenant`, `created_at`, `updated_at`) at the top level — it is rejected
with the reserved-field error. Setting a path *through* a non-object value
(e.g. `a.b` where `a` is a scalar) fails with a clear error, and array
positional paths (`tags.0`) stay unsupported — replace the array or the full
`body` instead. These mirror the HTTP JSON-patch contract.

```sql
UPDATE config
SET value += 1
WHERE key = 'feature.rollout_percent'
RETURNING rid, key, value
```

```sql
UPDATE social NODES
SET score += 5
WHERE node_type = 'person'
RETURNING rid, label, score
```

```sql
UPDATE social EDGES
SET weight += 0.25
WHERE from_rid = $1
RETURNING rid, from_rid, to_rid, weight
```

> [!WARNING]
> Without a `WHERE` clause, all items in the selected target are updated.

### Column names in writes

Use the spelling from `DESCRIBE` and the same table name or alias as in `FROM`.
In a `STRICT` table, `UPDATE` and `DELETE` reject unknown columns even when the
table is empty. In other tables, a field can be present on only some rows.

For example, on a non-strict table with rows, you can add a field and fill it
in the same statement.

```sql
UPDATE orders SET flag = 1 WHERE flag IS NULL;
```

If you type `flga IS NULL` instead and no column or row has a field called
`flga`, the statement fails with `unknown column` before changing any rows.
A condition such as `flga = 5` can still succeed with zero changes. See
[Known Issues](../reference/limitations.md#known-issues) for conditions that
call functions with side effects.

If a column was dropped or renamed while the write waited for another
transaction, check the current names before submitting the write again.

### Updating nullable values

Use an ordinary assignment to keep a missing value unknown.

```sql
CREATE TABLE t (id INT, a INT, b INT, s TEXT, v TEXT);
INSERT INTO t (id, a, b, s) VALUES (1, 7, 2, 'one'), (2, NULL, 2, NULL);
INSERT INTO t (id) VALUES (3);
UPDATE t SET v = a + 1 RETURNING id, v;
```

Row 1 stores `'8'` in the text column. Rows 2 and 3 store SQL `NULL`.
The same expression gives `NULL` when a document lacks the field. A
`NOT NULL` destination still rejects that result. A misspelled column
in a table with a fixed schema is still an error.

To count a missing value as zero, use `COALESCE(a, 0) + 1` in the same
assignment. The values of `v` would be `'8'`, `'1'` and `'1'`.
For text, see [Concatenating nullable values](scalar-functions.md#concatenating-nullable-values).
For a constant or parameter, see [Converting a value before a write](insert.md#converting-a-value-before-a-write).

### Compound Assignment

A short assignment such as `a += 1` requires an existing, non-null numeric
value. It fails if `a` is `NULL`. Use `a = a + 1` to preserve `NULL`.
All right-hand sides read the item as it was before the update.

```sql
UPDATE accounts
SET balance += 25, retries %= 3
WHERE rid = $1
RETURNING rid, balance, retries
```

Supported numeric operators are `+=`, `-=`, `*=`, `/=`, and `%=`.

### Math Functions

Math functions can appear anywhere ordinary SQL expressions are accepted,
including `SET` and `RETURNING` projections:

```sql
UPDATE metrics
SET root_score = SQRT(score), score = POWER(score, 2)
WHERE score >= 0
RETURNING rid, root_score, score
```

PostgreSQL-compatible math functions include `SQRT`, `POWER`/`POW`, `EXP`,
`LN`, `LOG`, `LOG10`, `SIN`, `COS`, `TAN`, `ASIN`/`ARCSIN`,
`ACOS`/`ARCCOS`, `ATAN`/`ARCTAN`, `ATAN2`, `COT`, `DEGREES`, `RADIANS`,
and `PI`.

### Ordered Update Batches

`ORDER BY ... LIMIT` selects a deterministic batch before applying updates.
`ORDER BY` without `LIMIT` is rejected. Ties are broken by implicit `rid ASC`
when `rid` is not already part of the ordering.

```sql
UPDATE jobs
SET claimed = true
WHERE claimed = false
ORDER BY priority DESC
LIMIT 25
RETURNING rid, priority, claimed
```

For document, KV, and graph (`NODES` / `EDGES`) updates, ordered batches accept
top-level fields only. Nested paths and computed `ORDER BY` expressions are
rejected for multi-model updates.

### Atomic Failure Behavior

Each `UPDATE` statement validates the selected item batch before committing
the mutation. If any matched item would fail a compound assignment, immutable
field check, RLS/column-policy check, arithmetic check, or type check, the
statement fails and none of the selected items are written.

Immutable public identity/topology fields cannot be mutated. `rid`, graph node
`label`, and graph edge `from_rid` / `to_rid` are rejected in `SET`.

## Via HTTP

### PATCH (by RedDB ID)

```bash
curl -X PATCH http://127.0.0.1:5000/collections/users/entities/102 \
  -H 'content-type: application/json' \
  -d '{"fields": {"age": 31, "active": true}}'
```

### SQL UPDATE via Query

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query": "UPDATE users SET age = $1 WHERE rid = $2 RETURNING rid, age", "params": [31, 102]}'
```

## Via gRPC

```bash
grpcurl -plaintext \
  -d '{
    "collection": "users",
    "id": 102,
    "payloadJson": "{\"fields\":{\"age\":31}}"
  }' \
  127.0.0.1:55055 reddb.v1.RedDb/PatchEntity
```

`UpdateEntityRequest.id` is the retained protobuf field name. Treat its value
as the public RedDB ID `rid`.

## Via MCP

```json
{
  "tool": "reddb_update",
  "arguments": {
    "collection": "users",
    "set": {"age": 31, "active": true},
    "where_filter": "rid = 102"
  }
}
```

## WITH Clauses

You can attach or replace expiration and metadata on existing entities using `WITH` clauses. These are the structured alternative to the old approach of setting `_ttl` or `_ttl_ms` as regular columns.

### Syntax

```sql
UPDATE table_name SET column = value [WHERE condition] [WITH TTL duration] [WITH EXPIRES AT timestamp] [WITH METADATA (key = 'value', ...)]
```

### WITH TTL

Sets or resets a relative expiration on the matched entities. Supported units: `ms` (milliseconds), `s` (seconds), `m` (minutes), `h` (hours), `d` (days).

```sql
UPDATE sessions SET active = $1 WHERE id = $2 WITH TTL 2 h
```

### WITH EXPIRES AT

Sets an absolute expiration using a Unix timestamp in milliseconds. The entity is removed when the system clock passes this timestamp.

```sql
UPDATE cache SET value = $1 WHERE name = $2 WITH EXPIRES AT 1735689600000
```

### WITH METADATA

Attaches or replaces structured key-value metadata on the matched entities.

```sql
UPDATE users SET name = $1 WHERE id = $2 WITH METADATA (role = 'admin')
```

> [!TIP]
> Prefer `WITH TTL` and `WITH EXPIRES AT` over setting `_ttl` or `_ttl_ms` as column values. The `WITH` syntax is clearer, validated at parse time, and keeps expiration concerns separate from your data fields. If the table declares a column with one of these names, the value is stored in that column and sets no lifetime.

## Response

```json
{
  "ok": true,
  "id": 1,
  "entity": {
    "rid": 1,
    "collection": "users",
    "kind": "row",
    "tenant": null,
    "created_at": 1760000000000,
    "updated_at": 1760000001000,
    "name": "Alice",
    "age": 31,
    "active": true
  }
}
```
