# Key-Value

The key-value (`CollectionModel::Kv`) interface provides fast, durable, RF=3 replicated access to data by key. Under ADR 0087, `KV` is one core collection model with three typed profiles exposed as `model = 'kv'` + `profile` in `red.collections`:

| Profile | DDL / Shortcut | `SHOW` filter | Semantics |
|:--------|:---------------|:--------------|:----------|
| `standard` | `CREATE KV <name>` | `SHOW KV` / `SHOW KVS` | Volatile or high-churn app state: TTL/EXPIRE, INCR/DECR, JSON Patch, tag invalidation, physical DELETE |
| `config` | `CREATE CONFIG <name>` | `SHOW CONFIGS` | Stable operational configuration: plaintext readable, versioned rotation/rollback, no TTL |
| `vault` | `CREATE VAULT <name>` | `SHOW VAULTS` | Sealed secrets: encrypted before WAL/page persistence, metadata-only reads, audited `UNSEAL` |

> [!NOTE]
> For ephemeral, node-local byte caching without MVCC or Raft overhead, use the Layer 4 **Blob Cache** engine service (`/cache/ns/*`, `db.cache`) rather than `KV`. See [Cache](cache.md).
>
> KV is a first-class user-facing model layered over the unified collection store with dedicated KV APIs, RedWire binary fast-paths, and SQL query semantics.

## SQL First

Even though KV has a direct key-based API, the underlying data is still queryable.

Think of a KV collection as a queryable set of `key` / `value` records:

```sql
SELECT * FROM config
```

```sql
SELECT key, value
FROM config
WHERE key = 'max_retries'
```

```sql
SELECT key, value
FROM config
WHERE key LIKE 'feature.%'
ORDER BY key
```

Across collections, you can also use the universal envelope:

```sql
FROM ANY
WHERE kind = 'kv' AND collection = 'config'
ORDER BY key
LIMIT 50
```

## Setting a Value

<!-- tabs:start -->

#### **HTTP**

```bash
curl -X PUT http://127.0.0.1:5000/collections/config/kvs/max_retries \
  -H 'content-type: application/json' \
  -d '{"value": 5}'
```

The answer is `201` for a new key and `200` for a changed one.

#### **MCP (AI Agent)**

```json
{
  "tool": "reddb_kv_set",
  "arguments": {
    "collection": "config",
    "key": "max_retries",
    "value": 5,
    "metadata": {"updated_by": "admin"}
  }
}
```

<!-- tabs:end -->

## Getting a Value

<!-- tabs:start -->

#### **HTTP**

```bash
curl http://127.0.0.1:5000/collections/config/kvs/max_retries
```

Response:

```json
{
  "ok": true,
  "collection": "config",
  "id": 1027,
  "key": "max_retries",
  "value": 5
}
```

#### **MCP (AI Agent)**

```json
{
  "tool": "reddb_kv_get",
  "arguments": {
    "collection": "config",
    "key": "max_retries"
  }
}
```

<!-- tabs:end -->

## Querying KV with SQL

Direct lookup:

```sql
SELECT value
FROM config
WHERE key = 'max_retries'
```

List a namespace:

```sql
SELECT key, value
FROM config
WHERE key LIKE 'feature.%'
ORDER BY key
```

Inspect everything in the collection:

```sql
SELECT * FROM config ORDER BY key
```

Universal query form:

```sql
FROM ANY
WHERE kind = 'kv'
  AND collection = 'config'
LIMIT 100
```

KV query results include the public item envelope: `rid`, `collection`, `kind`,
`tenant`, `created_at`, and `updated_at`, with `kind = 'kv'`. Those envelope
names are reserved and cannot be used as top-level KV payload fields.

## Updating KV with SQL

KV updates are written **unmarked** — RedDB resolves the KV model from the
catalog (the `KV` marker was removed, ADR 0067). Compound assignment is
supported on numeric values:

```sql
UPDATE config
SET value += 1
WHERE key = 'rollout.percent'
RETURNING rid, key, value
```

```sql
UPDATE config
SET value = false
WHERE key = 'feature.dark_mode'
RETURNING key, value
```

`WHERE` and `SET` see `key`, `value`, exposed metadata, and the public
envelope. Compound assignment requires an existing, non-null numeric `value`;
missing, null, non-numeric, division by zero, modulo by zero, and overflow
abort the whole statement without partial writes.

## Nested JSON Patch

When the stored `value` is a JSON object or array, `PATCH
/collections/{name}/kvs/{key}` applies JSON-pointer-shaped operations
in place — `set` and `unset` on nested paths — without rewriting the
whole value:

```bash
curl -X PATCH http://127.0.0.1:5000/collections/sessions/kvs/session:42 \
  -H 'content-type: application/json' \
  -d '{
    "operations": [
      { "op": "set",   "path": "/prefs/lang", "value": "en" },
      { "op": "unset", "path": "/ephemeral" }
    ]
  }'
```

Add `"dry_run": true` to validate without mutating. Scalar values (number,
boolean, text, null) reject nested patches with a structured
`KV_VALUE_NOT_JSON` error — use `PUT` to replace the whole value instead.
`PATCH` of a key takes `operations` and `dry_run` only. To set a new lifetime, write the
key with `PUT`: `{"value": 5, "ttl": "30m"}`.
See [HTTP API › JSON Patch & path helpers](../api/http.md#json-patch--path-helpers)
for the full error envelope.

## Deleting a Key

```bash
curl -X DELETE http://127.0.0.1:5000/collections/config/kvs/max_retries
```

Delete through the query engine:

```sql
DELETE FROM config WHERE key = 'max_retries'
```

## Value Types

KV values can be any JSON-compatible type:

| Type | Example |
|:-----|:--------|
| String | `"hello world"` |
| Number | `42`, `3.14` |
| Boolean | `true`, `false` |
| Null | `null` |
| Object | `{"nested": "data"}` |
| Array | `[1, 2, 3]` |

## Use Cases

| Pattern | Example |
|:--------|:--------|
| Feature flags | `{"key": "dark_mode_enabled", "value": true}` |
| Session data | `{"key": "session:abc123", "value": {"user_id": 42, "role": "admin"}}` |
| Configuration | `{"key": "rate_limit", "value": 1000}` |
| Counters | `{"key": "page_views", "value": 98432}` |
| Cache entries | `{"key": "user:42:profile", "value": {"name": "Alice", "cached_at": "..."}}` |

> [!NOTE]
> KV pairs are stored as entities in a typed `kv` collection (`CollectionModel::Kv`) and participate in cross-collection universal queries (`FROM ANY`). `CollectionModel::Mixed` is retired (ADR 0087) — keep rows, documents, nodes, vectors, and KV entries in their own typed collections and compose across them via `FROM ANY` or logical references.
