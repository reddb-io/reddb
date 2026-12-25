# Documents

Documents store semi-structured JSON payloads with optional metadata. They are ideal for configuration objects, event logs, API responses, and any data that doesn't fit a rigid table schema.

> [!NOTE]
> Documents are a first-class user-facing model, but they do not currently introduce a separate
> native storage entity kind in the core unified engine. They are exposed as document semantics on
> top of the unified collection layer.

## SQL First

Documents are still queryable with SQL-style reads because RedDB flattens top-level fields from the document body into queryable columns.

Typical flow:

```sql
SELECT * FROM events
```

```sql
SELECT event_type, user_id, timestamp
FROM events
WHERE event_type = 'login'
ORDER BY timestamp DESC
LIMIT 20
```

```sql
SELECT title, category
FROM articles
WHERE published = true
ORDER BY rid DESC
LIMIT 10
```

If you want to search documents across collections, use the universal envelope:

```sql
FROM ANY
WHERE kind = 'document' AND collection = 'events'
ORDER BY rid DESC
LIMIT 20
```

## Creating a Document Collection

Create the collection before inserting into it. Documents use their own DDL — a
bare collection name, no column list:

```sql
CREATE DOCUMENT events
```

`IF NOT EXISTS` is supported and makes the statement idempotent:

```sql
CREATE DOCUMENT IF NOT EXISTS events
```

> [!WARNING]
> RedDB documents are **schemaless** — you do **not** declare columns, and
> PostgreSQL-style DDL does not apply. The following are **not** supported and
> will fail to parse:
>
> - `CREATE TABLE events DOCUMENT (id UUID PRIMARY KEY, body JSONB NOT NULL, ...)`
>   → use `CREATE DOCUMENT events` instead.
> - Generated columns such as
>   `ALTER TABLE events ADD COLUMN event_type TEXT GENERATED ALWAYS AS (body->>'event_type') STORED`
>   → unnecessary. RedDB automatically flattens top-level fields of each
>   document `body` into queryable columns, so `SELECT event_type FROM events` works
>   with no generated column. See [SQL First](#sql-first) above.

## Creating Documents

Once the collection exists, insert documents. Over SQL, use the explicit
`DOCUMENT` insert form (the JSON payload is the document `body`):

```sql
INSERT INTO events DOCUMENT
VALUES ({"event_type":"login","user_id":"u_abc123"})
```

The HTTP, gRPC, and MCP surfaces below are equivalent.

<!-- tabs:start -->

#### **HTTP**

```bash
curl -X POST http://127.0.0.1:5000/collections/events/documents \
  -H 'content-type: application/json' \
  -d '{
    "body": {
      "event_type": "login",
      "user_id": "u_abc123",
      "timestamp": "2024-01-15T10:30:00Z",
      "details": {
        "ip": "192.168.1.100",
        "user_agent": "Mozilla/5.0",
        "success": true
      }
    },
    "metadata": {
      "source": "auth-service",
      "environment": "production"
    }
  }'
```

#### **gRPC**

```bash
grpcurl -plaintext \
  -d '{
    "collection": "events",
    "payloadJson": "{\"body\":{\"event_type\":\"login\",\"user_id\":\"u_abc123\"},\"metadata\":{\"source\":\"auth-service\"}}"
  }' \
  127.0.0.1:55055 reddb.v1.RedDb/CreateRow
```

#### **MCP (AI Agent)**

```json
{
  "tool": "reddb_insert_document",
  "arguments": {
    "collection": "events",
    "body": {
      "event_type": "login",
      "user_id": "u_abc123",
      "timestamp": "2024-01-15T10:30:00Z"
    },
    "metadata": {
      "source": "auth-service"
    }
  }
}
```

<!-- tabs:end -->

## Document Structure

A document entity consists of:

| Field | Required | Description |
|:------|:---------|:------------|
| `body` | Yes | The JSON document content (any valid JSON object) |
| `metadata` | No | Key-value pairs for classification and filtering |

Returned document items also include the public envelope fields `rid`,
`collection`, `kind`, `tenant`, `created_at`, and `updated_at`, with
`kind = 'document'`. Those envelope names are reserved; top-level document body
fields cannot use them.

## Reserved field names

The public RedDB item envelope reserves these top-level names in user data:
`rid`, `collection`, `kind`, `tenant`, `created_at`, and `updated_at`.
Document writes that include one of those names as a top-level `body` field are
rejected at write time.

If your source JSON uses one of those names, rename that field before inserting
it, for example from `kind` to `event_type`. This is the permanent collision
rule from [ADR 0066](../../../.red/adr/0066-reserved-envelope-fields-user-pays.md):
the envelope vocabulary stays unprefixed and user data pays for top-level
collisions.

## Identifier vs. data case rule

At the moment, upper and lower case count in all **names**: collection names, column names
and the keys of your JSON documents. Body keys are matched **exactly**, byte for byte, everywhere they are
written or read ([ADR 0067](../../../.red/adr/0067-document-dml-surface-clean-break.md)).
Only keywords can be written either way, such as `SELECT` and `select`.

```sql
-- These are two different collections. The second INSERT creates `Events`.
INSERT INTO events DOCUMENT VALUES ({"UserId": 7})
INSERT INTO Events DOCUMENT VALUES ({"UserId": 8})

-- `UserId` and `userid` are different fields.
SELECT UserId FROM events   -- returns 7
SELECT userid FROM events   -- returns NULL
```

A wrong case gives no error in these statements. An `INSERT` goes into a new collection, and
a field comes back empty. Write every name the same way everywhere. This is also important
for a table name in front of a field, see
[Known Issues](../reference/limitations.md#known-issues).

## Querying Documents

Documents are queryable both as collection-scoped SQL reads and through the universal query engine.

Collection-scoped examples:

```sql
SELECT * FROM events
```

```sql
SELECT event_type, user_id, body
FROM events
WHERE event_type = 'login'
LIMIT 20
```

```sql
SELECT title, index
FROM doc_multi
WHERE index >= 2
ORDER BY index DESC
```

Universal examples:

```sql
FROM ANY WHERE kind = 'document' AND collection = 'events' LIMIT 20
```

```sql
FROM ANY
WHERE kind = 'document'
  AND collection = 'events'
  AND event_type = 'login'
LIMIT 20
```

This works best when the fields you need are at the top level of the document body.

### Fields inside an object

Write the full name of such a field everywhere: the table name or its alias, then `body.`,
then the path.

```sql
SELECT id, events.body.address.city AS city
FROM events
WHERE events.body.address.city = 'Rome'
ORDER BY id
```

`<>`, `NOT IN`, `NOT (...)` and `NOT LIKE` also match documents without this field. In an
`UPDATE` or `DELETE`, leave those documents out with `IS NOT NULL`:

```sql
DELETE FROM events
WHERE events.body.address.city NOT IN ('Rome')
  AND events.body.address.city IS NOT NULL
```

- Use the form with `body.` only if your documents don't have their own field called `body`.
- In a `JOIN`, this form isn't enough for `GROUP BY` and `SUM`, or with three or more tables.
  Take the field out in a subquery first, as shown in
  [Known Issues](../reference/limitations.md#known-issues).
- For a `JSON` column in a table, leave out `body.`: `orders.info.city`. A function around
  such a field in `WHERE` gives an error if `info` is `NULL` in a row, and nothing changes.
  Leave those rows out first:
  `WHERE orders.info IS NOT NULL AND UPPER(orders.info.city) = 'ROME'`.

Via HTTP:

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query":"SELECT event_type, user_id, body FROM events WHERE event_type = '\''login'\'' LIMIT 20"}'
```

## Spatial on documents

Document fields can participate in `SEARCH SPATIAL` when the named field is a
recognized geographic point. RedDB recognizes the same shapes for full scans,
H3 indexes, and diagnostics:

| Shape | Example | Indexed by H3 |
|:------|:--------|:--------------|
| `GeoPoint` value | A typed `GEOPOINT` value such as `'38.76,-77.15'` | Yes |
| `{lat, lon}` JSON object | `{"gpsLocation":{"lat":38.76,"lon":-77.15}}` | Yes |
| Alias object | `{"gpsLocation":{"latitude":38.76,"longitude":-77.15}}` or `{"gpsLocation":{"latitude":38.76,"lng":-77.15}}` | Yes |
| GeoJSON `Point` | `{"gpsLocation":{"type":"Point","coordinates":[-77.15,38.76]}}` | Yes — coordinates are longitude-first (RFC 7946); other GeoJSON shapes are not recognized |
| String coordinate | `{"gpsLocation":"38.76,-77.15"}` | No |
| Array coordinate | `{"gpsLocation":[38.76,-77.15]}` | No |

Create the H3 index on the document field you search:

```sql
CREATE DOCUMENT events
CREATE INDEX idx_loc ON events (gpsLocation) USING H3
```

Dotted paths work for nested document bodies:

```sql
CREATE INDEX idx_nested_loc ON events (location.gps) USING H3

SEARCH SPATIAL RADIUS 38.76 -77.15 10.0
COLLECTION events
COLUMN location.gps
```

You can create the index before data arrives:

```sql
CREATE DOCUMENT events
CREATE INDEX idx_loc ON events (gpsLocation) USING H3

INSERT INTO events DOCUMENT VALUES
  ({"name":"gate","gpsLocation":{"lat":38.76,"lon":-77.15}})

SEARCH SPATIAL RADIUS 38.76 -77.15 10.0
COLLECTION events
COLUMN gpsLocation
```

Or backfill an index after documents already exist:

```sql
CREATE DOCUMENT events

INSERT INTO events DOCUMENT VALUES
  ({"name":"gate","gpsLocation":{"lat":38.76,"lon":-77.15}}),
  ({"name":"bad","gpsLocation":"38.76,-77.15"})

CREATE INDEX idx_loc ON events (gpsLocation) USING H3
```

The create-index message reports how many existing entities were indexed. If a
non-empty collection reports `0 of N`, the message names the field and expected
shape so a document-shape mismatch is visible at index time.

For the complete spatial surface — the model, both coordinate entry points, all
three search verbs, resolution guidance, and the `USING RTREE` migration note —
see the [Spatial Search guide](/guides/spatial-search.md).

## Updating Documents

Patch specific nested fields in a document with JSON-pointer-style paths under `body`:

```bash
curl -X PATCH http://127.0.0.1:5000/collections/events/entities/102 \
  -H 'content-type: application/json' \
  -d '{
    "operations": [
      { "op": "set", "path": "/body/details/reviewed", "value": true },
      { "op": "set", "path": "/body/details/reviewed_by", "value": "admin" },
      { "op": "unset", "path": "/body/details/queued_for_review" }
    ]
  }'
```

`set` creates missing intermediate objects. `unset` on an absent field is a no-op.
Array positional paths such as `/body/tags/0` are not supported; replace the array or the full
document body instead.

To change whole fields, send them directly, or inside `body`. The other fields stay:

```bash
curl -X PATCH http://127.0.0.1:5000/collections/events/entities/102 \
  -H 'content-type: application/json' \
  -d '{"body": {"status": "done"}, "ttl": "30m"}'
```

`ttl`, `ttl_ms` and `expires_at` beside `body` set how long the document lives. See
[TTL over HTTP](../api/http.md#ttl-over-http) for a document that has fields with these names.

Add `"dry_run": true` to the body to validate operations without mutating; the
response is `{ok:true, dry_run:true, operations:N}`. Validation failures
return a structured envelope with `code`, `op_index`, and a JSON Pointer
`pointer` so an editor UI can highlight the failing field. See
[HTTP API › JSON Patch & path helpers](../api/http.md#json-patch--path-helpers).

### SQL UPDATE on documents

Document updates are written **unmarked** — RedDB resolves the document model
from the catalog (the `DOCUMENTS` marker was removed, ADR 0067). Compound
assignment, `RETURNING`, `LIMIT`, and `ORDER BY ... LIMIT` work the same as for
rows, and dotted `SET a.b.c = …` paths address nested body fields:

```sql
UPDATE events
SET retries += 1
WHERE event_type = 'login' AND retries < 5
RETURNING rid, retries
```

```sql
UPDATE events
SET attempts += 1, last_seen = NOW()
WHERE status = 'pending'
ORDER BY created_at ASC
LIMIT 100
RETURNING rid
```

`SET note = 'b'` and `SET body.note = 'b'` change the same field. If a document has a field
`body` of its own, `body.body.note` is a field in it. `SET _ttl = 60` sets how long the
document lives. `SET body._ttl` is refused, and so are `body._ttl_ms` and
`body._expires_at`.

`WHERE` and `SET` see top-level body fields plus the public envelope. In `WHERE`, write
the [full name](#fields-inside-an-object) of a field inside an object. Compound assignment
requires an existing, non-null numeric field; missing, null, non-numeric, or
arithmetic errors abort the whole statement.

`body` without `operations` merges fields into the document. Fields that you leave out
stay, and `null` removes a field:

```bash
curl -X PATCH http://127.0.0.1:5000/collections/events/entities/102 \
  -H 'content-type: application/json' \
  -d '{
    "body": {
      "event_type": "reviewed",
      "details": {
        "reviewed": true,
        "reviewed_by": "admin"
      }
    }
  }'
```

## Deleting Documents

```bash
curl -X DELETE http://127.0.0.1:5000/collections/events/entities/102
```

## Use Cases

- **Event logs**: Store audit trails, user activity, system events
- **Configuration**: Application config objects that change over time
- **API caching**: Cache external API responses with metadata
- **Content storage**: Blog posts, articles, CMS content with flexible schemas

## Practical SQL Patterns

Query the flattened fields:

```sql
SELECT name, age, active
FROM doc_flatten
WHERE active = true
```

Keep the full JSON body in the result:

```sql
SELECT title, body
FROM articles
WHERE category = 'database'
LIMIT 10
```

> [!TIP]
> Documents and rows can coexist in the same collection. Use `FROM ANY` queries to search across both shapes.
