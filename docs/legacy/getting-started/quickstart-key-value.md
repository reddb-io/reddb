# Quickstart: Key-Value, Config & Vault

The **key-value** model is the simplest semantic layer over a `collection`
(the universal container): opaque `key -> value` pairs. The same shape powers
config flags and, with a vault-backed collection, secrets.

## 1. Start RedDB

```bash
docker run --rm \
  -e REDDB_NO_AUTH=true \
  -p 127.0.0.1:5050:5050 \
  -p 127.0.0.1:55055:55055 \
  -p 127.0.0.1:5000:5000 \
  ghcr.io/reddb-io/reddb:latest
```

This server has no login. Keep `127.0.0.1:`, so that only your computer can reach it.

Connect with `red connect 127.0.0.1:55055` (or POST to
`http://127.0.0.1:5000/query`).

## 2. Write key-value pairs

```sql
INSERT INTO settings KV (key, value) VALUES ('feature_flag', true);
INSERT INTO settings KV (key, value) VALUES ('max_retries', 3);
```

Values keep their type — a boolean stays a boolean, a number stays a number.

## 3. Your first meaningful result

Read the collection back, ordered by key:

```sql
SELECT key, value FROM settings ORDER BY key ASC;
```

```text
 key          | value
--------------+------
 feature_flag | true
 max_retries  | 3
```

## Limit each user to 100 requests per minute

Use one counter per authenticated user and UTC minute. Each request makes one
atomic increment and receives the new count. All application instances should
use the same RedDB writer and compute the minute from their server clock.
Create the KV collection in a migration before serving concurrent requests.

```sql
CREATE KV IF NOT EXISTS rate_limits
```

```js
import { connect } from '@reddb-io/client'

const db = await connect(process.env.REDDB_URL, {
  auth: { token: process.env.REDDB_TOKEN },
})
const limits = db.kv('rate_limits')

async function allowRequest(userId) {
  const minute = Math.floor(Date.now() / 60_000)
  const count = await limits.incr(`${userId}:${minute}`, { expireMs: 120_000 })
  return count <= 100
}
```

Pass the user ID from the authenticated session. Allow counts 1 through 100
and return HTTP 429 for subsequent requests. At the minute boundary each user
gets a new key. The two-minute TTL lets RedDB reclaim old counters in the
background. This is a fixed window, so a user can spend two minutes' quotas
on opposite sides of a boundary.

The embedded `@reddb-io/sdk` exposes the same `db.kv.incr(key, options)` and
`db.kv(collection).incr(key, options)` methods. A missing key starts at zero.
`by` defaults to one and accepts a positive safe integer. Supplying `expireMs`
refreshes the TTL in milliseconds. The result is the updated integer, returned
as a `bigint` when it exceeds JavaScript's safe integer range.

## Where to go next

- [Key-Value](/data-models/key-value.md) — the full KV model
- [Cache](/data-models/cache.md) — KV with TTL and invalidation
- [Vault & secrets](/security/vault.md) — encrypted, access-controlled values
