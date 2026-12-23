# Log Collections

RedDB provides high-performance append-only log collections optimized for sequential writes, and time-ordered queries. Log entries use timestamp-based IDs that carry temporal information, eliminating the need for separate timestamp columns.

---

## The ID is the Timestamp

Every log entry receives an auto-generated `id` that encodes the insertion time. Sorting by `id` is sorting by time. Querying by `id` range is querying by time range. There is no separate timestamp column to manage.

### ID Layout (64 bits)

```
┌──────────────────────────────────┬──────────┐
│ timestamp_us (52 bits)           │ seq (12) │
│ microsecond precision            │ 4096/µs  │
└──────────────────────────────────┴──────────┘
```

| Component | Bits | Range | Purpose |
|:----------|:-----|:------|:--------|
| `timestamp_us` | 52 | ~142 years from epoch | Microsecond-precision insertion time |
| `seq` | 12 | 0 - 4095 | Uniqueness within the same microsecond |

**Properties:**
- Monotonically increasing (no out-of-order IDs, even under concurrency)
- Collision-free up to 4,095 entries per microsecond (~4 billion entries/sec theoretical)
- Time-extractable: `timestamp_ms = id >> 12 / 1000`
- Naturally sorted: `ORDER BY id` = `ORDER BY time`
- Thread-safe: atomic CAS generator, no locks

### Extracting Time from an ID

The `id` is a plain integer that you can decompose:

```
id = 7352947238912

timestamp_us = id >> 12        = 1795152646
timestamp_ms = id >> 12 / 1000 = 1795152
timestamp_s  = id >> 12 / 1000000 = 1795
```

In practice, use the `timestamp_ms` field returned by the API — it does this extraction for you.

---

## Schema

Every log collection has one system-managed column and any number of user-defined columns:

```
┌──────────┬──────────┬─────────────────────────────┐
│ column   │ type     │ note                        │
├──────────┼──────────┼─────────────────────────────┤
│ id       │ INTEGER  │ auto (timestamp_us + seq)   │
│ level    │ TEXT     │ user-defined                │
│ message  │ TEXT     │ user-defined                │
│ trace_id │ TEXT     │ user-defined                │
│ ...      │ ...      │ any fields you want         │
└──────────┴──────────┴─────────────────────────────┘
```

The `id` column is the only system-managed field. It appears in every query result, is always populated by the system, and serves as both the primary key and the time index. There are no hidden or magic underscore fields.

---

## HTTP API

### POST /logs/{name}/append

Append a single log entry. Returns immediately (write-buffered for throughput).

```bash
curl -X POST localhost:5000/logs/app_logs/append -d '{
  "level": "info",
  "message": "request handled",
  "path": "/api/users",
  "latency_ms": 42,
  "trace_id": "abc-123-def"
}'
```

**Response:**
```json
{
  "ok": true,
  "id": 7352947238912,
  "timestamp_ms": 1712880000000
}
```

The `id` is the log entry's unique identifier and its timestamp combined. The `timestamp_ms` is a convenience extraction in milliseconds since epoch.

You can send any JSON object — all fields become columns on the entry.

### GET /logs/{name}/query

Query log entries, newest first. With `since`, the oldest entries come first, so that a reader can continue where it stopped.

The query reads the whole log to find the entries, so it takes longer on a large one.

```bash
# Last 100 entries (newest first)
curl "localhost:5000/logs/app_logs/query?limit=100"

# Entries from a specific ID on (for pagination / tailing)
curl "localhost:5000/logs/app_logs/query?since=7352947238912&limit=50"
```

**Response:**
```json
{
  "ok": true,
  "count": 3,
  "entries": [
    {
      "id": 7352947240000,
      "timestamp_ms": 1712880000001,
      "level": "error",
      "message": "connection refused",
      "trace_id": "xyz-456"
    },
    {
      "id": 7352947238912,
      "timestamp_ms": 1712880000000,
      "level": "info",
      "message": "request handled",
      "path": "/api/users",
      "latency_ms": 42
    }
  ]
}
```

**Query parameters:**

| Parameter | Type | Default | Description |
|:----------|:-----|:--------|:------------|
| `limit` | integer | 100 | Maximum entries to return |
| `since` | integer (log ID) | none | Return entries from this ID on, including the entry with this ID |

To follow a log, store the last `id` you received, then poll with `since=<last_id>`. The first entry of the answer is the one you already have.

### POST /logs/{name}/retention

Deletes old entries once. Say in the body which entries to keep:

| Field | Keeps |
|:------|:------|
| `days` | Entries of the last N days |
| `max_entries` | The newest N entries |

Send one of the two, as a whole number above 0.

```bash
curl -X POST localhost:5000/logs/app_logs/retention -d '{"days": 7}'
```

**Response:**
```json
{
  "ok": true,
  "deleted": 2400,
  "remaining": 7600
}
```

You need the right to read and to delete in the collection. Without a body, nothing is
deleted, and the response has a `warning` that says so. The server doesn't repeat the
call: run it from a scheduled job.

The age of an entry comes from its `id`, so the call refuses a table whose `id`s are not
log IDs.

---

## Retention Policies

In the Rust API, a log collection has one of these policies:

| Policy | Behavior | Example |
|:-------|:---------|:--------|
| **Days** | Delete entries older than N days | `LogRetention::Days(7)` — keep last week |
| **MaxEntries** | Keep at most N entries, evict oldest | `LogRetention::MaxEntries(100000)` — cap at 100K |
| **Forever** | Never auto-delete (default) | Manual cleanup only |

The server doesn't apply these policies by itself. Call `apply_retention()` in your
program, on the `LogCollection` that has the policy.

---

## Embedded (Rust API)

```rust
use reddb::log::{LogCollection, LogCollectionConfig, LogRetention};
use reddb::storage::schema::Value;

let db = RedDB::open("./data.rdb")?;
let store = db.store();

// Create a log collection with 7-day retention
let mut config = LogCollectionConfig::new("app_logs");
config.retention = LogRetention::Days(7);
config.batch_size = 128; // buffer 128 entries before flushing

let log = LogCollection::new(store, config);

// Append entries (returns immediately, buffered)
let id = log.append_fields(vec![
    ("level", Value::Text("info".into())),
    ("message", Value::Text("server started".into())),
    ("port", Value::Integer(8080)),
]);

// The id carries the timestamp
println!("Logged at: {}ms", id.timestamp_ms());

// Query recent entries
let entries = log.recent(50);
for entry in &entries {
    println!("[{}] {}: {}",
        entry.id.timestamp_ms(),
        entry.fields.get("level").unwrap_or(&Value::Null),
        entry.fields.get("message").unwrap_or(&Value::Null),
    );
}

// Range query by time (using ID boundaries)
use reddb::log::LogId;
let one_hour_ago = LogId::from_ms(
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        - 3_600_000
);
let now = LogId::from_ms(u64::MAX / 4096); // far future
let recent_hour = log.range(one_hour_ago, now, 1000);

// Apply retention
let deleted = log.apply_retention();
println!("Cleaned up {} old entries", deleted);
```

---

## Write Buffering

Log entries are buffered in memory before being flushed to storage. This amortizes the cost of individual writes across a batch.

| Setting | Default | Description |
|:--------|:--------|:------------|
| `batch_size` | 64 | Number of entries buffered before auto-flush |

The buffer flushes when:
- `batch_size` entries accumulate (automatic)
- `recent()` or `range()` is called (ensures read consistency)
- The `LogCollection` is dropped (Rust Drop impl)
- `flush_buffer()` is called explicitly

For maximum throughput, use a larger `batch_size` (e.g., 256 or 1024) and accept slightly delayed visibility. For real-time tailing, use `batch_size = 1`.

---

## Log Tailing Pattern

To continuously tail a log collection from an HTTP client:

```bash
# Initial fetch
LAST_ID=0

while true; do
  RESPONSE=$(curl -s "localhost:5000/logs/app_logs/query?since=$LAST_ID&limit=100")
  
  # Process entries
  echo "$RESPONSE" | jq -r '.entries[] | "\(.timestamp_ms) [\(.level)] \(.message)"'
  
  # Update cursor
  NEW_LAST=$(echo "$RESPONSE" | jq -r '.entries[0].id // empty')
  if [ -n "$NEW_LAST" ]; then
    LAST_ID=$NEW_LAST
  fi
  
  sleep 1
done
```

This pattern is efficient because `since` uses the ID's natural ordering — the database doesn't need to scan old entries.

---

## Comparison with Regular Tables

| Feature | Regular Table | Log Collection |
|:--------|:-------------|:---------------|
| ID generation | Per-table `row_id` (sequential) | Timestamp-based (carries time info) |
| Write pattern | Random insert/update/delete | Append-only (no update/delete by user) |
| Write buffering | Immediate | Batched (configurable) |
| Primary use case | CRUD entities | Event streams, audit trails, metrics |
| Retention | `WITH TTL` or `SET RETENTION`, in the background | Rust API only (Days, MaxEntries, Forever) |
| Time queries | Requires timestamp column + index | Native (ORDER BY id = ORDER BY time) |
| Schema | User-defined | User-defined + system `id` column |

Log collections are built on top of the same UnifiedStore as regular tables. They benefit from the same persistence, replication, and backup infrastructure. The difference is in the write path (buffered, append-only) and the ID semantics (timestamp-encoded).

---

## Example: Application Logging

RedDB's native types make log schemas more expressive and type-safe than plain text fields.
`CREATE LOG` and its `RETENTION` are planned and don't work yet, here and in the next
examples. The `POST` requests work without it:

```sql
-- Schema (planned CREATE LOG syntax)
CREATE LOG app (
  level     TEXT,
  service   TEXT,
  method    TEXT,
  path      URL,
  status    PORT,
  latency   DECIMAL,
  trace_id  UUID,
  client_ip IPV4
) RETENTION 7 DAYS
```

```bash
# Structured application logs with native types
curl -X POST localhost:5000/logs/app/append -d '{
  "level": "info",
  "service": "api-gateway",
  "method": "GET",
  "path": "https://api.example.com/users/42",
  "status": 200,
  "latency": 12.5,
  "trace_id": "550e8400-e29b-41d4-a716-446655440000",
  "client_ip": "10.0.1.5"
}'

# Error with context
curl -X POST localhost:5000/logs/app/append -d '{
  "level": "error",
  "service": "auth-service",
  "message": "token validation failed",
  "error": "ExpiredSignatureError",
  "user_id": 42
}'

# Query recent logs
curl "localhost:5000/logs/app/query?limit=50"
```

## Example: Audit Trail

```sql
CREATE LOG audit (
  actor    EMAIL,
  action   TEXT,
  resource URL,
  ip       IPV4,
  country  COUNTRY2
) RETENTION 365 DAYS
```

```bash
curl -X POST localhost:5000/logs/audit/append -d '{
  "actor": "admin@company.com",
  "action": "update",
  "resource": "https://app.example.com/users/42",
  "ip": "10.0.1.5",
  "country": "BR"
}'

curl "localhost:5000/logs/audit/query?limit=100"
```

## Example: Access Log

```sql
CREATE LOG access (
  ip      IPV4,
  path    TEXT,
  status  PORT,
  method  TEXT,
  latency DECIMAL,
  country COUNTRY2,
  lang    LANG2
) RETENTION MAX 500 MB
```

```bash
curl -X POST localhost:5000/logs/access/append -d '{
  "ip": "192.168.1.100",
  "path": "/api/products",
  "status": 200,
  "method": "GET",
  "latency": 8.3,
  "country": "US",
  "lang": "en"
}'
```

## Example: Metrics Collection

```sql
CREATE LOG metrics (
  host    TEXT,
  metric  TEXT,
  value   DECIMAL,
  region  COUNTRY2
) RETENTION MAX 1000000 ENTRIES
```

```bash
# High-frequency metric ingestion
for i in $(seq 1 1000); do
  curl -s -X POST localhost:5000/logs/metrics/append -d "{
    \"host\": \"srv-1\",
    \"metric\": \"cpu.idle\",
    \"value\": $(( RANDOM % 100 )),
    \"region\": \"BR\"
  }" &
done
wait

# Query recent metrics
curl "localhost:5000/logs/metrics/query?limit=10"
```
