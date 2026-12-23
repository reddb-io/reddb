# Eventual Consistency

RedDB implements an eventual consistency model inspired by the transaction-log-and-consolidation pattern. This guide covers the theory behind it, how RedDB implements it, and what works today.

> [!WARNING]
> **For counters on a server, use `UPDATE`:**
>
> ```sql
> UPDATE urls SET clicks = clicks + 1 WHERE slug = 'home'
> ```
>
> It is atomic, so increments from several clients at the same time all count.
>
> The counters on this page can only change rows that the embedded Rust API
> created with `db.row(...)`, and only until a checkpoint moves the row to disk.
> All other rows are refused with an error, and nothing changes: rows created
> with SQL or over HTTP, documents, keys, graphs and vectors. A row that was
> last changed with an HTTP `PATCH` may be accepted until the next checkpoint.
>
> **Up to v1.62.23 there was no error.** The answer was `ok: true`, and
> `consolidate` reported the amounts as applied, but they never reached the row.
> The amounts are still in the log. If you used counters on one of these
> versions, compare them with the field, here for `clicks` in `urls`:
>
> ```sql
> SELECT target_id, operation, SUM(value) AS total
> FROM red_ec_tx_urls_clicks GROUP BY target_id, operation
> ```
>
> `target_id` is the `rid` of the row.

---

## The Theory

### What is eventual consistency?

In a strongly consistent system, a write is immediately visible to all subsequent reads. This is simple to reason about but limits throughput: every write must synchronize before returning.

Eventual consistency relaxes this constraint. A write returns immediately, and the system guarantees that all replicas will **eventually** converge to the same value, given enough time and no new writes. The trade-off is a window during which reads may return stale data.

### Why use it?

Strong consistency requires coordination (locks, consensus, two-phase commits) that adds latency and reduces throughput. Eventual consistency is the right choice when:

- **High write throughput** matters more than read-after-write consistency (counters, analytics, click tracking)
- **Availability** is more important than immediate accuracy (shopping carts, recommendation scores)
- **Conflict-free merging** is possible (numeric accumulations, last-write-wins timestamps)

### The CAP theorem

The CAP theorem states that a distributed system can provide at most two of three guarantees simultaneously: **Consistency**, **Availability**, and **Partition tolerance**. Since network partitions are inevitable, the real choice is between consistency (CP) and availability (AP). Eventual consistency is an AP strategy: the system stays available during partitions and converges after they heal.

### CRDTs and convergence

Conflict-Free Replicated Data Types (CRDTs) are data structures that mathematically guarantee convergence without coordination. A **G-Counter** (grow-only counter) is the simplest CRDT: each node tracks its own count, and the merged value is the sum across all nodes. RedDB's EC reducers follow the same principle. A `Sum` reducer is semantically a G-Counter. A `Max` reducer is a lattice join. These operations are commutative and associative, so they converge regardless of message ordering.

### Transaction log + consolidation

RedDB's EC model is based on an **append-only transaction log** with **periodic consolidation**:

```
Write path:   mutation → append to transaction log → return immediately
Read path:    read consolidated value (may be stale)
Background:   periodically consolidate pending transactions into the target field
```

Each amount is applied once. Running the consolidation twice produces the same result, because the second run skips the amounts that are already applied.

---

## How RedDB Implements It

### Architecture

```
┌────────────────────────────────────────────────────────────────┐
│  Client: ec_add("wallets", "balance", id, 100.0)               │
└──────────────────────────┬─────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────────┐
│  Transaction Log (red_ec_tx_wallets_balance collection)            │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │ tx-1: target=42, op=Add, value=100, ts=1001, applied=F  │  │
│  │ tx-2: target=42, op=Add, value=50,  ts=1002, applied=F  │  │
│  │ tx-3: target=42, op=Sub, value=20,  ts=1003, applied=F  │  │
│  └──────────────────────────────────────────────────────────┘  │
└──────────────────────────┬─────────────────────────────────────┘
                           │
                    consolidation
                           │
                           ▼
┌────────────────────────────────────────────────────────────────┐
│  Target Record (wallets collection, entity 42)                  │
│  balance: 0 + 100 + 50 - 20 = 130                              │
│                                                                 │
│  Transaction Log (post-consolidation):                          │
│  │ tx-1: applied=T  │  tx-2: applied=T  │  tx-3: applied=T  │  │
└────────────────────────────────────────────────────────────────┘
```

### Transaction log

Every EC mutation creates an immutable transaction record stored in an internal collection named `red_ec_tx_{collection}_{field}`. Each transaction contains:

| Field | Type | Description |
|:------|:-----|:------------|
| `target_id` | u64 | Entity ID of the target record |
| `field` | String | Field name being modified |
| `value` | f64 | Amount to add, subtract, or set |
| `operation` | Add / Sub / Set | Type of mutation |
| `timestamp` | u64 | Unix milliseconds when created |
| `cohort_hour` | String | Time bucket for efficient querying |
| `applied` | bool | Whether this transaction has been consolidated |
| `source` | String? | Optional metadata (origin, user, etc.) |

Transactions are never modified after creation (except the `applied` flag). This makes the log an append-only audit trail.

### Consolidation algorithm

1. Query all transactions where `applied = false` for the target field
2. Group by `target_id`
3. For each group, sort by `timestamp`
4. Find the last `Set` operation (if any) — this becomes the base value
5. Apply all `Add`/`Sub` operations after the last `Set` using the configured reducer
6. Mark the transactions as `applied = true`
7. Write the consolidated value to the target entity's field

If the row can't take the value, its transactions stay pending, and the answer says why.

### Reducers

A reducer defines how values are combined during consolidation.

| Reducer | Formula | Use case |
|:--------|:--------|:---------|
| `Sum` | `current + incoming` | Counters, balances, scores |
| `Max` | `max(current, incoming)` | High scores, peak values |
| `Min` | `min(current, incoming)` | Minimum bids, lowest latency |
| `Count` | `current + 1` | Event counting (ignores value) |
| `Average` | `(current * n + incoming) / (n + 1)` | Running averages |
| `Last` | `incoming` | Last-write-wins timestamps |

The `Sum` reducer is the default and the most common. It's mathematically equivalent to a G-Counter CRDT when all operations are `Add`.

### Sync vs Async mode

| Mode | Behavior | Latency | Consistency |
|:-----|:---------|:--------|:------------|
| **Sync** | Consolidates immediately after each mutation | Higher (write + consolidate) | Strong (read-after-write) |
| **Async** | Queues transaction, background worker consolidates later | Lower (write only) | Eventual (stale reads possible) |

Don't use counters for money: they calculate with floating-point numbers. Use an `UPDATE` in a transaction.

---

## Configuration

### Via `red.config` (declarative)

```sql
-- Register fields for eventual consistency
SET CONFIG 'ec.wallets.fields' = '["balance", "points"]'
SET CONFIG 'ec.wallets.balance.reducer' = 'sum'
SET CONFIG 'ec.wallets.balance.mode' = 'async'
SET CONFIG 'ec.wallets.balance.interval_secs' = '60'
SET CONFIG 'ec.wallets.points.reducer' = 'sum'
SET CONFIG 'ec.wallets.points.mode' = 'sync'
```

The settings are read once, when the server starts. After a checkpoint has moved them to disk, a restart doesn't find them, and the field counts with the defaults again: `sum` and `async`, without a background worker.

### Via Rust API (embedded)

```rust
use reddb::ec::config::{EcFieldConfig, EcReducer, EcMode};

let db = RedDB::open("./data.rdb")?;

let mut config = EcFieldConfig::new("wallets", "balance");
config.reducer = EcReducer::Sum;
config.mode = EcMode::Async;
config.consolidation_interval_secs = 30;
db.ec_register(config);
```

---

## Usage

### HTTP API

For the rows that counters can't change, `add`, `sub` and `set` answer with status 400. `id` is the row's `rid`; `id` and `value` are required.

```bash
# Add 100 to wallet balance
curl -X POST localhost:5000/ec/wallets/balance/add \
  -d '{"id": 42, "value": 100}'

# Subtract 20
curl -X POST localhost:5000/ec/wallets/balance/sub \
  -d '{"id": 42, "value": 20}'

# Set to exact value (overrides previous add/sub)
curl -X POST localhost:5000/ec/wallets/balance/set \
  -d '{"id": 42, "value": 500}'

# Check status (consolidated + pending)
curl localhost:5000/ec/wallets/balance/status?id=42

# Manually trigger consolidation
curl -X POST localhost:5000/ec/wallets/balance/consolidate

# Global EC status
curl localhost:5000/ec/status
```

**Status response:**
```json
{
  "ok": true,
  "consolidated": 130.0,
  "pending_value": 0.0,
  "pending_transactions": 0,
  "has_pending_set": false,
  "field": "balance",
  "collection": "wallets",
  "reducer": "sum",
  "mode": "async"
}
```

### Embedded (Rust)

```rust
let db = RedDB::open("./data.rdb")?;

// Create a wallet
let id = db.row("wallets", vec![
    ("name", Value::Text("Alice".into())),
    ("balance", Value::Float(0.0)),
]).save()?;

// EC operations
db.ec_add("wallets", "balance", id, 100.0)?;
db.ec_add("wallets", "balance", id, 50.0)?;
db.ec_sub("wallets", "balance", id, 20.0)?;

// Check status before consolidation
let status = db.ec_status("wallets", "balance", id.raw());
assert_eq!(status.pending_transactions, 3);

// Consolidate
db.ec_consolidate("wallets", "balance", Some(id.raw()))?;

// Now the balance field is updated
let status = db.ec_status("wallets", "balance", id.raw());
assert_eq!(status.consolidated, 130.0);
assert_eq!(status.pending_transactions, 0);

// flush() first consolidates the fields registered with ec_register()
db.flush()?;
```

### Serverless

The background worker runs during the warm phase. The reclaim operation `"ec_consolidate"` doesn't see fields that are configured in `red.config`. Consolidate them with `POST /ec/{collection}/{field}/consolidate` before the reclaim.

---

## Deployment Mode Comparison

| Feature | Server | Embedded | Serverless |
|:--------|:-------|:---------|:-----------|
| Async consolidation | Background worker thread | Manual (`ec_consolidate`) or on `flush()` | Background worker during warm phase |
| Sync consolidation | Immediate on every mutation | Immediate on every mutation | Immediate on every mutation |
| Auto-consolidate on flush | No | Registered fields | No |
| HTTP API | Refuses rows created with SQL or over HTTP | Not available | Refuses rows created with SQL or over HTTP |
| Persistence | Automatic with WAL | Explicit `flush()` | Explicit reclaim |

---

## Example: Click Counter

```sql
CREATE TABLE urls (slug TEXT PRIMARY KEY, url TEXT, clicks INTEGER)
INSERT INTO urls (slug, url, clicks) VALUES ('home', 'https://example.com', 0)

-- Every visit
UPDATE urls SET clicks = clicks + 1 WHERE slug = 'home'
```

---

## Internals

### Storage model

EC transactions are stored as regular RedDB entities in internal collections. This means they benefit from all existing infrastructure:

- **Persistence**: Transactions survive restarts (paged storage or binary file)
- **CDC**: Transaction creation emits CDC events
- **WAL replication**: Transactions replicate to primary's WAL buffer automatically
- **Backup**: Snapshots include `red_ec_tx_*` collections
- **Indexing**: Transaction collections participate in context index

### Cohort bucketing

Each transaction is assigned a `cohort_hour` string (e.g., `"2025-04-11T14"`) based on its creation timestamp. A consolidation still reads the whole log of the field.

### The SET operation

A `Set` operation acts as a checkpoint. During consolidation, the algorithm finds the last `Set` and discards all prior `Add`/`Sub` operations. This is useful for periodic rebalancing:

```bash
# After many adds and subs, reset to a known value
curl -X POST localhost:5000/ec/wallets/balance/set -d '{"id": 42, "value": 500}'
# All prior pending transactions before this SET are effectively ignored
```

### Idempotency

Consolidation is idempotent. Running it multiple times on the same set of transactions produces the same result because:

1. Transactions are marked `applied = true` after consolidation
2. Subsequent consolidation runs skip applied transactions
3. The consolidated value is deterministic from the transaction ordering
