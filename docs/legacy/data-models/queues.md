# Queues

RedDB includes a built-in message queue with FIFO/LIFO ordering, priority support, consumer groups, and dead-letter queues — no separate RabbitMQ or Redis required.

Every queue operates in one of two modes: **WORK** (task distribution — each message goes to one consumer) or **FANOUT** (broadcast — every consumer gets every message). Choose the mode at creation time; change it at runtime with `ALTER QUEUE SET MODE`.

Queues are also the delivery target for [Events](events.md). A collection
declared with `WITH EVENTS` emits mutation payloads into a queue; queues
themselves cannot emit events, which prevents subscription cycles.

## Quick Start

```sql
-- FANOUT: every subscriber receives every notification independently
CREATE QUEUE notifications FANOUT

-- WORK: each task is claimed by exactly one worker (default mode)
CREATE QUEUE tasks WORK
```

Read from a FANOUT queue — each consumer sees all messages:

```sql
QUEUE READ notifications CONSUMER app_server_1 COUNT 10
QUEUE READ notifications CONSUMER mobile_push  COUNT 10
```

Read from a WORK queue — messages are distributed across workers. Create the group once. In
the single-job `QUEUE ACK` below, substitute the `delivery_id` from the job you finished:

```sql
QUEUE GROUP CREATE tasks workers
QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 5
QUEUE READ tasks GROUP workers CONSUMER worker2 COUNT 5
QUEUE ACK tasks WITH delivery_id = '<delivery_id>'
```

## Batch delivery and ACK

`QUEUE READ ... COUNT N` publishes unkeyed reservations and attempt counters in
blocks of at most 256 messages. Messages with ordering keys retain sequential
reservation so the existing per-key in-flight rule is preserved. Retry/DLQ
transitions retain their existing policy. A large read may span several durable
publications; the whole read is not a single transaction.

Acknowledge multiple messages from one consumer group with:

```sql
QUEUE ACK tasks BATCH GROUP workers ('message-id-1', 'message-id-2')
```

The batch accepts 1 to 256 message IDs returned by `QUEUE READ`. Unknown or
duplicate handles reject the batch before retirement. In autocommit, all
retirements share one WAL publication. With `Strict` or `WalDurableGrouped`,
success waits for durability; other modes retain their configured guarantees.
WORK retires messages and their metadata; FANOUT retires only that group's state.
Inside a transaction, the messages are removed with the `COMMIT`. `ROLLBACK` puts them back
as they were, with the same consumer, deadline and attempts.
Single-message ACK syntax remains supported.

## Joining queued messages with business data

Queue collections participate in ordinary collection joins. For example, if each
message's payload is a recipient email address:

```sql
SELECT q.payload
FROM email_jobs q
JOIN recipients r ON q.payload = r.email
WHERE r.opened = false
```

This is a read-only relevance query: it does not reserve, consume or acknowledge
messages, and can include messages already in flight. Use the collection name
as an ordinary source. The specialized `SELECT ... FROM QUEUE` inspection syntax
does not currently compose directly with JOIN or a FROM subquery.

A relevance result describes the query's visible state. Another transaction can
change `recipients.opened` before a worker acts; this query is not an atomic
"claim only if still relevant" operation. Workers must revalidate relevance and
use the existing delivery/ACK and transaction contracts for their work.

## Queue Modes

| Mode | Delivery | Internal group | Use case |
|------|----------|----------------|----------|
| **WORK** (default) | Each message → exactly one consumer | `_work_default` (shared) | Job queues, task distribution, ordered processing |
| **FANOUT** | Each message → all consumers independently | `_fanout_<consumer>` (per consumer) | Notifications, event broadcast, cache invalidation |

### WORK semantics

- All consumers share one implicit consumer group (`_work_default`).
- A message delivered to `worker1` is invisible to `worker2` until it times out or is NACK'd.
- Acknowledgment removes the message for all consumers.

### FANOUT semantics

- Each unique `CONSUMER` name gets its own implicit group (`_fanout_<name>`).
- A message acknowledged by `consumer_A` remains pending for `consumer_B`.
- Dead-letter quota is tracked per group — one slow consumer cannot block another.
- A consumer that never reads accumulates messages until TTL or DLQ limits apply.

## Comparison with Other Systems

| Feature | RedDB WORK | RedDB FANOUT | RabbitMQ | Apache Pulsar | Kafka |
|---------|-----------|-------------|----------|---------------|-------|
| Competing consumers | Yes (built-in) | No | Yes (round-robin) | Yes (shared subscription) | Yes (consumer group) |
| Broadcast to all | No | Yes (implicit) | Via fanout exchange | Via exclusive subscription | Via separate consumer groups |
| SQL interface | Yes | Yes | No | No | No |
| Schema-aware filtering | Yes (`WHERE`) | Yes (`WHERE`) | Limited (headers) | Limited | No |
| DLQ | Yes | Yes (per group) | Yes | Yes | No (manual) |
| Priority ordering | Yes (`PRIORITY`) | Yes (`PRIORITY`) | Yes | Yes | No |
| Mode change at runtime | `ALTER QUEUE SET MODE` | `ALTER QUEUE SET MODE` | No | No | No |

## Creating a Queue

```sql
-- WORK mode (default) — explicit or implicit
CREATE QUEUE tasks
CREATE QUEUE tasks WORK

-- FANOUT mode
CREATE QUEUE notifications FANOUT

-- Bounded queue (stops accepting when full, see "Size limit")
CREATE QUEUE tasks MAX_SIZE 10000

-- With message TTL (messages expire after 24 h)
CREATE QUEUE events WITH TTL 24h

-- Priority queue (the priority is ignored for now, see "Priority Queues")
CREATE QUEUE urgent_tasks PRIORITY

-- If the third delivery fails, move the job to failed_tasks
CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 3

-- Keep deliveries in memory only, see "Deliveries after a restart"
CREATE QUEUE tasks WORK LEASE_DURABILITY VOLATILE

-- Combined: bounded FANOUT queue with TTL
CREATE QUEUE updates FANOUT MAX_SIZE 50000 WITH TTL 1h
```

## Changing Mode at Runtime

```sql
ALTER QUEUE notifications SET MODE WORK
ALTER QUEUE tasks SET MODE FANOUT
```

**In-flight semantics**: messages already pending (delivered but not yet acknowledged) drain with the **old** mode. New reads after the `ALTER` use the **new** mode. The engine emits a warning in the audit log when pending messages exist at switch time.

After switching a FANOUT queue to WORK, per-consumer groups (`_fanout_*`) remain in storage but new reads route through `_work_default`. After switching WORK to FANOUT, the existing `_work_default` group stops receiving new reads; new consumer names get `_fanout_<name>` groups.

## Push / Pop

### Push (enqueue)

```sql
-- Push to back (FIFO enqueue, default)
QUEUE PUSH tasks {"job":"process","id":123}
QUEUE RPUSH tasks {"job":"process","id":456}

-- Push to front (deque / urgent)
QUEUE LPUSH tasks {"urgent":true}

-- Push with priority (priority queues only)
QUEUE PUSH urgent_tasks {"job":"deploy"} PRIORITY 10

-- Push with an ordering key for grouped FIFO-per-entity delivery
QUEUE PUSH tasks {"job":"invoice","account_id":"acct_123"} KEY 'acct_123'

-- Delayed delivery (relative): message is durable and inspectable
-- but not deliverable until 30 s after push.
QUEUE PUSH tasks {"job":"reminder"} DELAY 30s

-- Delayed delivery (absolute): message becomes deliverable at the
-- given unix-ms instant. A past timestamp is equivalent to no delay.
QUEUE PUSH tasks {"job":"reminder"} AVAILABLE AT 1735689600000
```

On a `FANOUT` queue, once a group has finished a message, `LPUSH` puts the message behind the
others, and every group gets it.

#### Delayed availability vs. TTL

`DELAY` / `AVAILABLE AT` and `WITH TTL` (on `CREATE QUEUE`) are
independent dimensions of a message's lifetime:

* **Availability** (`DELAY` / `AVAILABLE AT`) — the *earliest* time a
  message can be returned by `QUEUE READ`, `QUEUE POP`, or
  `QUEUE READ ... WAIT`. Before its availability time the message
  stays in the queue and surfaces through inspection
  (`SELECT ... FROM QUEUE <name>`, `QUEUE PEEK`) with its
  `available_at` projection column populated, but no consumer can
  receive it.
* **TTL** (`WITH TTL` on `CREATE QUEUE`) — the *latest* time a
  message may live before it is eligible to be expired.

A delayed message is delivered the next time a reader runs after its
availability instant has passed. `QUEUE READ ... WAIT <duration>`
honours `DELAY` natively — a parked waiter wakes when the message
becomes due, capped by the caller's `WAIT` budget.

### Ordering keys

`QUEUE PUSH ... KEY '<key>'` serializes grouped delivery for messages with the
same key. For each `(consumer group, key)`, RedDB returns at most one pending
delivery at a time; later messages with that key are skipped until the pending
message is ACKed. Messages with different keys, and keyless messages, continue
to deliver normally.

Use one ordering key per entity when you need FIFO processing for that entity:
for example, use `KEY 'acct_123'` for all jobs that mutate account `acct_123`
instead of creating one queue or one consumer per account. In FANOUT queues each
consumer group serializes the key independently, so one group's in-flight
message does not block another group.

Ordering keys apply only to grouped delivery (`QUEUE READ` plus ACK/NACK).
Raw deque pops (`QUEUE POP`, `LPOP`, `RPOP`) intentionally stay outside the
ordering guarantee; mixing POP consumers with keyed grouped consumers can
observe or remove messages without respecting key serialization.

Ordering keys cannot be combined with `DELAY` / `AVAILABLE AT`, and priority
queues reject keyed pushes because delayed and priority delivery both reorder
messages by definition.

### Pop (dequeue)

```sql
-- Pop from front (FIFO, default)
QUEUE POP tasks
QUEUE LPOP tasks

-- Pop from back (LIFO / stack)
QUEUE RPOP tasks

-- Pop multiple
QUEUE POP tasks COUNT 5
```

### Peek (read without removing)

```sql
QUEUE PEEK tasks
QUEUE PEEK tasks 5
```

### Queue metadata

```sql
QUEUE LEN tasks        -- message count
TRUNCATE QUEUE tasks   -- remove all messages (canonical DDL)
QUEUE PURGE tasks      -- backward-compatible alias for TRUNCATE QUEUE
```

## Consumer Groups

Consumer groups give explicit, named tracking of delivery and acknowledgment state. In WORK mode you usually rely on the implicit `_work_default` group; explicit groups are useful when multiple independent application tiers each need to consume the entire queue independently (functionally equivalent to FANOUT but with granular group names).

### Setup

```sql
CREATE QUEUE orders WORK
QUEUE GROUP CREATE orders billing
QUEUE GROUP CREATE orders fulfillment
```

### Read as a consumer

```sql
QUEUE READ orders GROUP billing     CONSUMER invoice_svc COUNT 10
QUEUE READ orders GROUP fulfillment CONSUMER warehouse_1 COUNT 10
```

A job stays with its worker until the worker acknowledges it, sends a `NACK` or loses
the lease. If the worker crashes, another worker can take the job after the deadline
as long as a delivery remains.

### Acknowledgment

Choose one command for each job. Use the `delivery_id` from the latest read or
claim, even if you have already handled the same payload.

```sql
-- The job succeeded
QUEUE ACK orders WITH delivery_id = '<delivery_id>'

-- The job failed
QUEUE NACK orders WITH delivery_id = '<delivery_id>'

-- The job failed. Wait 30 seconds if another delivery is allowed
QUEUE NACK orders WITH delivery_id = '<delivery_id>' WITH DELAY 30s
```

## Retry policy

On a `WORK` queue, `MAX_ATTEMPTS` includes the first delivery. Set it to
`1` to allow a single delivery or `3` to allow the first delivery and up to
two retries. Each `QUEUE READ` that hands out the job and each successful
`QUEUE CLAIM` use one delivery. A `NACK` reports failure for that delivery.
The count increases when a worker receives the job again.

```sql
CREATE QUEUE failed_jobs WORK
CREATE QUEUE jobs WORK MAX_ATTEMPTS 3 WITH DLQ failed_jobs
QUEUE GROUP CREATE jobs workers
QUEUE PUSH jobs 'job'
```

Read one job at a time. For each failed delivery, copy its `delivery_id`
into the second statement.

```sql
QUEUE READ jobs GROUP workers CONSUMER w COUNT 1
QUEUE NACK jobs WITH delivery_id = '<delivery_id>'
```

| `delivery_count` on the read | After the NACK succeeds |
| --- | --- |
| 1 | The job is available again. The next delivery is 2. |
| 2 | The job is available again. The next delivery is 3. |
| 3 | The original payload goes to `failed_jobs`. There is no fourth delivery from `jobs`. |

Without `WITH DLQ`, the last NACK drops the job. An ACK completes the job
on any delivery, including the last one. Retries are immediate by default.
For a pause between deliveries, add `RETRY_DELAY 2s` when you create the
queue or run `ALTER QUEUE jobs SET RETRY_DELAY 5s` to set a five-second delay.

`QUEUE NACK ... WITH DELAY <duration>` overrides the queue default
for one failure. The override is treated as a write action:
clients connected with `Role::Read` are refused; `Write` and
`Admin` succeed. Embedded callers (no auth identity attached) are
trusted.

Routine retries are visible through the
`queue_nacked_total{outcome=retry|dlq|drop}` metric — they do not
write to the audit log. Significant overrides (≥ 60 s, or any
override that lands on a DLQ promotion or drop) emit a
`queue/nack/override` audit event so operators see decisions that
re-shape operational risk.

### Size limit

`MAX_SIZE` is exact while one connection writes. A write doesn't count messages that other
connections are still writing, so with several writers the queue can hold more. Usually that
is one message more for each other writer. But it is a whole batch, or all messages of an
open transaction, if that is what the other writer adds.

### Deliveries after a restart

`LEASE_DURABILITY` decides whether the server stores who has received a message
and how often. Pushed and acknowledged messages are stored in both modes.

| After a restart | `DURABLE` (default) | `VOLATILE` |
|---|---|---|
| Messages that were pushed and not acknowledged | kept | kept |
| Acknowledged messages | stay removed | stay removed |
| Messages that a worker had received | stay with that worker until its deadline | available to every worker at once |
| `delivery_count` and `attempts` on the next WORK delivery | continue | start again at 1 |

With durable leases, a restart after the first successful NACK leaves the
next delivery at 2. Restart after the second NACK and the next delivery is 3.
After the third NACK in the [example above](#retry-policy), the source stays
empty. A restart while a worker still holds a lease is different. The lease
remains in effect until its deadline.

`VOLATILE` saves a write to disk for every delivery. Use it when a message may
be processed twice, and note that `MAX_ATTEMPTS` starts again too: a message
that always fails can be delivered more than `MAX_ATTEMPTS` times if the server
restarts in between.

After a restart, read the messages again. Don't use a `delivery_id` that a
`VOLATILE` queue issued before.

Choose the setting when you create the queue:

```sql
CREATE QUEUE jobs WORK MAX_ATTEMPTS 5 LEASE_DURABILITY VOLATILE
```

If you change it later, messages that a worker has received and not acknowledged
are treated differently in each direction:

- **From `VOLATILE` to `DURABLE`:** they are delivered again, and an `ACK` for the
  earlier delivery fails. A message can be processed twice.
- **From `DURABLE` to `VOLATILE`, on a `WORK` queue:** they come back after their deadline. The
  worker can acknowledge them until then with `QUEUE ACK … BATCH`.

### Pending messages

```sql
QUEUE PENDING orders GROUP billing
QUEUE CLAIM   orders GROUP billing CONSUMER invoice_svc_2 MIN_IDLE 60000
```

## Blocking reads — `QUEUE READ … WAIT`

By default `QUEUE READ` is non-blocking: it returns whatever is immediately
available (possibly nothing) and the caller polls again. `WAIT <duration>`
turns a read into a **blocking long-poll** — the caller parks until a message
arrives, the wait budget elapses, or the wait is cancelled — so a worker can
follow new work without a busy-poll loop. This is the live queue-wait primitive
from [PRD #718](https://github.com/reddb-io/reddb/issues/718).

### Syntax

```
QUEUE READ <queue> [GROUP <group>] CONSUMER <consumer> [COUNT <n>] [WAIT <duration>]
```

`WAIT` is the optional trailing clause of `QUEUE READ`. It is **only** valid on
`QUEUE READ`; attaching it to `QUEUE POP` or `QUEUE PEEK` is a parse error that
names the offending command (`QUEUE POP does not support WAIT; use QUEUE READ …
WAIT <duration>`). A bare `WAIT` with no duration is also a parse error.

```sql
-- Block up to 30 seconds for one message on a WORK queue
QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1 WAIT 30s

-- Block up to 500 ms for up to 5 FANOUT messages
QUEUE READ notifications CONSUMER mobile_push COUNT 5 WAIT 500ms
```

Each delivered row contains `message_id`, the opaque server-issued
`delivery_id`, `payload`, `consumer`, `delivery_count`, and `attempts`. ACK or
NACK with `delivery_id`; do not substitute `message_id` or reconstruct the
handle:

```sql
QUEUE ACK tasks WITH delivery_id = '<delivery_id>'
QUEUE NACK tasks WITH delivery_id = '<delivery_id>' WITH DELAY 5s
QUEUE EXTEND tasks WITH delivery_id = '<delivery_id>'
```

`delivery_id` is the same string on HTTP, RedWire, gRPC, Postgres-wire, and
embedded execution. Adding it to the read projection is wire-compatible with
legacy consumers that still use `(queue, group, message_id)` during the
deprecation window.

`QUEUE EXTEND` refreshes an active delivery's visibility deadline. The new
deadline is always derived from the queue's current `LOCK_DEADLINE_MS` policy;
clients cannot choose an unbounded extension. A stale, already ACKed/NACKed, or
wrong-queue handle fails. Once an extension fails, a worker must assume it no
longer owns the delivery and must not ACK or NACK it.

#### Duration grammar

A `WAIT` duration is a number followed by an optional unit:

| Unit suffix        | Meaning      |
|--------------------|--------------|
| `ms`               | milliseconds |
| `s`, `sec`, `secs` | seconds      |
| `m`, `min`, `mins` | minutes      |
| `h`, `hr`, `hrs`   | hours        |
| `d`, `day`, `days` | days         |

The number may be fractional (`WAIT 1.5s`). A bare number with **no unit is
interpreted as seconds** — `WAIT 5` means five seconds, and `WAIT 0` is an
immediate, effectively non-blocking read. This is the same duration grammar used
by `DELAY`, `RETRY_DELAY`, and `WITH TTL`.

### Timeout & outcomes

A blocking read resolves in exactly one of three ways:

| Outcome       | What happened | What the caller sees |
|---------------|---------------|----------------------|
| **delivered** | Work was available on the first probe, or a producer woke the parked waiter before the budget elapsed. | The matching messages — same shape as a non-blocking `QUEUE READ`. |
| **timeout**   | The wait budget elapsed with no delivery (*natural expiry*). | An **empty result** — not an error. The worker simply loops and reads again. |
| **cancelled** | The wait was cancelled out from under the caller (server shutdown drain, or a client cancel where the transport wires it). | An **explicit error** (`QUEUE READ WAIT cancelled`) — never a fake empty timeout. |

The distinction between *timeout* (empty result) and *cancellation* (error) is
load-bearing: a worker that gets an empty result knows the queue is simply idle
and re-reads; a worker that gets a cancellation error knows the server is going
away and should stop, not retry. `WAIT` always runs a non-blocking probe first,
so an immediately-available read returns instantly and never parks.

The server checks the reader's rights before every delivery, not only when the
wait starts. If the reader can no longer read the queue, or its user was deleted,
disabled or changed, the next message ends the wait with an error. The message
stays in the queue for other readers, and its attempt count doesn't change. This
also applies to RedWire queue subscriptions, which end within a few seconds even
if no message arrives. A subscription doesn't start again on its own.

### Maximum wait cap

`WAIT` budgets are capped by `queue.max_wait_ms` in `red.config` (default **60000**,
i.e. 60 s). A request whose `WAIT` exceeds the active cap is **rejected
immediately**, before any waiter is registered, with an error that names both the
config key and the active cap value. Tighten or relax the cap at runtime — see
[Configuration](#configuration).

```sql
SET CONFIG queue.max_wait_ms = 5000
QUEUE READ tasks GROUP workers CONSUMER w1 WAIT 999h
-- error: WAIT 999h exceeds queue.max_wait_ms (5000); no waiter registered
```

### Autocommit only — no `WAIT` inside a transaction

`QUEUE READ … WAIT` is **rejected inside an explicit `BEGIN`/`COMMIT`
transaction**. A parked reader inside a transaction would hold its
transaction-local state hostage to a producer that cannot make progress until
the reader commits or rolls back — a self-inflicted deadlock. The wait is
therefore autocommit-only.

```sql
BEGIN
QUEUE READ tasks GROUP workers CONSUMER w1 WAIT 10s
-- error: QUEUE READ WAIT is autocommit-only (not allowed in an explicit transaction)
ROLLBACK

-- A non-blocking QUEUE READ (no WAIT) inside a transaction is still fine.
BEGIN
QUEUE READ tasks GROUP workers CONSUMER w1 COUNT 1
COMMIT
```

### Cancellation semantics per transport

Cancellation always surfaces as an **explicit error** carrying the message
`QUEUE READ WAIT cancelled` — the wire framing differs, the outcome does not.
Today the cancellation primitive that reaches a parked waiter is the
**server-side registry drain** (`cancel_all`, fired on shutdown). The runtime
executes a `WAIT` synchronously inside the connection's task, so a client-driven
disconnect/cancel is not yet observed until the read returns; per-connection
disconnect→cancel wiring is a documented follow-up on every transport. The
*outcome contract* below is what each transport guarantees regardless of how the
cancel is triggered:

| Transport         | timeout (natural expiry)        | over-cap rejection             | cancellation                                  |
|-------------------|---------------------------------|--------------------------------|-----------------------------------------------|
| **HTTP**          | `200 OK`, empty `records`       | `400` naming the cap key/value | `400` with `QUEUE READ WAIT cancelled`        |
| **RedWire**       | empty `Result` frame            | error frame                    | error frame (`Cancelled` outcome)             |
| **gRPC**          | reply with `record_count = 0`   | `Status` error naming the cap  | `Status` error `QUEUE READ WAIT cancelled`    |
| **Postgres-wire** | `SELECT 0`, zero `DataRow`s     | `ErrorResponse` naming the cap | `ErrorResponse` `QUEUE READ WAIT cancelled`   |

> Postgres-wire carries the RedDB queue-wait behaviour directly — it does **not**
> map `QUEUE READ … WAIT` onto PG `LISTEN`/`NOTIFY`, which is the separate
> [ephemeral notification primitive](notifications.md).

### Transport consistency promise

`QUEUE READ … WAIT` ships over all four transports — HTTP, RedWire, gRPC, and
Postgres-wire — with the **same semantic result shape**. Switching wires does
not change worker behaviour: an empty result on timeout, an explicit error on
cancellation, and an explicit error above the wait cap are identical guarantees
on every transport (only the framing differs, per the table above). See the
[Event Workflow transport matrix](event-workflow.md#transport-availability).

### Examples across transports

The same blocking read — *wait up to 30 s for one task* — on each transport:

```sql
-- RedWire / embedded / SQL (CLI, drivers): issue the statement directly
QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1 WAIT 30s
```

```bash
# HTTP
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query":"QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1 WAIT 30s"}'
```

```bash
# gRPC (grpcurl)
grpcurl -plaintext \
  -d '{"query":"QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1 WAIT 30s"}' \
  127.0.0.1:55055 reddb.v1.RedDb/Query
```

```sql
-- Postgres-wire (psql): run the statement as a simple query
-- psql -h 127.0.0.1 -p 5432 -U reddb reddb
QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1 WAIT 30s;
```

> These are documentation snippets, not a runnable harness. The behaviour they
> illustrate is pinned end-to-end by the per-transport WAIT smokes
> (`queue_read_wait_http_smoke`, `redwire_queue_read_wait_smoke`,
> `queue_read_wait_grpc_smoke`, `queue_read_wait_pg_wire_smoke`).

Wait-path observability — the park/wake/timeout/cancel counters and the duration
histogram — is documented in the **Telemetry — `/metrics`** section below.

## Priority Queues

```sql
CREATE QUEUE alerts PRIORITY

QUEUE PUSH alerts {"level":"info"}     PRIORITY 1
QUEUE PUSH alerts {"level":"warning"}  PRIORITY 5
QUEUE PUSH alerts {"level":"critical"} PRIORITY 10

-- Should return critical → warning → info. See the warning below.
QUEUE POP alerts
QUEUE POP alerts
QUEUE POP alerts
```

> [!WARNING]
> **The priority is ignored for now.** `QUEUE POP`, `READ` and `PEEK` return the
> messages in the order they arrived. For urgent messages, use a second queue that
> your workers read first, or put them at the front with `QUEUE LPUSH`.

## Dead-Letter Queue

In the [retry example](#retry-policy), a NACK on delivery 3 moves the job to
`failed_jobs`. An ACK on delivery 3 completes it in `jobs`. Check both queues
after the last NACK. The source should be empty and the original payload
should appear once in the destination.

```sql
QUEUE LEN jobs
QUEUE PEEK failed_jobs 2
```

A `FANOUT` queue counts failed leases separately for each group. One group
can exhaust its deliveries while another group can still read the message.

### Inspect and replay DLQ messages

Inspect the destination without taking a lease. The new entry starts with
`attempts = 0` in `failed_jobs`. Its first delivery from that queue is numbered
1, regardless of how often a worker received it in `jobs`.

```sql
SELECT id, payload, attempts, last_error, enqueued_at
FROM QUEUE failed_jobs
LIMIT 50
```

Queue projection columns are `id`, `payload`, `priority`, `attempts`, `last_error`, `enqueued_at`, `available_at`, `key`, `dlq`, and `tenant`.

Once you have corrected the cause of the failure, move one job back to
the source queue. This example assumes `failed_jobs` holds only the example job.

```sql
QUEUE MOVE FROM failed_jobs TO jobs LIMIT 1
```

`QUEUE MOVE` snapshots eligible source messages, applies the optional predicate, then removes from the source and appends to the destination as one replay operation. If the destination cannot accept the selected batch, the source remains unchanged. A `WHERE` clause requires an explicit `LIMIT`; without `WHERE`, the default limit is one message. Each committed move emits a `queue/move` audit event with source, destination, selected count, and committed count.

A user with an access policy needs `queue:dlq:move` on the source queue and `queue:enqueue` on the target queue.
The dead letter queue in `CREATE QUEUE` and `ALTER QUEUE` needs `queue:enqueue` too, and `create` if it doesn't exist yet.

## Tenancy and row policies

A queue can be shared by several tenants. Name the field of the message that
holds the tenant:

```sql
ALTER TABLE jobs ENABLE TENANCY ON (payload.tenant)
```

Or write [row policies](../security/rls.md) for its messages with
`CREATE POLICY ... ON jobs` and enable them with
`ALTER TABLE jobs ENABLE ROW LEVEL SECURITY`.

Every queue command then acts only on messages that the logged-in user may see:

- `PEEK`, `LEN`, `READ`, `POP`, `CLAIM`, `PENDING`, `PURGE` and `MOVE` skip the
  other messages and leave them in the queue.
- `ACK`, `NACK` and `EXTEND` on another tenant's delivery answer as if it did
  not exist.
- `POP`, `PURGE`, `MOVE` and `ACK` also need the `DELETE` policy, and `PUSH` and
  the destination of `MOVE` need the `INSERT` policy. `MOVE` moves all of the
  selected messages or none.
- With tenancy, `PUSH` adds the user's tenant to an object that lacks the field.
  It refuses a message of another tenant, and one that is not an object.
- A `DEDUP` key belongs to its tenant. Two tenants can use the same key.
- `QUEUE GROUP SEEK` needs an administrator without a tenant.
- `TRUNCATE QUEUE` removes every message.

**A dead-letter queue needs its own tenancy or policies.** The server moves
exhausted messages there whatever their tenant, so without them everyone who can
read the dead-letter queue sees the messages of every tenant.

## Delivery Guarantees

- **At-least-once delivery**: unacknowledged messages reappear after crash recovery.
- **Consumer group tracking**: per-consumer delivery state with NACK/claim support.
- **Ordering keys**: grouped consumers receive at most one pending delivery per `(group, key)`.
- **WAL integration**: push/pop/ack are durable via write-ahead log.

## Configuration

Server-side knobs that govern queue behaviour live under `red.config` and are
mutable at runtime via `SET CONFIG`.

| Key | Default | Effect |
|-----|---------|--------|
| `queue.max_wait_ms` | `60000` (60s) | Maximum budget the runtime will honour on `QUEUE READ … WAIT <duration>`. Requests above the cap are rejected immediately with an error that names the active cap; no waiter is registered. `WAIT` is also rejected inside an explicit `BEGIN`/`COMMIT` transaction — the wait is autocommit-only. |

```sql
-- Tighten the cap to 5 seconds for an operator-controlled deployment
SET CONFIG queue.max_wait_ms = 5000
```

## Telemetry — `/metrics`

The `/metrics` endpoint exposes Prometheus series for queue activity. Wait-path
series (slice D of PRD #718) cover the `QUEUE READ … WAIT <duration>` park
lifecycle. Labels are `(queue, scope)` where `scope` is the wait registry
namespace — empty in the single-tenant default.

| Series | Type | Labels | When it increments |
|--------|------|--------|--------------------|
| `queue_wait_started_total` | counter | `queue`, `scope` | A WAIT call's first non-blocking probe returned empty and the caller entered the park loop. |
| `queue_wait_woken_total` | counter | `queue`, `scope` | The lifecycle resolved by a notify followed by a successful re-probe (a message was delivered). |
| `queue_wait_timed_out_total` | counter | `queue`, `scope` | The WAIT budget elapsed without a delivery; the call returned an empty projection. |
| `queue_wait_cancelled_total` | counter | `queue`, `scope` | The wait registry was cancelled (shutdown drain) before the lifecycle resolved. |
| `queue_wait_duration_ms` | histogram | `queue`, `scope` | Wall-clock started→resolved duration, in milliseconds. Buckets: `10, 50, 100, 500, 1000, 5000, 30000, 60000, +Inf`. |

Each `queue_wait_started_total` increment pairs 1:1 with exactly one terminal
outcome (`woken`, `timed_out`, `cancelled`) and one histogram observation.
Immediate-available reads bypass the park loop entirely and do not touch any of
these series.

Normal wait outcomes (timeout, wake, cancellation) are **not** operator events
— they emit no audit log entries and trigger no operator-event notifications.

## Introspection

```sql
-- List all queues with their mode
SHOW QUEUES

-- Full metadata including queue_mode column
SELECT name, queue_mode, entities FROM red.collections WHERE model = 'queue'
```

The `queue_mode` column in `red.collections` reports `fanout` or `work` for queue collections and `NULL` for all other models. See [`docs/reference/red-schema.md`](../reference/red-schema.md#redcollections) for the full `red.collections` schema.

## Conformance Corpus

The cases below document expected parser and runtime behaviour.

### CREATE — basic forms

```sql
-- [C-01] Default mode is WORK
CREATE QUEUE jobs
-- result: queue 'jobs' created, mode = work

-- [C-02] Explicit WORK
CREATE QUEUE jobs WORK
-- result: queue 'jobs' created, mode = work

-- [C-03] Explicit FANOUT
CREATE QUEUE notifications FANOUT
-- result: queue 'notifications' created, mode = fanout

-- [C-04] FANOUT with MAX_SIZE
CREATE QUEUE events FANOUT MAX_SIZE 5000
-- result: queue 'events' created, mode = fanout, max_size = 5000

-- [C-05] WORK with DLQ and max attempts
CREATE QUEUE tasks WORK WITH DLQ dead_tasks MAX_ATTEMPTS 5
-- result: queue 'tasks' created, mode = work, dlq = 'dead_tasks', max_attempts = 5
```

### ALTER — mode change

```sql
-- [C-06] WORK → FANOUT
CREATE QUEUE q WORK
ALTER QUEUE q SET MODE FANOUT
-- result: subsequent reads use per-consumer fanout groups
-- audit log: no warning (no in-flight messages)

-- [C-07] FANOUT → WORK with in-flight messages
-- setup: CREATE QUEUE q FANOUT; QUEUE PUSH q '{"x":1}'; QUEUE READ q CONSUMER c1 COUNT 1
ALTER QUEUE q SET MODE WORK
-- result: mode switched; audit log WARN "1 in-flight messages will drain with old mode"
-- after drain: new reads via _work_default

-- [C-08] ALTER on non-existent queue
ALTER QUEUE no_such_queue SET MODE FANOUT
-- result: error "queue 'no_such_queue' not found"
```

### SHOW QUEUES / red.collections

```sql
-- [C-09] queue_mode reflected in red.collections
CREATE QUEUE n FANOUT
SELECT queue_mode FROM red.collections WHERE name = 'n'
-- result: "fanout"

-- [C-10] SHOW QUEUES lists both modes
CREATE QUEUE a WORK
CREATE QUEUE b FANOUT
SHOW QUEUES
-- result: rows for a (work) and b (fanout) present
```

### Edge cases

```sql
-- [C-11] Duplicate CREATE
CREATE QUEUE tasks
CREATE QUEUE tasks
-- result: second statement errors "already exists" (no IF NOT EXISTS)

-- [C-12] FANOUT: independent delivery per consumer
CREATE QUEUE n FANOUT
QUEUE PUSH n '{"msg":1}'
QUEUE READ n CONSUMER c1 COUNT 1  -- returns msg
QUEUE READ n CONSUMER c2 COUNT 1  -- also returns msg (independent)

-- [C-13] WORK: single delivery
CREATE QUEUE t WORK
QUEUE PUSH t '{"job":1}'
QUEUE READ t GROUP workers CONSUMER w1 COUNT 1  -- returns job
QUEUE READ t GROUP workers CONSUMER w2 COUNT 1  -- returns nothing (already claimed)

-- [C-14] Mode persists across restart (stored in queue meta)
CREATE QUEUE persistent FANOUT
-- restart server
SELECT queue_mode FROM red.collections WHERE name = 'persistent'
-- result: "fanout"
```

## Transport availability

`QUEUE PUSH`, `QUEUE READ`, `QUEUE ACK`, `QUEUE NACK`, delayed messages
(`DELAY` / `AVAILABLE AT`), retry policy (`RETRY_DELAY` / `WITH DLQ`), and the
live wait form `QUEUE READ ... WAIT <duration>` are available over HTTP,
RedWire, gRPC, and Postgres-wire with the same semantic result shape on every
transport. PG-wire carries RedDB queue wait — it does **not** map queue wait
onto PG-like `LISTEN` / `NOTIFY`, which targets the separate
[ephemeral notification primitive](notifications.md). See
[Event Workflow](event-workflow.md#transport-availability) for the full matrix.

## See Also

- [Event Workflow](event-workflow.md) — choosing between queues, streams, and notifications
- [Notifications](notifications.md) — ephemeral, tenant-scoped pub / sub
- [Streams](streams.md) — durable append-only logs with per-consumer offsets
- [Key-Value](key-value.md) — simple key-value storage
- [Time-Series](timeseries.md) — time-stamped metric data
- [`red.collections` schema reference](../reference/red-schema.md#redcollections)
