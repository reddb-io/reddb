# Quickstart: Queues

Hand work to background consumers with at-least-once delivery. The **queue**
model is a semantic layer over a `collection` (the universal container):
messages, consumer groups, and a dead-letter queue for poison messages.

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

Connect with `red connect 127.0.0.1:55055`. To use HTTP instead, POST one statement at a time
to `http://127.0.0.1:5000/query` as JSON, for example `{"query":"QUEUE LEN tasks"}` after you
create the queue. Omit the trailing `;` in HTTP requests.

## 2. Create a queue and a consumer group

The first delivery counts as 1. With `MAX_ATTEMPTS 3` a worker can try the
job twice more. If `NACK` succeeds on delivery 3, RedDB moves the job
to `failed_tasks`. Without `WITH DLQ`, it drops the job. An ACK on the last
delivery still completes the job normally.

```sql
CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 3;
QUEUE GROUP CREATE tasks workers;
```

## 3. Push work

```sql
QUEUE PUSH tasks 'job-1';
QUEUE PUSH tasks 'job-2';
```

## 4. Your first meaningful result

Check the backlog, then deliver the first job to a consumer:

```sql
QUEUE LEN tasks;
QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1;
```

```text
 payload | consumer | delivery_count | delivery_id
---------+----------+----------------+-------------------
 job-1   | worker1  | 1              | <opaque-delivery>
```

Acknowledge the message with
`QUEUE ACK tasks WITH delivery_id = '<opaque-delivery>'` once the work is done,
or it will be redelivered. Treat `delivery_id` as opaque and return it unchanged.

## 5. Run an application worker

The handler below prints `job-2` and the worker acknowledges it. If the
handler throws while it holds the lease, the worker sends a NACK. Here
`retryDelay` sets a five-second wait when another delivery remains. Install
`@reddb-io/client` with npm and save this example as `worker.mjs`.
Run `node worker.mjs` to process the remaining job. You should see `Processing job-2`.

```javascript
import { connect } from '@reddb-io/client'

const db = await connect('http://127.0.0.1:5000')
const worker = db.queue('tasks').consumer({
  consumer: 'worker_1',
  group: 'workers',
  waitMs: 30_000,
  retryDelay: '5s',
  // Keep this comfortably below the queue's LOCK_DEADLINE_MS.
  leaseHeartbeatMs: 10_000,
  async handleMessage(message) {
    console.log('Processing', message.payload)
  },
  // Without this function, the first failed job stops the worker.
  onError(error, message) {
    console.error('job failed', message?.payload, error.message)
  },
})

worker.start()

process.once('SIGTERM', async () => {
  await worker.stop()
  await db.close()
})
```

`QUEUE READ ... WAIT` is a server-side wait, not interval polling. The worker
is sequential by default and only reads the next delivery after ACK/NACK. Give each
worker its own connection and a distinct consumer name, such as `worker_2` for a second pod.
Handlers must be idempotent because delivery is at
least once.

For a job that fails on each of five deliveries, see
[Use a RedDB Server from JavaScript](/guides/javascript-server.md#process-jobs).

## Where to go next

- [Queues & Deques](/data-models/queues.md) — the full queue model
- [Application clients & queue workers](/clients/application-clients.md) — all SDK APIs and lifecycle guarantees
- [Events](/data-models/events.md) — pub/sub over the same engine
- [Event Workflow](/data-models/event-workflow.md) — multi-stage processing
