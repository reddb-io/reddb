# Use a RedDB Server from JavaScript

How to connect from Node.js, read and write, change rows together, load many rows and process jobs.

Start with an empty local database. The examples use HTTP on port 5000 and RedWire on port 5050.
Set `REDDB_PASSWORD` to the password for the `admin` account. Copy the JavaScript blocks into
`example.mjs` in order and run `node example.mjs`. For a database inside your own program, see the
[JavaScript and TypeScript driver](./javascript-typescript-driver.md).

```bash
npm install @reddb-io/client
```

## Connect

```js
import { connect } from '@reddb-io/client'

const username = 'admin'
const password = process.env.REDDB_PASSWORD

const db = await connect('http://localhost:5000', { auth: { username, password } })
```

With a token, use `auth: { token: process.env.REDDB_TOKEN }`. Without a login on the server, leave
out `auth`.

Which address should you use?

| | `http://` | `red://` |
|---|---|---|
| Good for | web servers, workers, ordinary queries | transactions, [vectors in batches](../data-models/vectors.md) |
| Several queries at once | run at the same time | run one after the other on each connection |
| After a restart of the server | the next query works again | open a new connection |
| `db.transaction()` | not possible | works |

Open the connection once when your program starts, not for every request.

## Read and write

```js
await db.query('CREATE TABLE accounts (id INT PRIMARY KEY, owner TEXT, cents INT)')

await db.query('INSERT INTO accounts (id, owner, cents) VALUES ($1, $2, $3), ($4, $5, $6)', [
  1, 'Ann', 5000,
  2, 'Ben', 0,
])

const { rows } = await db.query('SELECT id, owner FROM accounts WHERE cents >= $1', [1000])
console.log(rows) // [ { id: 1, owner: 'Ann' } ]
```

Always send values as parameters, never as a part of the SQL text.

## Change rows together

Use a `red://` connection. `transaction()` commits when your function ends, and rolls back when it
throws an error:

```js
const openForTransactions = () => connect('red://localhost:5050', {
  auth: { username, password, loginUrl: 'http://localhost:5000/auth/login' },
})

async function transfer(from, to, cents) {
  if (!Number.isSafeInteger(cents) || cents <= 0) throw new Error('Invalid amount')
  const connection = await openForTransactions()
  try {
    await connection.transaction(async (tx) => {
      const { rows } = await tx.query('SELECT id, cents FROM accounts WHERE id IN ($1, $2)', [from, to])
      if (rows.length !== 2) throw new Error('Choose two different accounts that exist')
      const sender = rows.find((row) => row.id === from)
      if (sender.cents < cents) throw new Error('Not enough money')
      await tx.query('UPDATE accounts SET cents = cents - $1 WHERE id = $2', [cents, from])
      await tx.query('UPDATE accounts SET cents = cents + $1 WHERE id = $2', [cents, to])
    })
  } finally {
    await connection.close()
  }
}

await transfer(1, 2, 2000)
await transfer(1, 2, 9000).catch((error) => console.log(error.message)) // Not enough money
```

- **Set `loginUrl` if your login endpoint differs from `https://<host>/auth/login`.** This local
  example uses HTTP on port 5000. See [connection strings](../clients/connection-strings.md).
- **One transaction at a time for each connection.** While it is open, every query on the same
  connection belongs to it. The example opens a connection for each transfer. If you have many,
  keep some connections open and use each for one transaction at a time.
- Do slow work, such as a call to another service, before or after the transaction.

Concurrent changes to the same row can cause a `serialization conflict`. The failed transaction
changes nothing. Retry the whole transaction so it reads the new balances.

```js
async function withRetry(change, attempts = 5) {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await change()
    } catch (error) {
      if (attempt === attempts || !error.message.includes('serialization conflict')) throw error
    }
  }
}

await Promise.all([
  withRetry(() => transfer(1, 2, 100)),
  withRetry(() => transfer(2, 1, 50)),
])
```

## Load many rows

Send about 100 rows in one statement:

```js
async function insertAccounts(accounts) {
  for (let start = 0; start < accounts.length; start += 100) {
    const batch = accounts.slice(start, start + 100)
    const values = batch.map((_, i) => `($${3 * i + 1}, $${3 * i + 2}, $${3 * i + 3})`).join(', ')
    const params = batch.flatMap(({ id, owner, cents }) => [id, owner, cents])
    await db.query(`INSERT INTO accounts (id, owner, cents) VALUES ${values}`, params)
  }
}

await insertAccounts(Array.from({ length: 5000 }, (_, i) => ({ id: i + 3, owner: `User ${i}`, cents: 100 })))
```

## Process jobs

A `WORK` queue gives a job to one worker at a time. The worker sends an ACK when
your function succeeds. If the function throws while the worker holds the lease,
the worker sends a NACK with the current `delivery_id`. The server decides
whether to deliver the job again.

```js
await db.query('CREATE QUEUE emails_failed')
await db.query('CREATE QUEUE emails WORK WITH DLQ emails_failed MAX_ATTEMPTS 5')
await db.query('QUEUE GROUP CREATE emails senders')

const worker = db.queue('emails').consumer({
  group: 'senders',
  consumer: 'sender_1',
  concurrency: 4,
  waitMs: 5000,
  async handleMessage(message) {
    if (!message.payload.to) {
      console.log('missing address, delivery', message.delivery_count)
      throw new Error('no address')
    }
    console.log('send an email to', message.payload.to)
  },
  onError(error, message) {
    console.error('failed', message?.payload, error.message)
  },
})
worker.start()

await db.queue('emails').push({ to: 'ann@example.com' })
await db.queue('emails').push({ subject: 'Hello' })
```

- **Write the function so that it can run twice for the same job.** After an error or a crash, a job
  can be delivered again.
- The job without an address fails on every delivery. With `MAX_ATTEMPTS 5` and a
  successful NACK each time, expect the handler to log deliveries 1 through 5.
  The log shows when the handler received the job. After the fifth NACK succeeds,
  use `QUEUE PEEK emails_failed 2` to check that the payload appears once.
  Without `WITH DLQ`, the fifth NACK drops the job.
- `concurrency: 4` handles four jobs at the same time. Over `red://`, use `concurrency: 1`.
- Give each worker its own `consumer` name. Use only letters, digits and `_`.
- After a server restart, the HTTP worker in this example resumes automatically.

**Stop the worker before your program ends.** `stop()` waits for the running jobs:

```js
process.once('SIGTERM', async () => {
  await worker.stop()
  await db.close()
})
```

## Handle errors

```js
try {
  await db.query('INSERT INTO accounts (id, owner) VALUES ($1, $2)', [1, 'Eve'])
} catch (error) {
  console.log(error.message) // … primary key 'primary_key' violated on collection 'accounts' …
}
```

**If the connection breaks while a write is running, you don't know whether it was stored.** Read
the row before you send the write again.
