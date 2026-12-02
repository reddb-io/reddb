// Experimental single-owner service on an isolated benchmark network.
// The fixture uses fresh, unversioned integer counters and one backend identity.
import { createServer } from 'node:http'
import { connect } from '@reddb-io/client'

const [url, arm] = process.argv.slice(2)
if (!['relay', 'ordered'].includes(arm)) throw new Error('expected relay or ordered')
const db = await connect(url)
await db.query('CREATE KV IF NOT EXISTS rate_limits')
const kv = db.kv('rate_limits')
const pending = new Map()
const maxBatch = 32
const stats = { increments: 0, backendIncrements: 0, largestBatch: 0 }

async function execute(batch) {
  const { op, key, value, ttl } = batch[0]
  try {
    if (op === 'incr') {
      const last = await kv.incr(key, { by: batch.length, expireMs: ttl })
      if (!Number.isSafeInteger(last)) throw new Error('fixture requires safe integer counts')
      stats.increments += batch.length
      stats.backendIncrements++
      stats.largestBatch = Math.max(stats.largestBatch, batch.length)
      // The database assigns the range atomically. Release each individual
      // reply only after the backend has acknowledged the durable write.
      batch.forEach((item, i) => item.resolve(last - batch.length + i + 1))
    } else {
      let result
      if (op === 'get') result = await kv.get(key)
      else if (op === 'put') { await kv.put(key, value, { expireMs: ttl }); result = true }
      else result = (await kv.delete(key)).affected
      batch[0].resolve(result)
    }
  } catch (error) {
    for (const item of batch) item.reject(error)
  }
}

async function drain(key, queue) {
  while (queue.length) {
    const first = queue[0]
    let n = 1
    if (first.op === 'incr') {
      while (n < queue.length && n < maxBatch && queue[n].op === 'incr'
          && queue[n].ttl === first.ttl) n++
    }
    await execute(queue.splice(0, n))
  }
  pending.delete(key)
}

function submit(command) {
  return new Promise((resolve, reject) => {
    const item = { ...command, resolve, reject }
    if (arm === 'relay') { void execute([item]); return }
    const queue = pending.get(item.key)
    if (queue) { queue.push(item); return }
    const fresh = [item]
    pending.set(item.key, fresh)
    setImmediate(() => drain(item.key, fresh))
  })
}

function valid(command) {
  return command && ['incr', 'get', 'put', 'delete'].includes(command.op)
    && typeof command.key === 'string' && command.key.length <= 160
    && (command.op !== 'put' || Number.isSafeInteger(command.value))
    && (!['incr', 'put'].includes(command.op) || Number.isSafeInteger(command.ttl) && command.ttl > 0)
}

createServer(async (req, res) => {
  res.setHeader('content-type', 'application/json')
  if (req.url === '/stats') { res.end(JSON.stringify(stats)); return }
  try {
    if (req.method !== 'POST' || req.url !== '/') throw new Error('invalid route')
    let body = ''
    for await (const part of req) {
      body += part
      if (body.length > 16384) throw new Error('fixture request too large')
    }
    const commands = JSON.parse(body)
    if (!Array.isArray(commands) || commands.length < 1 || commands.length > maxBatch
        || !commands.every(valid)) throw new Error('invalid fixture request')
    // The load driver sends one command per HTTP request. Arrays also let
    // the barrier check supply an unambiguous arrival order on one key.
    res.end(JSON.stringify(await Promise.all(commands.map(submit))))
  } catch (error) {
    res.statusCode = error.data?.status === 503 ? 503 : 500
    res.end(JSON.stringify({ code: error.code, data: error.data, message: error.message }))
  }
}).listen(5100, '127.0.0.1')
