// The same calls run against the native SDK and the installed browser SDK.
// Only project fields where a result includes runtime clocks or generated IDs.
export async function exerciseEmbedded(open) {
  const observations = {}
  async function errorCode(call) {
    try { await call() } catch (error) {
      if (!error.code) throw error
      return error.code
    }
    throw new Error('Expected the operation to fail')
  }
  const methods = new Set()
  async function openTracked() {
    const db = await open()
    const call = db.client.call.bind(db.client)
    db.client.call = (method, params) => { methods.add(method); return call(method, params) }
    return db
  }
  let db = await openTracked()
  const query = (...args) => db.query(...args)
  const rows = async (sql, keys) => (await query(sql)).rows.map(row => keys.map(key => row[key]))
  const rpc = (method, params = {}) => db.client.call(method, params)
  async function readModels() {
    const cfg = await db.config('parity_settings').get('region')
    const kv = await db.kv('parity_keys').get('fare')
    const docs = await db.documents.list('parity_docs', { limit: 2 })
    return {
      table: await rows('SELECT n FROM parity_rows ORDER BY n', ['n']),
      document: docs.items.map(item => item.route),
      graph: await rows("SELECT * FROM parity_graph WHERE label = 'start' WITH EXPAND GRAPH DEPTH 1", ['label', 'name']),
      vector: await rows('VECTOR SEARCH parity_vectors SIMILAR TO [1,0] LIMIT 1', ['content', 'distance']),
      hll: await rows('HLL COUNT parity_visitors', ['count']),
      sketch: (await query("SKETCH COUNT parity_sketch 'GIG'")).rows,
      filter: (await query("FILTER CHECK parity_filter 'GIG'")).rows,
      kv, config: cfg.rows.map(({ key, value, version }) => [key, value, version]),
      vault: (await db.vault('parity_secrets').get('ticket')).rows.map(({ key, version, status, value }) => [key, version, status, value]),
      mixed: await rows('SELECT red_kind, label, content FROM parity_mixed ORDER BY red_kind', ['red_kind', 'label', 'content']),
      timeseries: await rows("SELECT metric, value, timestamp FROM parity_ticks WHERE metric = 'GIG-LHR'", ['metric', 'value', 'timestamp']),
      queue: await db.queues.len('parity_queue'),
      metrics: await rows("SELECT metric, value, timestamp FROM parity_metrics WHERE metric = 'requests_total'", ['metric', 'value', 'timestamp']),
    }
  }
  try {
    observations.health = (await rpc('health')).ok
    const server = { id: 'flight', revision: '1', body: 'GIG' }
    observations.sync = await rpc('sync.row.v1', {
      drafts: 'parity_drafts', id: server.id, server, draft: { ...server, base_rev: server.revision },
    })
    await rpc('checkpoint')
    observations.protocol = (await rpc('version')).protocol
    await query('CREATE TABLE parity_rows (n INTEGER)')
    await db.transaction(async tx => { await tx.query('INSERT INTO parity_rows (n) VALUES (2)') })
    await query('BEGIN')
    await query('INSERT INTO parity_rows (n) VALUES (99)')
    await query('ROLLBACK')
    await db.bulkInsert('parity_rows', [{ n: 3 }, { n: 4 }])
    const inserted = await db.insert('parity_rows', { n: 5 })
    observations.get = (await db.get('parity_rows', inserted.id)).entity.n
    await db.delete('parity_rows', inserted.id)
    await rpc('tx.begin')
    await rpc('insert', { collection: 'parity_rows', payload: { n: 6 } })
    await rpc('tx.commit')
    await rpc('tx.begin')
    await rpc('insert', { collection: 'parity_rows', payload: { n: 7 } })
    await rpc('tx.rollback')
    const prepared = await rpc('prepare', { sql: 'SELECT $1 + 1 AS n' })
    observations.prepared = (await rpc('execute_prepared', { prepared_id: prepared.prepared_id, binds: [41] })).rows[0].n
    const cursor = await rpc('query.open', { sql: 'SELECT n FROM parity_rows ORDER BY n' })
    const batch = await rpc('query.next', { cursor_id: cursor.cursor_id, batch_size: 1 })
    observations.cursor = [cursor.total_rows, batch.rows[0].n, batch.done]
    await rpc('query.close', { cursor_id: cursor.cursor_id })
    observations.closedCursor = await errorCode(() => rpc('query.next', { cursor_id: cursor.cursor_id }))
    observations.auth = {}
    for (const method of ['login', 'whoami', 'change_password', 'create_api_key', 'revoke_api_key']) {
      observations.auth[method] = await errorCode(() => rpc('auth.' + method))
    }
    await db.documents.insert('parity_docs', { route: 'GIG-LHR' })
    for (const sql of [
      "INSERT INTO parity_graph NODE (label, name) VALUES ('start', 'Galeao')",
      "INSERT INTO parity_graph NODE (label, name) VALUES ('end', 'Heathrow')",
      "INSERT INTO parity_graph EDGE (label, from_rid, to_rid) VALUES ('flight','start','end')",
      "INSERT INTO parity_vectors VECTOR (dense, content) VALUES ([1,0],'GIG')",
      "INSERT INTO parity_vectors VECTOR (dense, content) VALUES ([0,1],'LHR')",
      'CREATE HLL parity_visitors', "HLL ADD parity_visitors 'one' 'two'",
      'CREATE SKETCH parity_sketch', "SKETCH ADD parity_sketch 'GIG' 5",
      'CREATE FILTER parity_filter', "FILTER ADD parity_filter 'GIG'",
      'CREATE KV parity_keys', 'CREATE CONFIG parity_settings', 'CREATE TIMESERIES parity_ticks',
      "INSERT INTO parity_mixed NODE (label,name) VALUES ('origin','Galeao')",
      "INSERT INTO parity_mixed VECTOR (dense,content) VALUES ([1,0],'destination')",
    ]) await query(sql)
    await db.kv('parity_keys').set('fare', 'booked')
    await db.config('parity_settings').put('region', 'South')
    await db.config('parity_settings').put('region', 'West')
    await query("INSERT INTO parity_ticks (metric,value,timestamp,tags) VALUES ('GIG-LHR',218.5,$1,{currency:'BRL'})", [1704067200000000123n])
    await db.queues.create('parity_queue')
    await db.queues.push('parity_queue', 'ticket')
    // Prometheus ingests samples via HTTP. Both embedded clients can read them.
    observations.metricsWrite = await errorCode(() => query("INSERT INTO parity_metrics (metric,value,timestamp) VALUES ('requests_total',8,1704067200000000000)"))
    observations.sealedVault = await errorCode(() => query('CREATE VAULT another_vault'))
    observations.reveal = await errorCode(() => db.vault('parity_secrets').reveal('ticket'))
    const cache = db.cache('parity')
    await cache.put('fare', new Uint8Array([0, 255]), { tags: ['fare'] })
    observations.cache = [await cache.exists('fare'), [...await cache.get('fare')]]
    await cache.invalidateTags(['fare'])
    observations.cache.push(await cache.get('fare'))
    await cache.put('flight:1', 'first')
    await cache.invalidatePrefix('flight:')
    observations.cache.push(await cache.get('flight:1'))
    await cache.put('tmp', 'clear')
    await cache.invalidate('tmp')
    await cache.put('tmp2', 'clear')
    await cache.flush()
    observations.cache.push(await cache.exists('tmp2'))
    observations.before = await readModels()
  } finally { await db.close() }
  db = await openTracked()
  try { observations.reopened = await readModels() } finally { await db.close() }
  // The browser releases the worker directly while stdio closes over RPC.
  methods.delete('close')
  observations.methods = [...methods].sort()
  return observations
}
