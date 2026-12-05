import { BrowserError, createRuntime, openDatabase, type Database, type Runtime } from '@reddb-io/browser'
import RedDBWorker from '@reddb-io/browser/worker?worker'

// Reuse the first available documentation database. Each open page exclusively
// owns its file, so a transaction in one tab cannot affect another tab's query.
async function openExample(): Promise<Database> {
  for (let slot = 1; ; slot++) {
    let db: Database
    const worker = new RedDBWorker()
    try {
      db = await openDatabase({ name: 'reddb-docs-samples-v1-' + slot, create: true, worker })
    } catch (error) {
      worker.terminate()
      if (error instanceof BrowserError && error.code === 'FILE_BUSY') continue
      throw error
    }
    try {
      if (!(await db.catalog()).rows.some(row => row[0] === 'stations')) {
        await db.query('BEGIN')
        await db.query('CREATE TABLE stations (id INTEGER PRIMARY KEY, name TEXT NOT NULL, x INTEGER NOT NULL, y INTEGER NOT NULL, active BOOLEAN NOT NULL)')
        await db.query("INSERT INTO stations VALUES (1, 'Harbor', 1, 2, true), (2, 'Market', 4, 3, true), (3, 'Observatory', 7, 6, false), (4, 'Garden', 2, 5, true)")
        await db.query("CREATE TABLE routes (id INTEGER PRIMARY KEY, origin TEXT NOT NULL, destination TEXT NOT NULL, minutes INTEGER NOT NULL)")
        await db.query("INSERT INTO routes VALUES (1, 'Harbor', 'Market', 4), (2, 'Harbor', 'Garden', 7), (3, 'Market', 'Observatory', 3), (4, 'Garden', 'Observatory', 6)")
        await db.query('COMMIT')
      }
      return db
    } catch (error) {
      await db.close()
      throw error
    }
  }
}

let database: Database | undefined
let scalar: Runtime | undefined

export async function query(sql: string) {
  // Scalar queries can run even when a browser denies persistent storage.
  // The Rust parser decides whether the statement needs a stored database.
  const runtime = database ?? (scalar ??= await createRuntime({ worker: new RedDBWorker() }))
  try { return await runtime.executeScalar(sql) }
  catch (error) {
    if (!(error instanceof BrowserError && error.code === 'QUERY_UNSUPPORTED')) throw error
  }
  if (!database) {
    await scalar?.close()
    scalar = undefined
    database = await openExample()
  }
  return database.query(sql)
}

window.addEventListener('pagehide', () => {
  void database?.close().catch(() => {})
  void scalar?.close().catch(() => {})
  database = undefined
  scalar = undefined
})
