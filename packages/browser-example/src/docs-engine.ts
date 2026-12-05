import { BrowserError, createRuntime, openDatabase, restoreDatabase, type Database, type Runtime } from '@reddb-io/browser'
import RedDBWorker from '@reddb-io/browser/worker?worker'

import { loadFlightCities, type Directory } from './flight-directory'

const selectionKey = 'reddb-docs-selected-database'
const docsName = /^reddb-docs-(samples-v1-[1-9][0-9]*|restored-[0-9a-f-]{36})$/
let database: Database | undefined
let scalar: Runtime | undefined
let selected = ''
try {
  const saved = sessionStorage.getItem(selectionKey) ?? ''
  if (docsName.test(saved)) selected = saved
} catch {}

export function databaseName() { return selected }

function remember(name: string) {
  selected = name
  try { sessionStorage.setItem(selectionKey, name) } catch {}
}

async function openFile(name: string, create = false) {
  const worker = new RedDBWorker()
  try { return await openDatabase({ name, create, worker }) }
  catch (error) { worker.terminate(); throw error }
}

// Reuse the first available documentation database. Each open page exclusively
// owns its file, so a transaction in one tab cannot affect another tab's query.
async function openExample(): Promise<Database> {
  for (let slot = 1; ; slot++) {
    let db: Database
    const name = 'reddb-docs-samples-v1-' + slot
    try { db = await openFile(name, true) }
    catch (error) {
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
      remember(name)
      return db
    } catch (error) {
      await db.close()
      throw error
    }
  }
}

async function current() {
  database ??= selected ? await openFile(selected) : await openExample()
  return database
}

export async function openSample() {
  const db = await current()
  return { name: selected, tables: [...new Set((await db.catalog()).rows.map(row => String(row[0])))] }
}

export const airportQuery = 'SELECT code, city FROM flight_airports ORDER BY code'

export async function flightAirports(directory: Directory, from: string, to: string): Promise<Map<string, string>> {
  const db = await current()
  const names = new Set((await db.catalog()).rows.map(row => row[0]))
  const tables = ['flight_countries', 'flight_cities', 'flight_airports', 'flight_routes']
  if (!tables.some(table => names.has(table))) {
    await db.query('BEGIN')
    try {
      await db.query('CREATE TABLE flight_countries (code TEXT PRIMARY KEY, name TEXT NOT NULL)')
      await db.query("INSERT INTO flight_countries VALUES ('PT','Portugal'), ('ES','Spain'), ('FR','France'), ('IT','Italy'), ('NO','Norway')")
      await db.query('CREATE TABLE flight_cities (name TEXT PRIMARY KEY, country_code TEXT NOT NULL, is_capital BOOLEAN NOT NULL)')
      await db.query("INSERT INTO flight_cities VALUES ('Lisbon','PT',true), ('Madrid','ES',true), ('Paris','FR',true), ('Rome','IT',true), ('Oslo','NO',true)")
      await db.query('CREATE TABLE flight_airports (code TEXT PRIMARY KEY, city TEXT NOT NULL, name TEXT NOT NULL)')
      await db.query("INSERT INTO flight_airports VALUES ('LIS','Lisbon','Humberto Delgado'), ('MAD','Madrid','Barajas'), ('CDG','Paris','Charles de Gaulle'), ('FCO','Rome','Fiumicino'), ('CIA','Rome','Ciampino'), ('OSL','Oslo','Gardermoen')")
      await db.query('CREATE TABLE flight_routes (id INTEGER PRIMARY KEY, origin TEXT NOT NULL, destination TEXT NOT NULL, minutes INTEGER NOT NULL, fare_cents INTEGER NOT NULL)')
      await db.query(`INSERT INTO flight_routes VALUES
        (1,'LIS','FCO',180,16000), (2,'LIS','MAD',75,4000), (3,'MAD','CIA',145,5500),
        (4,'LIS','CDG',150,12500), (5,'MAD','CDG',125,7000), (6,'CDG','FCO',125,10000),
        (7,'FCO','LIS',190,15000), (8,'CIA','MAD',145,6500), (9,'MAD','LIS',85,4500),
        (10,'CDG','MAD',125,6200)`)
      await db.query('COMMIT')
    } catch (error) {
      await db.query('ROLLBACK')
      throw error
    }
  } else if (!tables.every(table => names.has(table))) {
    throw new Error('This database has an incomplete flight dataset. Choose another documentation database or restore a complete backup.')
  }
  await loadFlightCities(db, directory, from, to, names.has('flight_loaded_cities'))
  const airports = new Map<string, string>()
  for (const [code, city] of (await db.query(airportQuery)).rows) {
    if (typeof code !== 'string' || typeof city !== 'string') throw new Error('Airport codes and cities must be text.')
    airports.set(code, city)
  }
  return airports
}

export async function files(): Promise<string[]> {
  const root = await navigator.storage.getDirectory()
  let directory: FileSystemDirectoryHandle
  try { directory = await root.getDirectoryHandle('reddb-browser') }
  catch (error) { if (error instanceof DOMException && error.name === 'NotFoundError') return []; throw error }
  const names: string[] = []
  for await (const key of (directory as FileSystemDirectoryHandle & { keys(): AsyncIterable<string> }).keys()) {
    const name = key.replace(/\.rdb$/, '')
    if (key === name + '.rdb' && docsName.test(name)) names.push(name)
  }
  return names.sort()
}

async function useFile(db: Database, name: string) {
  try { await database?.close() }
  catch (error) { await db.close(); throw error }
  database = db
  remember(name)
}

export async function selectFile(name: string) {
  if (!docsName.test(name)) throw new Error('Unknown documentation database.')
  if (selected !== name || !database) await useFile(await openFile(name), name)
}

export async function backup() {
  return (await current()).exportBackup()
}

export async function restore(file: File) {
  if (!file.size || file.size > 256 * 1024 * 1024) throw new Error('Choose an .rdb backup of up to 256 MiB.')
  const name = 'reddb-docs-restored-' + crypto.randomUUID()
  const bytes = new Uint8Array(await file.arrayBuffer())
  const worker = new RedDBWorker()
  let db: Database
  try { db = await restoreDatabase({ name, backup: bytes, worker }) }
  catch (error) { worker.terminate(); throw error }
  await useFile(db, name)
}

export async function deleteFile(name: string) {
  if (!docsName.test(name) || name !== selected) throw new Error('Select the database to delete.')
  await database?.close()
  database = undefined
  // Hold the same exclusive file lock as the SDK across the removal.
  await navigator.locks.request('reddb-browser:' + name, { ifAvailable: true }, async lock => {
    if (!lock) throw new Error('This database is open in another tab.')
    const root = await navigator.storage.getDirectory()
    const directory = await root.getDirectoryHandle('reddb-browser')
    await directory.removeEntry(name + '.rdb')
  })
  remember('')
}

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
    database = await current()
  }
  return database.query(sql)
}

window.addEventListener('pagehide', () => {
  void database?.close().catch(() => {})
  void scalar?.close().catch(() => {})
  database = undefined
  scalar = undefined
})
