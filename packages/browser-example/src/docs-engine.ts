import { BrowserError, createRuntime, openDatabase, restoreDatabase, type Database, type Runtime } from '@reddb-io/browser'
import RedDBWorker from '@reddb-io/browser/worker?worker'

import { populateFlights, seedStations } from './flight-directory'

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

async function openFile(name: string) {
  const worker = new RedDBWorker()
  try { return await openDatabase({ name, worker }) }
  catch (error) {
    worker.terminate()
    if (name.startsWith('reddb-docs-samples-') && error instanceof BrowserError && error.code === 'DATABASE_NOT_FOUND') {
      return createSample(name)
    }
    throw error
  }
}

async function prepareFile(db: Database, name: string) {
  const catalog = (await db.catalog()).rows
  const names = new Set(catalog.map(row => row[0]))
  const legacyStations = ['id', 'name', 'x', 'y', 'active'].every(column => catalog.some(row => row[0] === 'stations' && row[1] === column))
    && ['id', 'origin', 'destination', 'minutes'].every(column => catalog.some(row => row[0] === 'routes' && row[1] === column))
  const legacyFlights = ['flight_countries', 'flight_cities', 'flight_airports', 'flight_routes'].every(table => names.has(table))
  if (name.startsWith('reddb-docs-samples-') || names.has('flight_sample_import') || legacyFlights || legacyStations) {
    if (!names.has('stations') && name.startsWith('reddb-docs-samples-')) await seedStations(db)
    await populateFlights(db, names, async () => {
      const response = await fetch(new URL('./flight-directory.json', import.meta.url))
      if (!response.ok) throw new Error('Could not load the flight sample for this database upgrade.')
      return response.json()
    })
  }
}

async function createSample(name: string) {
  const response = await fetch(new URL('../.generated/flight-sample.rdb.gz', import.meta.url))
  if (!response.ok || !response.body) throw new Error('Could not download the RedDB sample. Open it again to retry.')
  const bytes = await new Response(response.body.pipeThrough(new DecompressionStream('gzip'))).arrayBuffer()
  const worker = new RedDBWorker()
  try { return await restoreDatabase({ name, backup: new Uint8Array(bytes), worker }) }
  catch (error) { worker.terminate(); throw error }
}

async function openExample() {
  for (let slot = 1; ; slot++) {
    const name = selected || 'reddb-docs-samples-v1-' + slot
    let db: Database
    try { db = await openFile(name) }
    catch (error) {
      if (!selected && error instanceof BrowserError && ['FILE_BUSY', 'DATABASE_EXISTS'].includes(error.code)) continue
      throw error
    }
    try {
      await prepareFile(db, name)
      remember(name)
      return db
    } catch (error) { await db.close(); throw error }
  }
}

let opening: Promise<Database> | undefined
async function current() {
  if (database) return database
  opening ??= openExample()
  try { database = await opening; return database }
  finally { opening = undefined }
}

export async function openSample() {
  const db = await current()
  return { name: selected, tables: [...new Set((await db.catalog()).rows.map(row => String(row[0])))] }
}

const countryQuery = 'SELECT code, name FROM flight_countries'
const cityQuery = 'SELECT name, country_code FROM flight_cities'
const airportQuery = 'SELECT code, city FROM flight_airports ORDER BY code'
export const catalogSql = [countryQuery, cityQuery, airportQuery].join(';\n')

export async function flightCatalog() {
  const db = await current()
  const countries = new Map((await db.query(countryQuery)).rows.map(([code, name]) => [String(code), String(name)]))
  const cityCountries = new Map((await db.query(cityQuery)).rows.map(([city, code]) => [String(city), countries.get(String(code)) ?? String(code)]))
  const airports = new Map<string, string>()
  for (const [code, city] of (await db.query(airportQuery)).rows) {
    if (typeof code !== 'string' || typeof city !== 'string') throw new Error('Airport codes and cities must be text.')
    airports.set(code, city)
  }
  return { airports, cityCountries }
}

export const latestFareSql = "SELECT quoted_at_ms, fare_cents FROM flight_fare_quotes WHERE route = 'GIG-LHR' ORDER BY quoted_at_ms DESC LIMIT 1"
let cachedFare: { db: Database; expires: number; quote: { route: string; quoted_at_ms: number; fare_cents: number } } | undefined

export async function latestFare(refresh: boolean) {
  const db = await current()
  if (!refresh && cachedFare?.db === db && performance.now() < cachedFare.expires) {
    return { status: 200, cache: 'HIT', body: cachedFare.quote }
  }
  const began = performance.now()
  const { rows } = await db.readQuery(latestFareSql, [], [{ table: 'flight_fare_quotes', field: 'route', value: 'GIG-LHR' }])
  const queryMs = performance.now() - began
  if (!rows.length) {
    cachedFare = undefined
    return { status: 404, cache: 'MISS', queryMs, body: { error: 'No quotes for GIG-LHR' } }
  }
  const [timestamp, cents] = rows[0]
  if (typeof timestamp !== 'number' || !Number.isSafeInteger(timestamp) || typeof cents !== 'number' || !Number.isSafeInteger(cents)) {
    throw new Error('A fare quote requires integer UTC milliseconds and euro cents.')
  }
  const quote = { route: 'GIG-LHR', quoted_at_ms: timestamp, fare_cents: cents }
  cachedFare = { db, expires: performance.now() + 30_000, quote }
  return { status: 200, cache: 'MISS', queryMs, body: quote }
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
  try { await prepareFile(db, name); await database?.close() }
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
