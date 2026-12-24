import { BrowserError, createRuntime, openEmbedded, type Runtime } from '@reddb-io/browser'
import RedDBWorker from '@reddb-io/browser/worker?worker'
import type { finishSignIn } from './docs-cloud'

import { populateFlights, seedStations } from './flight-directory'
import { flightSampleMemoryBytes, migrateFlightModels } from './flight-models'
import { migrateFareSeries, timestampNs } from './fare-series'
import { stopRest } from './local-rest'
import { explorerCollections } from './docs-collections'

type Database = Awaited<ReturnType<typeof openEmbedded>>

const restLab = Boolean(document.querySelector('[data-rest-lab]'))
const restName = 'reddb-docs-rest-lab'
const selectionKey = restLab ? 'reddb-docs-rest-selected' : 'reddb-docs-selected-database'
const docsName = /^reddb-docs-(samples-v1-[1-9][0-9]*|restored-[0-9a-f-]{36})$/
// Only open personal files by explicit selection. Include the former SDK demo's SQL files.
const personalName = /^(reddb-docs-local-[0-9a-f-]{36}|reddb-browser-sql-playground-v1|reddb-browser-restored-[0-9a-f-]{36})$/
let database: Database | undefined
let scalar: Runtime | undefined
let memory: Database | undefined
let selected = ''
try {
  const saved = sessionStorage.getItem(selectionKey) ?? ''
  if (allowedFile(saved)) selected = saved
} catch {}

export function databaseName() { return selected }
// Omit the label when setup finishes and the explorer takes over the loading state.
export type Progress = (label?: string, fraction?: number) => void
export class SampleRequired extends Error {}

function remember(name: string) {
  selected = name
  try { sessionStorage.setItem(selectionKey, name) } catch {}
}

function allowedFile(name: string) {
  return docsName.test(name) || personalName.test(name) || (restLab && name === restName)
}

function offlineLab() {
  return restLab || document.querySelector('[data-fare-request], [data-example=itinerary]')
}

function databaseWorker() {
  if (offlineLab()) {
    return new Worker(new URL('./fare-db-worker.js', document.baseURI), { type: 'module' })
  }
  return new RedDBWorker()
}

type AskSession = Awaited<ReturnType<typeof finishSignIn>>
async function openFile(name: string, backup?: Uint8Array, report?: Progress, ask?: AskSession) {
  const worker = databaseWorker()
  let slow: number | undefined
  let timeout: number | undefined
  try {
    const opening = name === restName
      ? openEmbedded({ name, worker, create: true, initialSql: ['CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)'] })
      : openEmbedded({ name, backup, worker, memoryBudgetBytes: flightSampleMemoryBytes,
        allowProviderRequests: ask ? { ask } : false })
    if (!name.startsWith('reddb-docs-samples-')) return await opening
    slow = window.setTimeout(() => {
      report?.('Opening the airport database… This can take up to two minutes.')
    }, 5000)
    const stalled = new Promise<never>((_, reject) => {
      timeout = window.setTimeout(() => {
        reject(new Error('The local database did not respond within two minutes. Try again.'))
      }, 120000)
    })
    return await Promise.race([opening, stalled])
  } catch (error) {
    worker.terminate()
    throw error
  } finally {
    window.clearTimeout(slow)
    window.clearTimeout(timeout)
  }
}

let connected: Database | undefined
export function cloudConnected() { return Boolean(database && database === connected) }

export async function releaseForLogin() {
  // The browser may freeze this document before pagehide can release OPFS.
  await pendingFare
  await database?.close()
  database = undefined
}

export async function connectCloud(ask: AskSession) {
  // Never enable outbound requests for a file imported from a backup.
  if (!selected.startsWith('reddb-docs-samples-') || database || opening) throw new Error()
  const name = selected
  opening = openFile(name, undefined, undefined, ask)
  try { connected = database = await opening }
  finally { opening = undefined }
}

export async function disconnectCloud() {
  const current = connected
  connected = undefined
  if (current && current === database) await current.clearAskSession()
}

export async function askCloud(question: string) {
  if (!cloudConnected()) throw new Error()
  const { columns, rows } = await database!.query('ASK $1', [question])
  const value = (name: string) => rows[0]?.[columns.indexOf(name)]
  const answer = value('answer')
  if (typeof answer !== 'string' || !answer.trim()) throw new Error()
  return { answer, trace: JSON.stringify({
    steps: value('reasoning'), sources: value('sources_flat'), validation: value('validation'),
  }, null, 2) }
}

async function prepareFile(db: Database, name: string, report?: Progress) {
  if (name === restName || personalName.test(name)) return
  const names = new Set((await db.query('SHOW COLLECTIONS')).rows.map(row => row[0]))
  const hadPrices = names.has('flight_prices')
  if (hadPrices) await migrateFareSeries(db, names)
  const hasColumns = async (table: string, expected: string[]) => {
    if (!names.has(table)) return false
    const columns = (await db.query('DESCRIBE ' + table)).rows.map(row => row[0])
    return expected.every(column => columns.includes(column))
  }
  const legacyFlights = ['flight_countries', 'flight_cities', 'flight_airports', 'flight_routes'].every(table => names.has(table))
  if (name.startsWith('reddb-docs-samples-') || names.has('flight_sample_import') || legacyFlights
    || await hasColumns('stations', ['id', 'name', 'x', 'y', 'active']) && await hasColumns('routes', ['id', 'origin', 'destination', 'minutes'])) {
    if (!names.has('stations') && name.startsWith('reddb-docs-samples-')) await seedStations(db)
    await populateFlights(db, names, async () => {
      const response = await fetch(new URL('./flight-directory.json', import.meta.url))
      if (!response.ok) throw new Error('Could not load the flight sample for this database upgrade.')
      return response.json()
    })
    await migrateFlightModels(db, report)
    names.add('flight_prices')
  }
  if (!hadPrices) await migrateFareSeries(db, names)
  if (names.has('fare_ticks') || names.has('flight_prices') || names.has('flight_fare_quotes')) {
    await db.cache('flight-fares').invalidate('GIG-LHR')
  }
  // Install offline assets only once the reader has opened a local database.
  if (offlineLab() && !navigator.serviceWorker?.controller) {
    void navigator.serviceWorker?.register('./fare-api-worker.js', { scope: './' }).catch(() => {})
  }
}

async function downloadSample(report?: Progress) {
  const url = new URL('../.generated/flight-sample.rdb.gz', import.meta.url)
  for (const cache of ['default', 'no-store'] as const) {
    const label = cache === 'default' ? 'Downloading the airport sample…' : 'Download interrupted. Retrying the airport sample…'
    report?.(label)
    try {
      const response = await fetch(url, { cache })
      if (!response.ok || !response.body) break
      const length = response.headers.get('Content-Encoding') ? 0 : Number(response.headers.get('Content-Length'))
      let received = 0
      const stream = response.body.pipeThrough(new TransformStream<Uint8Array<ArrayBuffer>, Uint8Array<ArrayBuffer>>({
        transform(chunk, controller) {
          received += chunk.byteLength
          if (length > 0) report?.(label, Math.min(1, received / length))
          controller.enqueue(chunk)
        },
      }))
      return new Uint8Array(await new Response(stream.pipeThrough(new DecompressionStream('gzip'))).arrayBuffer())
    } catch (error) {
      if (!(error instanceof TypeError || (error instanceof DOMException && ['AbortError', 'NetworkError', 'DataError'].includes(error.name)))) throw error
    }
  }
  throw new Error('Could not download the airport sample. Check your connection and try again.')
}

async function prepareExample(db: Database, name: string, report?: Progress) {
  try {
    report?.('Preparing local collections…')
    await prepareFile(db, name, report)
    remember(name)
    return db
  } catch (error) { await db.close(); throw error }
}

async function installSample(names: string[], report?: Progress) {
  const backup = await downloadSample(report)
  report?.('Creating your local database…')
  // Other tabs can claim an unused name after we list the existing files.
  const existing = new Set(names)
  let conflicts = 0
  for (let slot = 1; conflicts < 3; slot++) {
    const name = 'reddb-docs-samples-v1-' + slot
    if (existing.has(name)) continue
    let db: Database
    try { db = await openFile(name, backup, report) }
    catch (error) {
      if (error instanceof BrowserError && ['DATABASE_EXISTS', 'FILE_BUSY'].includes(error.code)) {
        conflicts++
        continue
      }
      throw error
    }
    return prepareExample(db, name, report)
  }
  throw new Error('Could not create a local database. Check whether another tab is creating a database and try again.')
}

async function openExample(report?: Progress, create = false) {
  report?.('Checking for a local database…')
  const names = await files()
  if (selected && !names.includes(selected)) remember('')
  if (restLab && !selected) return prepareExample(await openFile(restName), restName, report)
  const candidates = selected ? [selected] : names.filter(name => !personalName.test(name))
  let busyFile = false
  for (const name of candidates) {
    report?.('Connecting to your local database…')
    let db: Database
    try { db = await openFile(name, undefined, report) }
    catch (error) {
      if (!(error instanceof BrowserError)) throw error
      if (error.code === 'DATABASE_NOT_FOUND') continue
      if (error.code !== 'FILE_BUSY') throw error
      busyFile = true
      if (!selected) continue
      // On reload the previous page can still be releasing this exact file.
      report?.('Waiting for the previous connection to close…')
      try {
        await navigator.locks.request('reddb-browser:' + name, { signal: AbortSignal.timeout(2500) }, () => {})
      } catch (failure) {
        if (!(failure instanceof DOMException && failure.name === 'TimeoutError')) throw failure
        throw new Error('This database is open in another tab. Close that tab and reconnect.')
      }
      report?.('Connecting to your local database…')
      db = await openFile(name, undefined, report)
    }
    return prepareExample(db, name, report)
  }
  if (create) return installSample(names, report)
  throw new SampleRequired(busyFile ? 'Your other local database is open in another tab.' : '')
}

let opening: Promise<Database> | undefined
export async function connect(report?: Progress, create = false) {
  if (database) return database
  opening ??= openExample(report, create)
  try { database = await opening; return database }
  finally { opening = undefined }
}

export async function openSample(report?: Progress) {
  const db = await connect(report)
  report?.('Reading the collection catalog…')
  const catalog = await db.query('SELECT name, model FROM red.collections WHERE internal=false ORDER BY name')
  return explorerCollections(catalog.rows, table => db.query('DESCRIBE ' + table))
}

const countryQuery = 'SELECT key, value FROM country_names'
const cityQuery = 'SELECT name, country_code FROM flight_cities'
const airportQuery = 'SELECT code, city FROM flight_airports ORDER BY code'
export const catalogSql = [countryQuery, cityQuery, airportQuery].join(';\n')

export async function flightCatalog(report?: Progress) {
  const db = await connect(report)
  report?.('Reading the airport catalog…')
  const countries = new Map((await db.query(countryQuery)).rows.map(([code, name]) => [String(code), String(name)]))
  const cityCountries = new Map((await db.query(cityQuery)).rows.map(([city, code]) => [String(city), countries.get(String(code)) ?? String(code)]))
  const airports = new Map<string, string>()
  for (const [code, city] of (await db.query(airportQuery)).rows) {
    if (typeof code !== 'string' || typeof city !== 'string') throw new Error('Airport codes and cities must be text.')
    airports.set(code, city)
  }
  return { airports, cityCountries }
}

export const latestFareSql = "SELECT timestamp, value FROM fare_ticks WHERE metric = 'GIG-LHR' ORDER BY timestamp DESC, rid DESC LIMIT 1"

let pendingFare: Promise<void> = Promise.resolve()

export function latestFare(refresh: boolean) {
  const result = pendingFare.then(() => readLatestFare(refresh))
  pendingFare = result.then(() => {}, () => {})
  return result
}

async function readLatestFare(refresh: boolean) {
  const db = await connect()
  const cache = db.cache('flight-fares')
  if (refresh) await cache.invalidate('GIG-LHR')
  const hit = await cache.get('GIG-LHR')
  if (hit) return { status: 200, cache: 'HIT', body: JSON.parse(new TextDecoder().decode(hit)) }
  const began = performance.now()
  const { rows } = await db.query(latestFareSql)
  const queryMs = performance.now() - began
  if (!rows.length) {
    return { status: 404, cache: 'MISS', queryMs, body: { error: 'No quotes for GIG-LHR' } }
  }
  const [timestamp, fare] = rows[0]
  const nanos = timestampNs(timestamp)
  if (typeof fare !== 'number' || !Number.isSafeInteger(fare)) throw new Error('Expected an integer fare in cents.')
  const quote = { route: 'GIG-LHR', quoted_at_ns: nanos.toString(), quoted_at_ms: Number(nanos / 1_000_000n), fare_cents: fare }
  await cache.put('GIG-LHR', JSON.stringify(quote), { ttl_ms: 30_000 })
  return { status: 200, cache: 'MISS', queryMs, body: quote }
}

export async function files(): Promise<string[]> {
  if (!navigator.storage?.getDirectory || !navigator.locks) throw new Error('Local databases need browser storage access on HTTPS or localhost.')
  const root = await navigator.storage.getDirectory()
  let directory: FileSystemDirectoryHandle
  try { directory = await root.getDirectoryHandle('reddb-browser') }
  catch (error) { if (error instanceof DOMException && error.name === 'NotFoundError') return []; throw error }
  const names: string[] = []
  for await (const key of (directory as FileSystemDirectoryHandle & { keys(): AsyncIterable<string> }).keys()) {
    const name = key.replace(/\.rdb$/, '')
    if (key === name + '.rdb' && allowedFile(name)) names.push(name)
  }
  return names.sort()
}

export async function databaseStats(name: string) {
  const directory = await (await navigator.storage.getDirectory()).getDirectoryHandle('reddb-browser')
  const file = await (await directory.getFileHandle(name + '.rdb')).getFile()
  const db = selected === name ? database : undefined
  const catalog = db && await db.query('SELECT name FROM red.collections WHERE internal=false')
  return { bytes: file.size, collections: catalog?.rows.length }
}

async function useFile(db: Database, name: string) {
  try { await prepareFile(db, name); await pendingFare; await database?.close() }
  catch (error) { await db.close(); throw error }
  stopRest()
  database = db
  remember(name)
}

export async function selectFile(name: string) {
  if (!allowedFile(name)) throw new Error('Unknown documentation database.')
  if (selected !== name || !database) await useFile(await openFile(name), name)
}

export async function createEmpty() {
  const name = 'reddb-docs-local-' + crypto.randomUUID()
  const db = await openEmbedded({ name, create: true, worker: databaseWorker(), allowProviderRequests: false })
  await useFile(db, name)
}

export async function closeFile() {
  await pendingFare
  await database?.close()
  database = undefined
  stopRest()
  remember('')
}

export async function backup() {
  return (await connect()).exportBackup()
}

export async function restore(file: File) {
  if (!file.size || file.size > 256 * 1024 * 1024) throw new Error('Choose an .rdb backup of up to 256 MiB.')
  const name = 'reddb-docs-restored-' + crypto.randomUUID()
  const bytes = new Uint8Array(await file.arrayBuffer())
  const db = await openFile(name, bytes)
  await useFile(db, name)
}

export async function deleteFile(name: string) {
  if (!allowedFile(name) || name !== selected) throw new Error('Select the database to delete.')
  await pendingFare
  await database?.close()
  stopRest()
  database = undefined
  // Hold the same exclusive file lock as the SDK across the removal.
  await navigator.locks.request('reddb-browser:' + name, { ifAvailable: true }, async lock => {
    if (!lock) throw new Error('This database is open in another tab.')
    const root = await navigator.storage.getDirectory()
    // Remove the data file first so a failed unlink leaves its WAL recoverable.
    for (const folder of ['reddb-browser', 'reddb-browser-journals']) {
      try {
        const directory = await root.getDirectoryHandle(folder)
        await directory.removeEntry(name + '.rdb')
      } catch (error) {
        if (!(error instanceof DOMException && error.name === 'NotFoundError')) throw error
      }
    }
  })
  remember('')
}

export async function query(sql: string, report?: Progress, params: unknown[] = []) {
  // Scalar queries can run even when a browser denies persistent storage.
  // The Rust parser decides whether the statement needs a stored database.
  if (!database && !params.length) {
    const runtime = scalar ??= await createRuntime({ worker: databaseWorker() })
    try { return await runtime.executeScalar(sql) }
    catch (error) {
      // The scalar runtime knows a subset of the functions. The embedded engine has them all and needs no file.
      if (error instanceof BrowserError && error.message.startsWith('unknown function')) {
        memory ??= await openEmbedded({ worker: databaseWorker() })
        return memory.query(sql)
      }
      if (!(error instanceof BrowserError && error.code === 'QUERY_UNSUPPORTED')) throw error
    }
    await scalar?.close()
    await memory?.close()
    scalar = undefined
    memory = undefined
  }
  const db = database ?? await connect(report)
  report?.()
  const result = await db.query(sql, params)
  if (['create', 'drop', 'alter', 'insert', 'update', 'delete'].includes(result.statement)) {
    return { columns: ['affectedRows'], rows: [[result.affected]] }
  }
  return result
}

window.addEventListener('pagehide', () => {
  void database?.close().catch(() => {})
  void scalar?.close().catch(() => {})
  void memory?.close().catch(() => {})
  database = undefined
  scalar = undefined
  memory = undefined
})
