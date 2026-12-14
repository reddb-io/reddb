import type { Database, QueryParameter } from '@reddb-io/browser'

type Airport = [code: string, name: string, id: number, lat: number, lon: number, continent: string]
type City = [country: string, capital: boolean, airports: Airport[]]
export type Directory = { countries: Record<string, string>; cities: Record<string, City> }
type Row = QueryParameter[]
type SeedDatabase = Pick<Database, 'query'>

const hubs = { MAD: 'Madrid', JFK: 'New York · US-NY', GRU: 'São Paulo · BR-SP', MEX: 'Mexico City · MX-DIF' }
const originalAirports = new Set(['LIS', 'MAD', 'CIA', 'FCO', 'CDG'])
const originalRoutes: Row[] = [
  [1,'LIS','FCO',180,16000], [2,'LIS','MAD',75,4000], [3,'MAD','CIA',145,5500],
  [4,'LIS','CDG',150,12500], [5,'MAD','CDG',125,7000], [6,'CDG','FCO',125,10000],
  [7,'FCO','LIS',190,15000], [8,'CIA','MAD',145,6500], [9,'MAD','LIS',85,4500], [10,'CDG','MAD',125,6200],
]

export async function populateFlights(db: SeedDatabase, tables: Set<unknown>, readDirectory: () => Promise<Directory>) {
  const hasMarker = tables.has('flight_sample_import')
  const done = hasMarker ? new Set((await db.query('SELECT step FROM flight_sample_import')).rows.map(row => row[0])) : new Set()
  if (done.has('routes-v1')) {
    if (done.has('airport-guides-v2') && done.has('native-flight-values-v1') && done.has('airport-locales-v1')) return
    await db.query('BEGIN')
    try {
      if (!done.has('airport-guides-v2')) await writeAirportGuides(db, done.has('airport-guides-v1'))
      if (!done.has('native-flight-values-v1')) await writeNativeValues(db, tables.has('flight_airport_locations'), tables.has('flight_fare_quotes'), done.has('fare-quotes-v1'))
      if (!done.has('airport-locales-v1')) await writeAirportLocales(db)
      await db.query('COMMIT')
    } catch (error) { await db.query('ROLLBACK'); throw error }
    return
  }
  const originals = ['flight_countries', 'flight_cities', 'flight_airports', 'flight_routes']
  if (!hasMarker && originals.some(t => tables.has(t)) && !originals.every(t => tables.has(t))) {
    throw new Error('This database has an incomplete flight dataset. Choose another documentation database or restore a complete backup.')
  }
  const directory = await readDirectory()
  const oldLedger = tables.has('flight_loaded_cities')
  const loaded = oldLedger ? new Set((await db.query('SELECT city FROM flight_loaded_cities')).rows.map(row => row[0])) : new Set()
  const cities: Row[] = [], airports: Row[] = [], locations: Row[] = [], routes: Row[] = []
  const hubAirports = new Map(Object.entries(hubs).map(([code, city]) =>
    [code, directory.cities[city][2].find(airport => airport[0] === code)!]))
  for (const [city, [country, capital, fields]] of Object.entries(directory.cities)) {
    // The previous importer already installed these cities. Keep local deletions as well as edits.
    const installed = loaded.has(city)
    if (!installed) cities.push([city, country, capital])
    for (const [code, name, id, lat, lon, continent] of fields) {
      locations.push([code, id, lat, lon, continent])
      if (installed) continue
      airports.push([code, city, name])
      if (originalAirports.has(code) || hubAirports.has(code)) continue
      const hub = continent === 'EU' ? 'MAD' : continent === 'SA' ? 'GRU' : ['US', 'CA', 'GL', 'BM', 'PM'].includes(country) ? 'JFK' : 'MEX'
      const [, , , hubLat, hubLon] = hubAirports.get(hub)!
      const rad = Math.PI / 180
      const chord = Math.sin((lat - hubLat) * rad / 2) ** 2 +
        Math.cos(lat * rad) * Math.cos(hubLat * rad) * Math.sin((lon - hubLon) * rad / 2) ** 2
      const km = 12742 * Math.asin(Math.sqrt(Math.min(1, chord)))
      const minutes = 30 + Math.round(km / 12), cents = 8000 + Math.round(km / 10) * 100
      routes.push([-100 - 2 * id, code, hub, minutes, cents], [-101 - 2 * id, hub, code, minutes, cents])
    }
  }
  if (!tables.has('flight_routes')) routes.push(...originalRoutes)
  if (!oldLedger) {
    const bridges = [['MAD', 'JFK', 470, 48000], ['MAD', 'GRU', 640, 81000], ['JFK', 'GRU', 590, 26000],
      ['JFK', 'MEX', 320, 21000], ['MEX', 'GRU', 550, 35000], ['MAD', 'MEX', 710, 76000]] as const
    for (const [i, [a, b, minutes, cents]] of bridges.entries()) {
      routes.push([-10 - i * 2, a, b, minutes, cents], [-11 - i * 2, b, a, minutes, cents])
    }
  }

  // Each committed stage is below the local engine's 100,000-action transaction limit.
  if (!done.has('places-v1')) {
    await db.query('BEGIN')
    try {
      if (!hasMarker) await db.query('CREATE TABLE flight_sample_import (step TEXT PRIMARY KEY)')
      await db.query('CREATE TABLE IF NOT EXISTS flight_countries (code TEXT PRIMARY KEY, name TEXT NOT NULL)')
      await db.query('CREATE TABLE IF NOT EXISTS flight_cities (name TEXT PRIMARY KEY, country_code TEXT NOT NULL, is_capital BOOLEAN NOT NULL)')
      await db.query('CREATE TABLE IF NOT EXISTS flight_airports (code TEXT PRIMARY KEY, city TEXT NOT NULL, name TEXT NOT NULL)')
      await db.query('CREATE TABLE IF NOT EXISTS flight_airport_locations (code TEXT PRIMARY KEY, source_id INTEGER, latitude FLOAT, longitude FLOAT, continent TEXT)')
      await insertMissing(db, 'flight_countries', 'code, name', Object.entries(directory.countries))
      await insertMissing(db, 'flight_cities', 'name, country_code, is_capital', cities)
      await insertMissing(db, 'flight_airports', 'code, city, name', airports)
      await insertMissing(db, 'flight_airport_locations', 'code, source_id, latitude, longitude, continent', locations)
      await db.query("INSERT INTO flight_sample_import (step) VALUES ('places-v1')")
      await db.query('COMMIT')
    } catch (error) { await db.query('ROLLBACK'); throw error }
  }
  // Store the points before the larger route graph so the extra snapshot stays small.
  if (!done.has('native-flight-values-v1')) {
    await db.query('BEGIN')
    try {
      await writeNativeValues(db, true, tables.has('flight_fare_quotes'), done.has('fare-quotes-v1'))
      await db.query('COMMIT')
    } catch (error) { await db.query('ROLLBACK'); throw error }
  }
  await db.query('BEGIN')
  try {
    await db.query('CREATE TABLE IF NOT EXISTS flight_routes (id INTEGER PRIMARY KEY, origin TEXT NOT NULL, destination TEXT NOT NULL, minutes INTEGER NOT NULL, fare_cents INTEGER NOT NULL)')
    await insertMissing(db, 'flight_routes', 'id, origin, destination, minutes, fare_cents', routes)
    await db.query("INSERT INTO flight_sample_import (step) VALUES ('routes-v1')")
    await writeAirportGuides(db, done.has('airport-guides-v1'))
    await writeAirportLocales(db)
    await db.query('COMMIT')
  } catch (error) { await db.query('ROLLBACK'); throw error }
}

async function writeAirportLocales(db: SeedDatabase) {
  await db.query('CREATE TABLE IF NOT EXISTS flight_airport_locales (airport_code TEXT PRIMARY KEY, alpha2 COUNTRY2 NOT NULL, alpha3 COUNTRY3 NOT NULL, local_currency CURRENCY NOT NULL)')
  const rows = [
    ['GIG', 'br', 'bra', 'brl'], ['GRU', 'br', 'bra', 'brl'],
    ['LHR', 'gb', 'gbr', 'gbp'], ['MCO', 'us', 'usa', 'usd'],
  ]
  const locales = []
  for (const row of rows) {
    const airport = await db.query('SELECT code FROM flight_airports WHERE code = $1', [row[0]])
    if (airport.rows.length) locales.push(row)
  }
  await insertMissing(db, 'flight_airport_locales', 'airport_code, alpha2, alpha3, local_currency', locales)
  await db.query("INSERT INTO flight_sample_import (step) VALUES ('airport-locales-v1')")
}

async function writeNativeValues(db: SeedDatabase, hasLocations: boolean, hasQuotes: boolean, previouslySeeded: boolean) {
  await db.query('CREATE TABLE IF NOT EXISTS flight_prices (quoted_at_ms INTEGER PRIMARY KEY, route TEXT NOT NULL, fare MONEY NOT NULL)')
  const fares = [108000, 110000, 106000, 112000, 105800, 109000, 112800]
  const quotes = hasQuotes ? (await db.query('SELECT quoted_at_ms, route, fare_cents FROM flight_fare_quotes')).rows
    : previouslySeeded ? [] : fares.map((cents, i) => [Date.UTC(2026, 5, 1 + i), 'GIG-LHR', cents])
  const prices: Row[] = quotes.map(([time, route, cents]) => {
    if (typeof time !== 'number' || typeof route !== 'string' || typeof cents !== 'number' || !Number.isSafeInteger(cents)) throw new Error('Invalid local fare quote.')
    const digits = String(Math.abs(cents)).padStart(3, '0')
    return [time, route, 'EUR ' + (cents < 0 ? '-' : '') + digits.slice(0, -2) + '.' + digits.slice(-2)]
  })
  await insertMissing(db, 'flight_prices', 'quoted_at_ms, route, fare', prices)
  await db.query('CREATE TABLE IF NOT EXISTS flight_airport_points (code TEXT PRIMARY KEY, position GEOPOINT NOT NULL)')
  if (hasLocations) {
    const locations = await db.query('SELECT code, latitude, longitude FROM flight_airport_locations')
    const points: Row[] = []
    for (const [code, lat, lon] of locations.rows) {
      if (typeof code === 'string' && typeof lat === 'number' && Math.abs(lat) <= 90 && typeof lon === 'number' && Math.abs(lon) <= 180) {
        points.push([code, lat.toFixed(6) + ',' + lon.toFixed(6)])
      }
    }
    await insertMissing(db, 'flight_airport_points', 'code, position', points)
  }
  await db.query("INSERT INTO flight_sample_import (step) VALUES ('native-flight-values-v1')")
}

// Fictional passenger guides share airport codes with the directory and the route graph.
async function writeAirportGuides(db: SeedDatabase, hasOriginalGuides: boolean) {
  const originalGuides = [
    { airport_code: 'LIS', arrival: { meeting_point: 'Blue desk', languages: ['pt', 'en'] }, services: ['rail', 'information'] },
    { airport_code: 'MAD', arrival: { meeting_point: 'Orange desk', languages: ['es', 'en'] }, transfers: { desk: 'B' } },
    { airport_code: 'FCO', arrival: { meeting_point: 'Green desk', languages: ['it', 'en'] } },
    { airport_code: 'GRU', arrival: { meeting_point: 'Yellow desk', languages: ['pt', 'es'] } },
    { airport_code: 'JFK', arrival: { meeting_point: 'Silver desk', languages: ['en', 'es'] } },
  ]
  const guides = [
    ...(hasOriginalGuides ? [] : originalGuides),
    { airport_code: 'MCO', arrival: { meeting_point: 'Orange fountain', languages: ['en', 'es'] } },
    { airport_code: 'GIG', arrival: { meeting_point: 'Mosaic wall', languages: ['pt', 'en'] } },
    { airport_code: 'LHR', arrival: { meeting_point: 'Clock tower', languages: ['en'] } },
  ]
  await db.query('CREATE TABLE IF NOT EXISTS flight_airport_guides (airport_code TEXT PRIMARY KEY, guide JSON NOT NULL)')
  for (const guide of guides) {
    const code = guide.airport_code
    const airport = await db.query('SELECT code FROM flight_airports WHERE code = $1', [code])
    if (!airport.rows.length) continue
    const existing = await db.query('SELECT airport_code FROM flight_airport_guides WHERE airport_code = $1', [code])
    if (!existing.rows.length) {
      await db.query('INSERT INTO flight_airport_guides (airport_code, guide) VALUES ($1, JSON_PARSE($2))', [code, JSON.stringify(guide)])
    }
  }
  if (!hasOriginalGuides) await db.query("INSERT INTO flight_sample_import (step) VALUES ('airport-guides-v1')")
  await db.query("INSERT INTO flight_sample_import (step) VALUES ('airport-guides-v2')")
}

async function insertMissing(db: SeedDatabase, table: string, columns: string, rows: Row[]) {
  const key = columns.split(',')[0]
  const present = new Set((await db.query('SELECT ' + key + ' FROM ' + table)).rows.map(row => row[0]))
  const missing = rows.filter(row => !present.has(row[0]))
  // Bound parser tokens and parameter counts as well as the per-message payload.
  for (let offset = 0; offset < missing.length; offset += 400) {
    const batch = missing.slice(offset, offset + 400)
    let i = 0
    const values = batch.map(row => '(' + row.map(() => '$' + ++i).join(',') + ')')
    await db.query('INSERT INTO ' + table + ' (' + columns + ') VALUES ' + values.join(','), batch.flat())
  }
}

export async function seedStations(db: SeedDatabase) {
  await db.query('BEGIN')
  try {
    await db.query('CREATE TABLE stations (id INTEGER PRIMARY KEY, name TEXT NOT NULL, x INTEGER NOT NULL, y INTEGER NOT NULL, active BOOLEAN NOT NULL)')
    await db.query("INSERT INTO stations (id, name, x, y, active) VALUES (1, 'Harbor', 1, 2, true), (2, 'Market', 4, 3, true), (3, 'Observatory', 7, 6, false), (4, 'Garden', 2, 5, true)")
    await db.query('CREATE TABLE routes (id INTEGER PRIMARY KEY, origin TEXT NOT NULL, destination TEXT NOT NULL, minutes INTEGER NOT NULL)')
    await db.query("INSERT INTO routes (id, origin, destination, minutes) VALUES (1, 'Harbor', 'Market', 4), (2, 'Harbor', 'Garden', 7), (3, 'Market', 'Observatory', 3), (4, 'Garden', 'Observatory', 6)")
    await db.query('COMMIT')
  } catch (error) { await db.query('ROLLBACK'); throw error }
}
