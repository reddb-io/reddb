import type { Database, QueryParameter } from '@reddb-io/browser'

type Airport = [code: string, name: string, id: number, lat: number, lon: number, continent: string]
type City = [country: string, capital: boolean, airports: Airport[]]
export type Directory = { countries: Record<string, string>; cities: Record<string, City> }

let cached: Directory | undefined
export async function flightDirectory(): Promise<Directory> {
  if (!cached) {
    const response = await fetch(new URL('./flight-directory.json', import.meta.url))
    if (!response.ok) throw new Error('Could not load the offline airport directory. Run the example again.')
    cached = await response.json() as Directory
  }
  return cached
}

const hubs = { MAD: 'Madrid', JFK: 'New York · US-NY', GRU: 'São Paulo · BR-SP', MEX: 'Mexico City · MX-DIF' }
const originalAirports = new Set(['LIS', 'MAD', 'CIA', 'FCO', 'CDG'])

// Each non-hub airport is a leaf. Importing just the two endpoints and the hubs
// gives the same sample path as loading every city, including after previous trips.
export async function loadFlightCities(db: Database, directory: Directory, from: string, to: string, hasLedger: boolean) {
  const loaded = hasLedger ? new Set((await db.query('SELECT city FROM flight_loaded_cities')).rows.map(row => row[0])) : new Set()
  const needed = [...new Set([...Object.values(hubs), from, to])].filter(city => Object.hasOwn(directory.cities, city) && !loaded.has(city))
  if (!needed.length) return

  const hubAirports = new Map(Object.entries(hubs).map(([code, city]) =>
    [code, directory.cities[city][2].find(airport => airport[0] === code)!]))
  const countries = new Map<string, QueryParameter[]>(), cities = [], airports = [], routes = []
  for (const city of needed) {
    const [country, capital, fields] = directory.cities[city]
    countries.set(country, [country, directory.countries[country]])
    cities.push([city, country, capital])
    for (const airport of fields) {
      const [code, name, id, lat, lon, continent] = airport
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
  if (!hasLedger) {
    // Direct transatlantic legs cost more than some two-leg combinations.
    const bridges = [['MAD', 'JFK', 470, 48000], ['MAD', 'GRU', 640, 81000], ['JFK', 'GRU', 590, 26000],
      ['JFK', 'MEX', 320, 21000], ['MEX', 'GRU', 550, 35000], ['MAD', 'MEX', 710, 76000]] as const
    for (const [i, [a, b, minutes, cents]] of bridges.entries()) {
      routes.push([-10 - i * 2, a, b, minutes, cents], [-11 - i * 2, b, a, minutes, cents])
    }
  }

  await db.query('BEGIN')
  try {
    if (!hasLedger) await db.query('CREATE TABLE flight_loaded_cities (city TEXT PRIMARY KEY)')
    await insertMissing(db, 'flight_countries', 'code', [...countries.values()])
    await insertMissing(db, 'flight_cities', 'name', cities)
    await insertMissing(db, 'flight_airports', 'code', airports)
    await insertMissing(db, 'flight_routes', 'id', routes)
    await insertMissing(db, 'flight_loaded_cities', 'city', needed.map(city => [city]))
    await db.query('COMMIT')
  } catch (error) {
    await db.query('ROLLBACK')
    throw error
  }
}

// Preserve edited sample rows and user-added keys when extending an existing file.
async function insertMissing(db: Database, table: string, key: string, rows: QueryParameter[][]) {
  const present = new Set((await db.query('SELECT ' + key + ' FROM ' + table)).rows.map(row => row[0]))
  const missing = rows.filter(row => !present.has(row[0]))
  if (!missing.length) return
  let i = 0
  const values = missing.map(row => '(' + row.map(() => '$' + ++i).join(',') + ')')
  await db.query('INSERT INTO ' + table + ' VALUES ' + values.join(','), missing.flat())
}
