type Query = (sql: string, params?: unknown[]) => Promise<{ rows: unknown[][] }>
type Database = { query: Query }
// Materializing the full 72,220-edge itinerary exceeds the 256 MiB default.
export const flightSampleMemoryBytes = 512 * 1024 * 1024
const started = 'native-flight-models-started-v1'
const completed = 'native-flight-models-v1'
const targets = ['flight_network', 'airport_guides', 'country_names']

// The exclusive file handle serializes migration with edits. Model DDL and model
// writes can survive a rollback, so resume from the natural keys already copied.
export async function migrateFlightModels(db: Database) {
  const markers = new Set((await db.query('SELECT step FROM flight_sample_import')).rows.map(([step]) => step))
  if (markers.has(completed)) return
  if (!markers.has(started)) {
    const names = new Set((await db.query('SELECT name FROM red.collections WHERE internal=false')).rows.map(([name]) => name))
    const conflict = targets.find(name => names.has(name))
    if (conflict) throw new Error('The sample migration would overwrite an existing collection: ' + conflict)
    await db.query('INSERT INTO flight_sample_import (step) VALUES ($1)', [started])
  }
  await db.query('CREATE GRAPH IF NOT EXISTS flight_network')
  await db.query('CREATE DOCUMENT IF NOT EXISTS airport_guides')
  await db.query('CREATE KV IF NOT EXISTS country_names')

  const existing = async (sql: string) => new Set((await db.query(sql)).rows.map(([key]) => key))
  const routes = (await db.query('SELECT id, origin, destination, minutes, fare_cents FROM flight_routes ORDER BY id')).rows
  const airports = await existing('SELECT code FROM flight_airports')
  // Keep routes whose airport directory entry was removed locally.
  for (const [, from, to] of routes) { airports.add(from); airports.add(to) }
  const nodeIds = new Map((await db.query('SELECT label, rid FROM flight_network WHERE route_id IS NULL')).rows.map(([label, rid]) => [label, rid]))
  const insert = async (prefix: string, rows: unknown[][]) => {
    for (let i = 0; i < rows.length; i += 64) {
      const group = rows.slice(i, i + 64)
      let index = 0
      const values = group.map(row => '(' + row.map(() => '$' + ++index).join(',') + ')').join(',')
      await db.query(prefix + ' VALUES ' + values, group.flat())
    }
  }
  await insert('INSERT INTO flight_network NODE (label)', [...airports].filter(code => !nodeIds.has(code)).map(code => [code]))
  for (const [code, rid] of (await db.query('SELECT label, rid FROM flight_network WHERE route_id IS NULL')).rows) nodeIds.set(code, rid)
  const edges = await existing("SELECT route_id FROM flight_network WHERE label='flight'")
  await insert('INSERT INTO flight_network EDGE (label,from_rid,to_rid,route_id,origin,destination,minutes,fare_cents,weight)',
    routes.filter(([id]) => !edges.has(id)).map(([id, from, to, minutes, fare]) => {
      const a = nodeIds.get(from), b = nodeIds.get(to)
      if (a == null || b == null) throw new Error('An airport graph endpoint is missing for route ' + id)
      return ['flight', a, b, id, from, to, minutes, fare, fare]
    }))
  const guides = await existing('SELECT airport_code FROM airport_guides')
  const documents = (await db.query('SELECT airport_code, guide FROM flight_airport_guides')).rows
  await insert('INSERT INTO airport_guides DOCUMENT', documents.filter(([code]) => !guides.has(code)).map(([airport_code, guide]) => [{airport_code, guide}]))
  const keys = await existing('SELECT key FROM country_names')
  const countries = (await db.query('SELECT code, name FROM flight_countries')).rows
  await insert('INSERT INTO country_names KV (key,value)', countries.filter(([code]) => !keys.has(code)))
  await db.query('INSERT INTO flight_sample_import (step) VALUES ($1)', [completed])
}
