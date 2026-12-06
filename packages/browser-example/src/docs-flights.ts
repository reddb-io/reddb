import type { Result, Rows } from './docs-graph'

export type FlightMode = 'flight-stops' | 'flight-fare'
export function isFlightMode(mode: string): mode is FlightMode {
  return mode === 'flight-stops' || mode === 'flight-fare'
}

const tripAirports = ['MCO', 'GRU', 'GIG', 'LHR', 'JFK', 'MAD']
const eur = new Intl.NumberFormat('en-IE', { style: 'currency', currency: 'EUR' })
const literal = (value: string) => "'" + value.replaceAll("'", "''") + "'"

export function flightQuery(mode: FlightMode, origins: string[], destinations: string[], preset = false) {
  const sets = preset ? [origins, destinations, tripAirports] : [origins, destinations]
  const algorithm = mode === 'flight-fare' ? 'dijkstra' : 'bfs'
  return "SELECT * FROM directed_path_edges(\n  flight_network, '" + algorithm + "', " +
    sets.map(set => literal(JSON.stringify(set))).join(', ') + '\n) ORDER BY step'
}

// The embedded driver tags integers outside JavaScript's exact range.
function rid(value: unknown): string {
  const id = typeof value === 'object' && value !== null && '$uint' in value ? value.$uint : value
  if (typeof id === 'number' && Number.isSafeInteger(id) && id >= 0) return String(id)
  if (typeof id === 'string' && /^\d+$/.test(id)) return id
  throw new Error('Expected a native edge record ID.')
}

export function flightLegs(data: Rows) {
  const [id, source, target, weight] = ['edge_rid', 'from_label', 'to_label', 'weight'].map(key => data.columns.indexOf(key))
  return data.rows.map(row => {
    const from = row[source], to = row[target], cents = row[weight]
    if (typeof from !== 'string' || typeof to !== 'string' || typeof cents !== 'number' || !Number.isSafeInteger(cents) || cents < 0) {
      throw new Error('Expected airport labels and a non-negative fare in cents for each flight.')
    }
    return { id: rid(row[id]), from, to, cents }
  })
}

type Legs = ReturnType<typeof flightLegs>

// Include alternative flights between the displayed stops for the graph's context view.
export function flightDetailsQuery(legs: Legs) {
  const codes = [...new Set(legs.flatMap(leg => [leg.from, leg.to]))].map(literal).join(', ')
  return 'SELECT rid, origin, destination, minutes, weight FROM flight_network\nWHERE rid IN (' +
    legs.map(leg => leg.id).join(', ') + ") OR (label = 'flight' AND origin IN (" + codes +
    ') AND destination IN (' + codes + ')) ORDER BY rid'
}

export function flightResult(legs: Legs, details: Rows, from: string, to: string): Result {
  const columns = ['From', 'To', 'Flight (min)', 'Fare']
  if (from === to) return { columns, rows: [], summary: 'Already in ' + to + ' · 0 flights · ' + eur.format(0) }
  if (!legs.length) return { columns, rows: [], summary: 'No flight route from ' + from + ' to ' + to + ' in this dataset.' }

  const id = details.columns.indexOf('rid'), minutes = details.columns.indexOf('minutes')
  const indices = new Map(details.rows.map((row, index) => [rid(row[id]), index]))
  const pathEdges = legs.map(leg => {
    const index = indices.get(leg.id)
    if (index === undefined) throw new Error('A flight changed while reading the itinerary. Run the query again.')
    return index
  })
  // Endpoint labels come from the traversed nodes, even if a local edge annotation was edited.
  const origin = details.columns.indexOf('origin'), destination = details.columns.indexOf('destination')
  const rows = legs.map((leg, i) => {
    const row = details.rows[pathEdges[i]]
    row[origin] = leg.from
    row[destination] = leg.to
    return [leg.from, leg.to, row[minutes] ?? '—', eur.format(leg.cents / 100)]
  })
  const path = [legs[0].from, ...legs.map(leg => leg.to)]
  const connections = legs.length - 1
  const fare = eur.format(legs.reduce((sum, leg) => sum + leg.cents, 0) / 100)
  return { columns, rows, path, pathEdges,
    summary: path.join(' → ') + ' · ' + connections + (connections === 1 ? ' connection' : ' connections') + ' · ' + fare }
}
