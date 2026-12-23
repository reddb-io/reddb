import { fareHistorySql } from '../browser-example/src/fare-series.ts'
import { flightQuery } from '../browser-example/src/docs-flights.ts'

export const sections = [
  { id: 'introduction', label: 'Introduction', compactLabel: 'Intro', entry: 'getting-started',
    description: 'Learn how collections work and run your first query.', icon: 'M3 4q5-2 9 1q4-3 9-1v15q-5-2-9 1q-4-3-9-1z M12 5v15' },
  { id: 'collections', label: 'Collections', compactLabel: 'Models', entry: 'collection-models',
    description: 'Choose how to store records, measurements, relationships and jobs.', icon: 'm12 2 9 5-9 5-9-5z M3 12l9 5 9-5 M3 17l9 5 9-5' },
  { id: 'types', label: 'Types', entry: 'types',
    description: 'Find SQL declarations and accepted column values.', icon: 'M3 5h12 M9 5v14 M14 10h8 M18 10v9' },
  { id: 'queries', label: 'Queries', entry: 'reference',
    description: 'Look up query signatures, return values and execution behavior.', icon: 'M3 4h18v16H3z M6 9l3 3-3 3 M12 15h5' },
  { id: 'engine', label: 'Engine', entry: 'engine',
    description: 'Follow path selection, vector lookup and storage recovery.', icon: 'M6 6h12v12H6z M9 9h6v6H9z M9 2v4m6-4v4M9 18v4m6-4v4M2 9h4m-4 6h4m12-6h4m-4 6h4' },
  { id: 'drivers', label: 'Drivers', entry: 'drivers',
    description: 'Choose a language binding and check its deployment coverage.', icon: 'M8 2v5m8-5v5 M6 7h12v4a6 6 0 0 1-12 0z M12 17v5' },
  { id: 'deployment', label: 'Deployment', compactLabel: 'Deploy', entry: 'deployment',
    description: 'Configure an embedded database, server, cluster or serverless instance.', icon: 'M3 3h18v7H3z M3 14h18v7H3z M6 6h2m-2 11h2' },
  { id: 'lab', label: 'Lab', entry: 'lab',
    description: 'Change flight routes and fares, then inspect the results in your browser.', icon: 'M9 3h6 M10 3v7L4 20h16l-6-10V3 M7 15h10' },
]

// Collection navigation is editorial. A heading within an article never becomes a model.
// The first old fragment opens the article, the others still point to sections in it.
export const collectionGroups = {
  'Choose a model': [
    { slug: 'tables', title: 'Tables', summary: 'Model shared fields, keys and joins.', moved: ['records'] },
    { slug: 'documents', title: 'Documents', summary: 'Store nested JSON and read individual fields.', moved: ['documents'] },
    { slug: 'key-value', title: 'Key–value', summary: 'Look up a value by key and choose config or vault for settings and secrets.', moved: ['keys', 'settings'] },
    { slug: 'time-series', title: 'Time series', summary: 'Record and compare measurements over time.', moved: ['time'] },
    { slug: 'streams', title: 'Streams', summary: 'Store application logs and replay retained events.', moved: ['streams'] },
    { slug: 'queues', title: 'Queues', summary: 'Share jobs among workers and replay messages by consumer group.', moved: ['delivery'] },
    { slug: 'graphs', title: 'Graphs', summary: 'Trace relationships and choose a graph algorithm.', moved: ['graph', 'graph-algorithms'] },
    { slug: 'vectors', title: 'Vectors', summary: 'Rank embeddings and check retrieval quality.', moved: ['vectors'] },
  ],
  Guides: [
    { slug: 'api-metrics', title: 'API metrics', summary: 'Choose counters, gauges and histograms and understand shard placement.', moved: ['metrics', 'chunks'] },
    { slug: 'maps', title: 'Maps and spatial search', summary: 'Search geographic points by distance or area.', moved: ['maps'] },
  ],
  Reference: [
    { slug: 'catalog', title: 'Inspect the catalog', summary: 'Read collection models, profiles and traits in red.collections.', moved: ['catalog', 'expiration'] },
    { slug: 'sketches', title: 'Statistical sketches', summary: 'Estimate counts and percentiles and test membership.', moved: ['estimates'] },
    { slug: 'blob-cache', title: 'Blob Cache', summary: 'Reuse responses that can be regenerated from a collection.', moved: ['cache'] },
  ],
  Examples: [
    { slug: 'airports', title: 'Airport examples', summary: 'Run table, document and graph queries in your browser.', moved: ['browser-examples', 'airport-tables', 'airport-documents', 'airport-graph', 'orlando-sao-paulo-rio-london'] },
  ],
}

// Only the reader-facing reference families below are published from the archive.
export const typeGroups = {
  'Choosing a type': ['overview', 'validation'],
  'Values and units': ['primitives', 'temporal', 'temperature'],
  'Domain types': ['network', 'geo', 'locale'],
  'Links and credentials': ['references', 'secrets'],
}

export const families = {
  types: Object.values(typeGroups).flat(),
  graph: ['model', 'pathfinding', 'centrality', 'community', 'cycles', 'properties', 'topology'],
  vectors: ['hnsw', 'ivf', 'quantization', 'simd', 'tiered-search'],
}

const lisbonDistance = '(latitude - 38.781)*(latitude - 38.781) + (longitude + 9.136)*(longitude + 9.136)'
const madridDistance = '(latitude - 40.493)*(latitude - 40.493) + (longitude + 3.572)*(longitude + 3.572)'
const routeAirports = "FROM flight_airport_locations\nWHERE code IN ('LIS', 'MAD', 'FCO') ORDER BY code"

const tripAirports = "('MCO', 'GRU', 'GIG', 'LHR')"

export const examples = {
  restNotes: ['Read the published notes', 'SELECT id, body FROM notes ORDER BY id'],
  itinerary: ['Plan a flight itinerary', flightQuery('flight-stops', ['LIS'], ['CIA', 'FCO']), [['Run example', 'Lisbon', 'Rome']]],
  cityTrips: ['Choose a trip', flightQuery('flight-stops', ['MCO'], ['GRU'], true), [
    ['Orlando → São Paulo', 'Orlando · US-FL', 'São Paulo · BR-SP'],
    ['São Paulo → Rio', 'São Paulo · BR-SP', 'Rio De Janeiro · BR-RJ'],
    ['Rio → London', 'Rio De Janeiro · BR-RJ', 'London · GB-ENG'],
  ]],
  fareHistory: ['Plot the Rio–London quotes', fareHistorySql],
  tripAirports: ['Look up the four airports', `SELECT code, city, name FROM flight_airports\nWHERE code IN ${tripAirports} ORDER BY code`],
  tripGuides: ['Compare the four arrival guides', `SELECT airport_code, guide.arrival.meeting_point AS meeting_point,\n       guide.arrival.languages AS languages\nFROM airport_guides WHERE airport_code IN ${tripAirports}\nORDER BY airport_code`],
  rioGuide: ['Open the Galeão arrival guide', "SELECT guide FROM airport_guides\nWHERE airport_code = 'GIG'"],
  distance: ['Lisbon → Rome · great-circle distance', `SELECT 6371 * ACOS(
  SIN(RADIANS(38.77)) * SIN(RADIANS(41.80)) +
  COS(RADIANS(38.77)) * COS(RADIANS(41.80)) *
  COS(RADIANS(12.25 + 9.13))
) AS distance_km`],
  first: ['First query', "SELECT 'LIS' AS airport_code"],
  airport: ['Look up Lisbon airport', "SELECT code, city, name FROM flight_airports\nWHERE code = 'LIS'"],
  guide: ['Open the Lisbon arrival guide', "SELECT guide FROM airport_guides\nWHERE airport_code = 'LIS'"],
  meeting: ['Read a field inside the guide', "SELECT airport_code, guide.arrival.meeting_point AS meeting_point\nFROM airport_guides WHERE airport_code = 'LIS'"],
  bfs: ['Trace an airport route', 'SELECT origin, destination\nFROM flight_network\nWHERE label = \'flight\' ORDER BY route_id'],
  nativePath: ['Count flight legs in Wasm', "GRAPH SHORTEST_PATH FROM 'LIS' TO 'FCO' ALGORITHM bfs"],
  nearest: ['Rank airports near Lisbon', `SELECT code, ${lisbonDistance} AS squared_degrees\nFROM flight_airport_locations WHERE continent = 'EU'\nORDER BY ${lisbonDistance} LIMIT 2`],
  neighbors: ['Flights from Lisbon', "SELECT destination, minutes, fare_cents\nFROM flight_network\nWHERE origin = 'LIS'\nORDER BY minutes"],
  coordinates: ['Map the example airports', "SELECT code, position FROM flight_airport_points\nWHERE code IN ('MCO', 'GRU', 'GIG', 'LHR', 'LIS', 'MAD', 'FCO', 'JFK')\nORDER BY code"],
  primitives: ['Inspect flight values', "SELECT origin, destination, minutes, fare_cents,\n       minutes < 120 AS short_flight\nFROM flight_network WHERE route_id = 2"],
  overview: ['Compare a gate label with a count', "SELECT CAST('0012' AS TEXT) AS gate,\n       CAST('0012' AS INTEGER) AS seats"],
  temporal: ['Distinguish two scans in one second', 'SELECT CAST(1705312200125 AS TIMESTAMPMS) AS first_scan,\n       CAST(1705312200890 AS TIMESTAMPMS) AS second_scan'],
  temperature: ['Convert Celsius to Fahrenheit', "SELECT TEMPERATURE_VALUE(CAST('20 C' AS TEMPERATURE), 'F') AS fahrenheit"],
  network: ['Normalize a service endpoint', "SELECT CAST('192.0.2.15' AS IPV4) AS peer,\n       CAST('00443' AS PORT) AS port"],
  locale: ['Compare airport country codes and currencies', 'SELECT airport_code, alpha2, alpha3, local_currency\nFROM flight_airport_locales ORDER BY airport_code'],
  validation: ['Normalize a country and currency', "SELECT CAST('br' AS COUNTRY2) AS country,\n       CAST('brl' AS CURRENCY) AS currency"],
  references: ['Link two airport nodes', 'SELECT CAST(42 AS NODEREF) AS origin,\n       CAST(43 AS NODEREF) AS destination'],
  secrets: ['Mask a meeting point', "SELECT airport_code, CASE WHEN airport_code = 'LIS'\n  THEN guide.arrival.meeting_point ELSE '***' END AS display_point\nFROM airport_guides ORDER BY airport_code"],
  ivf: ['Assign airports to two centroids', `SELECT code, CASE WHEN ${lisbonDistance}\n  < ${madridDistance} THEN 'LIS' ELSE 'MAD' END AS centroid\n${routeAirports}`],
  quantization: ['Encode longitude as one bit', `SELECT code, CASE WHEN longitude >= 0.0 THEN 1 ELSE 0 END AS east_bit\n${routeAirports}`],
  simd: ['Project airport coordinates', `SELECT code, latitude*2 + longitude*3 AS dot_product\n${routeAirports}`],
}

export const graphActions = {
  bfs: 'Find path', centrality: 'Count degrees', cycles: 'Check for cycles',
  topology: 'Sort nodes', community: 'Find weak components', properties: 'Inspect graph',
}
for (const [id, label] of Object.entries(graphActions)) {
  if (id !== 'bfs') examples[id] = [label, examples.bfs[1]]
}

// The six original outbound legs form a DAG within the bidirectional flight network.
examples.topology = ['Sort outbound flight legs', 'SELECT origin, destination FROM flight_network\nWHERE route_id >= 1 AND route_id <= 6 ORDER BY route_id']

export function exampleFor(family, slug) {
  if (family === 'vectors') return Object.hasOwn(examples, slug) ? slug : 'nearest'
  if (family === 'graph') return slug === 'pathfinding' ? 'bfs' : Object.hasOwn(graphActions, slug) ? slug : 'neighbors'
  if (slug === 'geo') return 'coordinates'
  return Object.hasOwn(examples, slug) ? slug : 'airport'
}
