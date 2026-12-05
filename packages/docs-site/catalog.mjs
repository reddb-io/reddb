export const sections = [
  { path: '', label: 'Overview', icon: 'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z' },
  { path: 'getting-started', label: 'Guide', icon: 'M3 4q5-2 9 1q4-3 9-1v15q-5-2-9 1q-4-3-9-1z M12 5v15' },
  { path: 'types', label: 'Types', icon: 'm12 2 9 5-9 5-9-5z M3 12l9 5 9-5 M3 17l9 5 9-5' },
  { path: 'algorithms', label: 'Algorithms', icon: 'M6 6l5 10m2 0 5-10M8 5h8 M7 5a2 2 0 1 1-4 0 2 2 0 0 1 4 0 M21 5a2 2 0 1 1-4 0 2 2 0 0 1 4 0 M14 18a2 2 0 1 1-4 0 2 2 0 0 1 4 0' },
]

// Only the reader-facing reference families below are published from the archive.
export const families = {
  types: ['overview', 'primitives', 'temporal', 'temperature', 'network', 'geo', 'locale', 'references', 'secrets', 'validation'],
  graph: ['model', 'pathfinding', 'centrality', 'community', 'cycles', 'properties', 'topology'],
  vectors: ['hnsw', 'ivf', 'quantization', 'simd', 'tiered-search'],
}

export const examples = {
  itinerary: ['Plan a flight itinerary', 'SELECT origin, destination, minutes, fare_cents\nFROM flight_routes\nORDER BY id'],
  first: ['First query', 'SELECT 42 AS answer'],
  stations: ['Active stations', 'SELECT id, name, active\nFROM stations\nWHERE active = true\nORDER BY id'],
  bfs: ['Trace an airport route', 'SELECT origin, destination\nFROM flight_routes\nORDER BY id'],
  nearest: ['Nearest stations', 'SELECT name, x*x + y*y AS distance_squared\nFROM stations\nORDER BY x*x + y*y\nLIMIT 2'],
  neighbors: ['Flights from Lisbon', "SELECT destination, minutes\nFROM flight_routes\nWHERE origin = 'LIS'\nORDER BY minutes"],
  coordinates: ['Declare a geographic point', 'CREATE TABLE IF NOT EXISTS demo_locations (position GEOPOINT NOT NULL)'],
  primitives: ['Inspect scalar values', "SELECT 42 AS integer_value, 2.5 AS float_value,\n       'Harbor' AS text_value, true AS boolean_value"],
  temporal: ['Declare a date column', 'CREATE TABLE IF NOT EXISTS demo_calendar (day DATE NOT NULL)'],
  temperature: ['Convert Celsius to Fahrenheit', 'SELECT 20 * 9.0 / 5.0 + 32 AS fahrenheit'],
  network: ['Declare an IPv4 column', 'CREATE TABLE IF NOT EXISTS demo_peers (peer IPV4 NOT NULL)'],
  locale: ['Declare a country code', 'CREATE TABLE IF NOT EXISTS demo_locale (country COUNTRY2 NOT NULL)'],
  validation: ['Convert an integer to a float', 'SELECT CAST(42 AS FLOAT) AS number'],
  references: ['Declare a node reference', 'CREATE TABLE IF NOT EXISTS demo_links (target NODEREF)'],
  secrets: ['Mask a projected value', "SELECT CASE WHEN active THEN name ELSE '***' END AS display_name\nFROM stations ORDER BY id"],
  ivf: ['Assign stations to two centroids', "SELECT name, CASE WHEN x*x+y*y < (x-6)*(x-6)+(y-6)*(y-6)\n  THEN 'origin' ELSE 'uptown' END AS centroid\nFROM stations ORDER BY id"],
  quantization: ['Encode a binary coordinate', 'SELECT name, CASE WHEN x >= 3 THEN 1 ELSE 0 END AS x_bit\nFROM stations ORDER BY id'],
  simd: ['Compute a dot product', 'SELECT name, x*2 + y*3 AS dot_product FROM stations ORDER BY id'],
}

export const graphActions = {
  bfs: 'Find path', centrality: 'Count degrees', cycles: 'Check for cycles',
  topology: 'Sort nodes', community: 'Find weak components', properties: 'Inspect graph',
}
for (const [id, label] of Object.entries(graphActions)) {
  if (id !== 'bfs') examples[id] = [label, examples.bfs[1]]
}

// The six original outbound legs form a DAG within the bidirectional flight network.
examples.topology = ['Sort outbound flight legs', 'SELECT origin, destination FROM flight_routes\nWHERE id >= 1 AND id <= 6 ORDER BY id']

export function exampleFor(family, slug) {
  if (family === 'vectors') return Object.hasOwn(examples, slug) ? slug : 'nearest'
  if (family === 'graph') return slug === 'pathfinding' ? 'bfs' : Object.hasOwn(graphActions, slug) ? slug : 'neighbors'
  if (slug === 'geo') return 'coordinates'
  return Object.hasOwn(examples, slug) ? slug : 'stations'
}
