import { fareHistorySql } from './fare-series'

export const collectionViews = {
  table: 'Table', graph: 'Graph', documents: 'Documents', kv: 'Key–value',
  fareHistory: 'Time series', coordinates: 'Map',
} as const
export type CollectionView = keyof typeof collectionViews
export type ExplorerCollection = { name: string; view: CollectionView; sql: string }

const identifier = (name: string) => '"' + name.replaceAll('"', '""') + '"'

// The browser catalog reports SQL contracts. A view describes how to inspect the stored rows.
export function explorerCollections(rows: unknown[][]): ExplorerCollection[] {
  const schemas = new Map<string, Map<string, string>>()
  for (const [name, column, type] of rows) {
    if (typeof name !== 'string' || typeof column !== 'string' || typeof type !== 'string') continue
    const schema = schemas.get(name) ?? new Map<string, string>()
    schema.set(column, type.toLowerCase())
    schemas.set(name, schema)
  }
  return [...schemas].map(([name, fields]) => {
    const from = ' FROM ' + identifier(name)
    const preview = from + ' LIMIT 100'
    const visible = fields.has('') ? '*' : [...fields.keys()].map(identifier).join(', ')
    if (fields.get('origin') === 'text' && fields.get('destination') === 'text') {
      return { name, view: 'graph', sql: 'SELECT ' + visible + preview }
    }
    if (fields.size === 2 && fields.has('key') && fields.has('value')) {
      return { name, view: 'kv', sql: 'SELECT "key", "value"' + preview }
    }
    if (name === 'flight_countries' && fields.has('code') && fields.has('name')) {
      return { name, view: 'kv', sql: 'SELECT code, name' + from + ' ORDER BY code LIMIT 100' }
    }
    const json = [...fields.keys()].filter(column => fields.get(column) === 'json')
    if (fields.size <= 2 && json.length === 1) {
      const key = [...fields.keys()].find(column => column !== json[0])
      const columns = key ? [key, json[0]] : json
      return { name, view: 'documents', sql: 'SELECT ' + columns.map(identifier).join(', ') + preview }
    }
    if (name === 'fare_ticks' && fields.get('') === 'time_series') {
      return { name, view: 'fareHistory', sql: fareHistorySql }
    }
    if (name === 'flight_airport_points' && fields.get('position') === 'geopoint' && fields.has('code')) {
      return { name, view: 'coordinates', sql: 'SELECT code, position' + from + ' ORDER BY code LIMIT 100' }
    }
    return { name, view: 'table', sql: 'SELECT ' + visible + preview }
  })
}
