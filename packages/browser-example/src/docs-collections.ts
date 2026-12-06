import { fareHistorySql } from './fare-series'

export const collectionViews = {
  table: 'Table', graph: 'Graph', documents: 'Documents', kv: 'Key–value',
  fareHistory: 'Time series', coordinates: 'Map',
} as const
export type CollectionView = keyof typeof collectionViews
export type ExplorerCollection = { name: string; view: CollectionView; sql: string }

const identifier = (name: string) => '"' + name.replaceAll('"', '""') + '"'

export async function explorerCollections(
  rows: unknown[][], describe: (table: string) => Promise<{ rows: unknown[][] }>,
): Promise<ExplorerCollection[]> {
  const collections: ExplorerCollection[] = []
  for (const [name, model] of rows) {
    if (typeof name !== 'string' || typeof model !== 'string') continue
    const from = ' FROM ' + identifier(name)
    let view: CollectionView = 'table'
    let sql = 'SELECT *' + from + ' LIMIT 100'
    if (model === 'graph') {
      view = 'graph'
      sql = name === 'flight_network'
        ? "SELECT origin, destination, minutes, fare_cents FROM flight_network WHERE label='flight' ORDER BY route_id LIMIT 100"
        : 'SELECT CAST(from_rid AS TEXT) AS origin, CAST(to_rid AS TEXT) AS destination' + from + ' WHERE from_rid IS NOT NULL LIMIT 100'
    } else if (model === 'document') {
      view = 'documents'
      sql = (name === 'airport_guides' ? 'SELECT airport_code, guide' : 'SELECT rid, body') + from + ' LIMIT 100'
    } else if (model === 'kv') {
      view = 'kv'
      sql = 'SELECT key, value' + from + ' ORDER BY key LIMIT 100'
    } else if (model === 'time_series' && name === 'fare_ticks') {
      view = 'fareHistory'
      sql = fareHistorySql
    } else if (model === 'table') {
      const fields = new Map((await describe(identifier(name))).rows.map(([column, type]) => [String(column), String(type).toLowerCase()]))
      if (fields.size) sql = 'SELECT ' + [...fields.keys()].map(identifier).join(', ') + from + ' LIMIT 100'
      if (name === 'flight_airport_points' && fields.has('code') && fields.get('position') === 'geopoint') {
        view = 'coordinates'
        sql = 'SELECT code, position' + from + ' ORDER BY code LIMIT 100'
      }
    }
    collections.push({ name, view, sql })
  }
  return collections
}
