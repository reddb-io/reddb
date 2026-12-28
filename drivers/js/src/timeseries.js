import { sqlIdentifier, sqlIdentifierPath } from './db-helpers.js'
import { RedDBError } from './protocol.js'

const DEFAULT_PAGE_SIZE = 100
const MAX_U64 = (1n << 64n) - 1n

export class TimeSeriesClient {
  constructor(db) {
    this.db = db
  }

  async write(collection, samples) {
    const table = seriesName(collection)
    if (!Array.isArray(samples) || samples.length > 16_384) {
      throw new RedDBError('INVALID_ARGUMENT', 'expected an array of up to 16384 samples')
    }
    if (samples.length === 0) return { affected: 0 }
    const params = []
    const rows = []
    for (const sample of samples) {
      if (!Number.isFinite(sample?.value)) {
        throw new RedDBError('INVALID_ARGUMENT', 'sample value must be a finite number')
      }
      const values = [
        metricName(sample.metric), sample.value,
        Object.fromEntries(tagEntries(sample.tags)), nanoseconds(sample.timestamp),
      ]
      rows.push(`(${values.map((value) => `$${params.push(value)}`).join(', ')})`)
    }
    const { affected } = await this.db.query(
      `INSERT INTO ${table} (metric, value, tags, timestamp) VALUES ${rows.join(', ')}`,
      params,
    )
    return { affected }
  }

  async range(collection, options) {
    const query = selectSeries(collection, options, true)
    const rows = await readPage(this.db, query, options.limit)
    return rows.map(point)
  }

  async latest(collection, options = {}) {
    const { sql, params } = selectSeries(collection, options, false)
    const { rows } = await this.db.query(`${sql} ORDER BY timestamp DESC, rid DESC LIMIT 1`, params)
    return rows.length ? point(rows[0]) : null
  }

  async *stream(collection, options) {
    const query = selectSeries(collection, options, true)
    const { batchSize = DEFAULT_PAGE_SIZE } = options
    let after
    while (true) {
      const rows = await readPage(this.db, query, batchSize, after)
      const points = []
      for (const row of rows) {
        if (!isUint64(row?.rid)) {
          throw new RedDBError('INVALID_RESPONSE', 'expected an exact time-series row ID')
        }
        const sample = point(row)
        const { timestamp } = sample
        if (after && (
          timestamp < after.timestamp || (timestamp === after.timestamp && row.rid <= after.rid)
        )) {
          throw new RedDBError('INVALID_RESPONSE', 'time-series rows must advance by timestamp and row ID')
        }
        after = { timestamp, rid: row.rid }
        points.push(sample)
      }
      yield* points
      if (rows.length < batchSize) return
    }
  }
}

function selectSeries(collection, options, requireRange) {
  const table = seriesName(collection)
  if (!options || typeof options !== 'object' || Array.isArray(options)) {
    throw new RedDBError('INVALID_ARGUMENT', 'expected time-series read options')
  }
  const { metric, tags, from, to } = options
  const params = []
  const filters = []
  if (metric !== undefined) filters.push(`metric = $${params.push(metricName(metric))}`)
  if (requireRange || from !== undefined || to !== undefined) {
    const start = nanoseconds(from)
    const end = nanoseconds(to)
    if (start >= end) throw new RedDBError('INVALID_ARGUMENT', 'from must be earlier than to')
    filters.push(`timestamp >= $${params.push(start)}`, `timestamp < $${params.push(end)}`)
  }
  for (const [key, value] of tagEntries(tags)) {
    filters.push(`tags.${key} = $${params.push(value)}`)
  }
  const where = filters.length ? ` WHERE ${filters.join(' AND ')}` : ''
  return { sql: `SELECT metric, value, tags, timestamp, rid FROM ${table}${where}`, params }
}

async function readPage(db, query, limit = DEFAULT_PAGE_SIZE, after) {
  if (!Number.isInteger(limit) || limit < 1 || limit > 10_000) {
    throw new RedDBError('INVALID_ARGUMENT', 'page size must be an integer from 1 to 10000')
  }
  const params = [...query.params]
  let sql = query.sql
  if (after) {
    const time = `$${params.push(after.timestamp)}`
    const id = `$${params.push(after.rid)}`
    sql += ` AND (timestamp > ${time} OR (timestamp = ${time} AND rid > ${id}))`
  }
  sql += ` ORDER BY timestamp ASC, rid ASC LIMIT $${params.push(limit)}`
  const rows = (await db.query(sql, params))?.rows
  if (!Array.isArray(rows) || rows.length > limit) {
    throw new RedDBError('INVALID_RESPONSE', 'invalid time-series page')
  }
  return rows
}

function isUint64(value) {
  return (typeof value === 'bigint' || Number.isSafeInteger(value)) && value >= 0 && value <= MAX_U64
}

function point({ metric, value, tags, timestamp }) {
  if (!isUint64(timestamp)) {
    throw new RedDBError('INVALID_RESPONSE', 'expected an exact time-series timestamp')
  }
  return { metric, value, tags: tags ?? {}, timestamp: BigInt(timestamp) }
}

function seriesName(collection) {
  if (typeof collection !== 'string') {
    throw new RedDBError('INVALID_IDENTIFIER', 'expected a time-series collection name')
  }
  return sqlIdentifierPath(collection)
}

function metricName(metric) {
  if (typeof metric !== 'string' || !metric.trim()) {
    throw new RedDBError('INVALID_ARGUMENT', 'metric must be a non-empty string')
  }
  return metric
}

function tagEntries(tags = {}) {
  if (!tags || Object.getPrototypeOf(tags) !== Object.prototype) {
    throw new RedDBError('INVALID_ARGUMENT', 'tags must be an object')
  }
  const entries = Object.entries(tags)
  for (const [key, value] of entries) {
    sqlIdentifier(key)
    if (typeof value !== 'string') {
      throw new RedDBError('INVALID_ARGUMENT', 'tag values must be strings')
    }
  }
  return entries
}

function nanoseconds(value) {
  if ((typeof value !== 'bigint' && !Number.isSafeInteger(value)) || value < 0) {
    throw new RedDBError('INVALID_ARGUMENT', 'expected non-negative nanoseconds as a bigint or safe integer')
  }
  return BigInt(value)
}
