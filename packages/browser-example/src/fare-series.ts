import type { openEmbedded } from '@reddb-io/browser'

export const fareHistorySql = `SELECT timestamp, value,
  AVG(value) OVER (ORDER BY timestamp, rid ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS trailing_cents
FROM fare_ticks WHERE metric = 'GIG-LHR' ORDER BY timestamp, rid LIMIT 100`

type Database = Pick<Awaited<ReturnType<typeof openEmbedded>>, 'query'>

export function timestampNs(value: unknown): bigint {
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value)
  if (typeof value === 'object' && value !== null) {
    const digits = '$uint' in value ? value.$uint : '$int' in value ? value.$int : null
    if (typeof digits === 'string' && /^-?\d+$/.test(digits)) return BigInt(digits)
  }
  throw new Error('Expected an integer time-series timestamp.')
}

function centsFromMoney(value: unknown) {
  const match = typeof value === 'string' && /^EUR (-?)(\d+)(?:\.(\d{1,2}))?$/.exec(value)
  if (!match) throw new Error('Expected a EUR fare with cent precision.')
  return Number(BigInt(match[1] + match[2] + (match[3] ?? '').padEnd(2, '0')))
}

export async function migrateFareSeries(db: Database, collections: Set<unknown>) {
  const money = collections.has('flight_prices')
  if (!money && !collections.has('flight_fare_quotes')) return
  // The ledger is separate from flight_sample_import so restoring a fare-only
  // file never opts it in to installing the complete airport directory.
  if (collections.has('flight_fare_migrations')
    && (await db.query("SELECT name FROM flight_fare_migrations WHERE name = 'native-series-v1'")).rows.length) return
  const source = await db.query(money
    ? 'SELECT quoted_at_ms, route, fare FROM flight_prices'
    : 'SELECT quoted_at_ms, route, fare_cents FROM flight_fare_quotes')
  const points = source.rows.map(([ms, route, price]) => {
    const cents = money ? centsFromMoney(price) : price
    if (typeof route !== 'string' || typeof cents !== 'number' || !Number.isSafeInteger(cents)) throw new Error('Invalid local fare quote.')
    const ns = timestampNs(ms) * 1_000_000n
    if (ns < 0n || ns > 0xffff_ffff_ffff_ffffn) throw new Error('Fare timestamp exceeds the native time-series range.')
    return { route, cents, ns: { $uint: ns.toString() } }
  })
  await db.query('CREATE TABLE IF NOT EXISTS flight_fare_migrations (name TEXT PRIMARY KEY)')
  await db.query('CREATE TIMESERIES IF NOT EXISTS fare_ticks')
  // Model DDL and point writes can survive a rolled-back SQL transaction.
  // Under the file's exclusive lock, a retry resumes past committed points.
  for (let offset = 0; offset < points.length; offset += 100) {
    const params: unknown[] = [], values = []
    for (const { route, cents, ns } of points.slice(offset, offset + 100)) {
      if (collections.has('fare_ticks')) {
        const existing = await db.query('SELECT value FROM fare_ticks WHERE metric = $1 AND timestamp = $2 LIMIT 1', [route, ns])
        if (existing.rows.length) continue
      }
      const first = params.length + 1
      values.push('($' + first + ',$' + (first + 1) + ',$' + (first + 2) + ',$' + (first + 3) + ')')
      params.push(route, cents, { currency: 'EUR' }, ns)
    }
    if (values.length) await db.query('INSERT INTO fare_ticks (metric, value, tags, timestamp) VALUES ' + values.join(','), params)
  }
  await db.query("INSERT INTO flight_fare_migrations (name) VALUES ('native-series-v1')")
}
