function isObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function firstNumber(...candidates) {
  for (const candidate of candidates) {
    if (typeof candidate === 'number' || typeof candidate === 'bigint') return candidate
  }
  return undefined
}

function recordToRow(record) {
  return isObject(record) && isObject(record.values) ? record.values : record
}

function columnNames(raw, body) {
  if (Array.isArray(body.columns)) return body.columns
  if (Array.isArray(raw.columns)) return raw.columns
  const described = raw.descriptor?.columns
  if (Array.isArray(described)) {
    return described.map((column) => (isObject(column) ? column.name : column))
  }
  return []
}

export function normalizeQueryResult(raw) {
  if (!isObject(raw)) return raw
  const body = isObject(raw.result) ? raw.result : raw
  const records = Array.isArray(body.records) ? body.records : null
  const hasRows = Array.isArray(body.rows) || Array.isArray(raw.rows)
  if (!records && !hasRows && !('affected_rows' in raw) && !('affected' in raw) && !isObject(raw.result)) {
    return raw
  }

  const rows = Array.isArray(body.rows)
    ? body.rows
    : Array.isArray(raw.rows)
      ? raw.rows
      : records
        ? records.map(recordToRow)
        : []

  const result = {
    statement: raw.statement_type ?? raw.statement ?? body.statement ?? '',
    affected: firstNumber(raw.affected, raw.affected_rows, body.affected, body.affected_rows) ?? 0,
    columns: columnNames(raw, body),
    rows,
  }
  if (raw.ok !== undefined) result.ok = raw.ok
  if (raw.bookmark !== undefined) result.bookmark = raw.bookmark
  const stats = body.stats ?? raw.stats
  if (stats !== undefined) result.stats = stats
  return result
}
