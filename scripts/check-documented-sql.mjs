// Runs every documented function call and type example on a server without a login:
//   node scripts/check-documented-sql.mjs http://127.0.0.1:5000
// docs.test.mjs runs the same calls in the browser. The last line is the summary.
import { readFile, readdir } from 'node:fs/promises'
import { functionChecks, functionSetup } from '../packages/docs-site/functions.mjs'

const server = process.argv[2]
const types = new URL('../docs/legacy/types/', import.meta.url)

async function query(text) {
  const reply = await fetch(server + '/query', {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ query: text }),
  })
  const body = await reply.json()
  if (!reply.ok || body.ok === false) throw new Error(`${reply.status} ${JSON.stringify(body.error)}`)
  return (body.result?.records ?? []).map(record => record.values ?? record)
}
// Numbers that JSON can't hold exactly arrive as {"$decimal":"1.5"}.
const show = value => value == null ? 'NULL' : typeof value !== 'object' ? String(value)
  : value.$uint ?? value.$int ?? value.$decimal ?? JSON.stringify(value)

const checks = [...functionChecks]
for (const file of (await readdir(types)).filter(name => name.endsWith('.md')).sort()) {
  const text = (await readFile(new URL(file, types), 'utf8')).replaceAll('\r\n', '\n')
  for (const section of text.split(/^## /m).slice(1)) {
    const sql = /^```sql run .*\n([\s\S]*?)^```/m.exec(section)?.[1]
    if (sql) checks.push({ call: file + ' ' + section.split('\n')[0], query: sql, part: /<mark>(.*?)<\/mark>/.exec(section)[1] })
  }
}

let wrong = 0
for (const statement of functionSetup) await query(statement)
for (const { query: text, call, expected, includes, part } of checks) {
  let actual, right
  try {
    const rows = await query(text)
    const values = rows.flatMap(row => Object.values(row)).map(show)
    actual = call && !part ? rows.map(row => show('v' in row ? row.v : Object.values(row)[0])).join(', ') : values.join(', ')
    right = part ? values.some(value => value.includes(part))
      : includes !== undefined ? values.includes(includes)
      // A server sends arrays as JSON, without the spaces of a printed SQL array.
      : expected === undefined || actual === (expected.startsWith('[') ? expected.replaceAll(', ', ',') : expected)
  } catch (error) { actual = error.message; right = false }
  if (right) continue
  wrong++
  console.log(`${call ?? text.replace(/\s+/g, ' ')} → ${actual}, documented as ${expected ?? includes ?? part}`)
}
console.log(`${checks.length} statements, ${wrong} different from the documentation`)
process.exitCode = wrong ? 2 : 0
