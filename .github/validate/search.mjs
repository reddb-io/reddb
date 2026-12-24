// The same searches with their values in the text and as parameters, through one client and protocol.
import { pathToFileURL } from 'node:url'
const [, , file, url] = process.argv
const { connect } = await import(pathToFileURL(file).href)
const db = await connect(url), name = 'v' + url.split(':')[0], dim = 32, rows = 200
const one = i => Array.from({ length: dim }, (_, d) => Math.fround(Math.sin(i * 7 + d)))
await db.query('CREATE VECTOR ' + name + ' DIM ' + dim + ' METRIC cosine')
const p = [], slots = []
for (let i = 0; i < rows; i++) { p.push(one(i), 'c' + i, JSON.stringify({ kind: 'k' + i % 5, n: i % 20, part: i % 4 / 8 })); slots.push('($' + (3 * i + 1) + ', $' + (3 * i + 2) + ', $' + (3 * i + 3) + ')') }
await db.query('INSERT INTO ' + name + ' VECTOR (embedding, content, metadata) VALUES ' + slots.join(', '), p)
let bad = 0, found = 0
const ids = r => r.rows.map(x => x.content + ' ' + x.score).join('|')
for (let i = 0; i < 40; i++) {
  const v = one(i + 0.4), text = '[' + v.join(', ') + ']', kind = 'k' + i % 6, n = i % 20, part = i % 4 / 8
  for (const [w, t, values] of [['', '', []], [' WHERE kind = $3', ` WHERE kind = '${kind}'`, [kind]], [' WHERE n IN ($3, 4) AND kind <> $4 AND part >= $5', ` WHERE n IN (${n}, 4) AND kind <> '${kind}' AND part >= ${part}`, [n, kind, part]]]) {
    const a = ids(await db.query('VECTOR SEARCH ' + name + ' SIMILAR TO $1' + w + ' LIMIT $2', [i % 2 ? v : Float32Array.from(v), 5, ...values]))
    const b = ids(await db.query('VECTOR SEARCH ' + name + ' SIMILAR TO ' + text + t + ' LIMIT 5'))
    if (a !== b) { bad++; console.log('DIFFERENT', w, a, b) } else if (a) found++
  }
}
for (const [values, want] of [[[null], 'must be a vector (got null)'], [['near'], 'must be a vector (got text)'], [[one(1).slice(1)], 'expected 32, got 31'], [[], 'expects 1, got 0']]) {
  const e = await db.query('VECTOR SEARCH ' + name + ' SIMILAR TO $1', values).then(() => 'NO ERROR', x => x.message)
  if (!e.includes(want)) { bad++; console.log('WRONG ERROR', want, '|', e) }
}
console.log('same', found, 'different or wrong', bad); await db.close(); process.exit(bad || found < 60 ? 1 : 0)
