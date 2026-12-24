import { connect } from '../../drivers/js-client/src/index.js'
import assert from 'node:assert/strict'

const endpoints = ['red://127.0.0.1:15950', 'http://127.0.0.1:15900', 'grpc://127.0.0.1:15925']
const placeholders = n => Array.from({length: n}, (_, i) => '($' + (i*2+1) + ',$' + (i*2+2) + ')').join(',')
const values = Array.from({length: 100}, (_, i) => [
  Float32Array.from({length: 1536}, (_, j) => Math.sin(i * 7 + j)), 'vec' + i
]).flat()
for (const endpoint of endpoints) {
  const name = endpoint.split(':')[0]
  const db = await connect(endpoint)
  const count = async table => Number((await db.query('SELECT COUNT(*) AS n FROM ' + table)).rows[0].n)
  try {
    await db.query('CREATE VECTOR vec_' + name + ' DIM 1536 METRIC cosine')
    await db.query('INSERT INTO vec_' + name + ' VECTOR (dense, content) VALUES ' + placeholders(100), values)
    const stored = await count('vec_' + name)
    console.log(name, '100 x 1536, verified count', stored)
    assert.equal(stored, 100)
    await db.query('CREATE TABLE short_' + name + ' (a INTEGER, b INTEGER)')
    let expected = 0
    for (const rows of [1024, 10000, 32768, 32769]) {
      const sql = 'INSERT INTO short_' + name + ' (a,b) VALUES ' + placeholders(rows)
      let error = ''
      try {
        await db.query(sql, Array.from({length: rows*2}, (_, i) => i))
        expected += rows
      } catch (e) { error = String(e.message).slice(0,180) }
      console.log(name, {rows, parameters: 2*rows, sqlBytes: sql.length, expected, error})
      const reader = await connect(endpoint)
      try {
        assert.equal(Number((await reader.query('SELECT COUNT(*) AS n FROM short_' + name)).rows[0].n),expected)
      } finally { await reader.close() }
      if (rows <= 32768) assert.equal(error, '')
      else assert.match(error, name === 'red' ? /param_count.*65536/ : /max_values_cells = 65536/)
    }
  } catch (e) { console.error(name, String(e.message).slice(0,260)); process.exitCode = 1 }
  finally { await db.close() }
}
