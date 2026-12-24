import { connect } from '../../drivers/js-client/src/index.js'
import assert from 'node:assert/strict'

for (const url of ['red://127.0.0.1:15950', 'http://127.0.0.1:15900', 'grpc://127.0.0.1:15925']) {
  const name = 'v_' + url.split(':')[0]
  const db = await connect(url)
  const search = 'VECTOR SEARCH ' + name + ' SIMILAR TO '
  const axes = [[1,0,0], [0,1,0], [0,0,1]]
  try {
    await db.query('CREATE VECTOR ' + name + ' DIM 3 METRIC cosine')
    for (let i=0; i<3; i++) {
      await db.query('INSERT INTO ' + name + " VECTOR (dense, content, metadata) VALUES ([" +
        axes[i].join(',') + "], 'axis" + i + "', '" + JSON.stringify({group_name: 'g'+i, x:i-3}) + "')")
    }
    const output = result => result.rows.map(r => [r.content, Number(r.score)])
    for (const i of [0,2,1,2,0]) {
      const v = new Float32Array(axes[i])
      const want = output(await db.query(search + '[' + axes[i].join(',') + '] WHERE x < 0 LIMIT 1'))
      assert.equal(want.length, 1)
      assert.equal(want[0][0], 'axis'+i)
      assert.ok(Number.isFinite(want[0][1]))
      const actual = output(await db.query(search + '$1 WHERE x < 0 AND group_name = $2 LIMIT $3', [v,'g'+i,1]))
      assert.deepEqual(actual, want)
      const negative = output(await db.query(search + '$1 WHERE x <= -1 LIMIT 1', [v]))
      assert.deepEqual(negative, want)
    }
    for (const [bad, expected] of [[new Float32Array([1,0]), /expected 3, got 2/i], [null,/must be a vector.*null/i], ['text',/must be a vector.*text/i]]) {
      await assert.rejects(db.query(search+'$1 LIMIT 1', [bad]), expected)
    }
    console.log(name, 'ten parameter searches, signed filters, wrong length, null and text checked')
  } catch (err) {
    console.error(name, String(err).slice(0,400))
    process.exitCode = 1
  } finally {
    await db.close()
  }
}
