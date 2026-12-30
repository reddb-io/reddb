import assert from 'node:assert/strict'
import { ChildProcess } from 'node:child_process'
import { createRequire } from 'node:module'
import { connect } from '@reddb-io/sdk'

const version = process.argv[2]
assert.ok(version, 'expected the release version')
for (const key of ['REDDB_NATIVE_ADDON', 'REDDB_BINARY_PATH', 'REDDB_BIN']) {
  delete process.env[key]
}

const require = createRequire(import.meta.url)
const platform = `@reddb-io/red-${process.platform}-${process.arch}`
const addon = `@reddb-io/red-addon-${process.platform}-${process.arch}`
assert.equal(require(`${platform}/package.json`).version, version)
assert.equal(require(`${addon}/package.json`).version, version)
const { Engine } = require(`${addon}/reddb.node`)
const engine = Engine.open()
try {
  const response = JSON.parse(engine.callSync(JSON.stringify({
    jsonrpc: '2.0', id: 1, method: 'version', params: {},
  })))
  assert.equal(response.result?.version, version)
} finally {
  engine.close()
}

ChildProcess.prototype.spawn = () => { throw new Error('SDK fell back to the red subprocess') }
const db = await connect('memory://')
try {
  const result = await db.query('SELECT 42 AS answer')
  assert.equal(result.rows[0].answer, 42)
} finally {
  await db.close()
}
console.log(`${addon}@${version} loaded its npm addon and ran SQL in Node`)
