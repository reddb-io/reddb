import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'

const root = new URL('../', import.meta.url)
const lock = readFileSync(new URL('pnpm-lock.yaml', root), 'utf8').replaceAll('\r\n', '\n')

function atLeast(actual, minimum) {
  const parts = value => value.split('.').map(Number)
  const left = parts(actual)
  const right = parts(minimum)
  assert.equal(left.length, 3, `invalid version: ${actual}`)
  assert.ok(left.every(Number.isInteger), `invalid version: ${actual}`)
  for (let index = 0; index < 3; index++) {
    if (left[index] !== right[index]) return left[index] > right[index]
  }
  return true
}

function lockBlock(name) {
  const start = lock.indexOf(`\n  ${name}:\n`)
  assert.notEqual(start, -1, `missing lockfile entry: ${name}`)
  return lock.slice(start + 1).split(/\n(?=  \S)/, 1)[0]
}

test('browser workspaces pin patched Vite in manifests and lockfile', () => {
  for (const workspace of ['packages/browser', 'packages/browser-example']) {
    const manifest = JSON.parse(readFileSync(new URL(`${workspace}/package.json`, root), 'utf8'))
    const version = manifest.devDependencies.vite
    assert.ok(atLeast(version, '8.3.7'), `${workspace} uses vulnerable Vite ${version}`)
    const importer = lockBlock(workspace)
    assert.match(importer, new RegExp(`\\n      vite:\\n        specifier: ${version.replaceAll('.', '\\.')}\\n        version: ${version.replaceAll('.', '\\.')}\\(`))
  }
  const versions = [...lock.matchAll(/^  vite@(\d+\.\d+\.\d+)(?:\([^\n]*\))?:/gm)]
  assert.ok(versions.length > 0, 'no resolved Vite copy found')
  for (const [, version] of versions) {
    assert.ok(atLeast(version, '8.3.7'), `lockfile retains vulnerable Vite ${version}`)
  }
})

test('resolved Vite uses patched Rolldown', () => {
  const snapshot = [...lock.matchAll(/^  vite@(\d+\.\d+\.\d+)\([^\n]*\):\n((?:    [^\n]*\n)*)/gm)]
  assert.ok(snapshot.length > 0, 'missing resolved Vite snapshot')
  for (const [, vite, body] of snapshot) {
    const match = body.match(/^      rolldown: (\d+\.\d+\.\d+)$/m)
    assert.ok(match, `Vite ${vite} has no resolved Rolldown`)
    assert.ok(atLeast(match[1], '1.2.17'), `Vite ${vite} resolves vulnerable Rolldown ${match[1]}`)
    lockBlock(`rolldown@${match[1]}`)
  }
})
