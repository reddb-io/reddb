import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const repository = resolve(dirname(fileURLToPath(import.meta.url)), '../../..')
const manifest = JSON.parse(await readFile(resolve(repository, 'design-system.manifest.json'), 'utf8'))
const vendor = resolve(repository, manifest.dest)
const receipt = JSON.parse(await readFile(resolve(vendor, 'design-system.receipt.json'), 'utf8'))
assert.equal(receipt.version, manifest.version)
assert.equal(receipt.framework, manifest.framework)
assert.deepEqual(receipt.kits, manifest.kits)
for (const [file, expected] of Object.entries(receipt.files)) {
  const bytes = await readFile(resolve(vendor, file))
  assert.equal(createHash('sha256').update(bytes).digest('hex'), expected, `DS receipt mismatch: ${file}`)
}
console.log(`Design System ${receipt.version}: ${Object.keys(receipt.files).length} file hashes verified (${receipt.revision})`)

const components = resolve(repository, 'packages/browser-example/vendor/docs-ds')
const native = JSON.parse(await readFile(resolve(components, 'receipt.json'), 'utf8'))
const site = JSON.parse(await readFile(resolve(repository, 'docs/site/vendor/design-system/receipt.json'), 'utf8'))
assert.equal(native.release, manifest.version)
assert.equal(native.bundleSha256, site.sha256)
assert.ok(site.release.endsWith('/' + native.release))
for (const [file, expected] of Object.entries(native.files)) {
  const bytes = await readFile(resolve(components, file))
  assert.equal(createHash('sha256').update(bytes).digest('hex'), expected, `Documentation component mismatch: ${file}`)
}
console.log(`Documentation components ${native.release}: ${Object.keys(native.files).length} upstream files verified`)
