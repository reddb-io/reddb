import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { mkdir, writeFile } from 'node:fs/promises'
const [checkout, revision] = process.argv.slice(2)
if (!checkout || !/^[0-9a-f]{40}$/.test(revision ?? ''))
  throw new Error('Usage: node scripts/docs/vendor-docs-consent.mjs <rio-lair checkout> <full commit SHA>')
const dest = new URL('../../packages/browser-example/vendor/docs-ds/rio-consent/', import.meta.url)
const files = {}
await mkdir(dest, { recursive: true })
for (const name of ['ConsentBanner.svelte', 'index.ts']) {
  const bytes = execFileSync('git', ['-C', checkout, 'show', revision + ':packages/consent/src/' + name])
  await writeFile(new URL(name, dest), bytes)
  files[name] = createHash('sha256').update(bytes).digest('hex')
}
await writeFile(new URL('receipt.json', dest), JSON.stringify({ repository: 'reddb-io/rio-lair', revision, files }, null, 2) + '\n')
