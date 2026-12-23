import { createHash } from 'node:crypto'
import { readdir, readFile, writeFile } from 'node:fs/promises'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { build } from 'vite'

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const output = resolve(root, 'dist')
await build({ root, base: './', build: { outDir: output, emptyOutDir: true } })
async function files(directory, prefix = './') {
  const names = []
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const name = `${prefix}${entry.name}`
    if (entry.isDirectory()) names.push(...await files(resolve(directory, entry.name), `${name}/`))
    else names.push(name)
  }
  return names.sort()
}
// The SQL playground never opens the documentation's airport sample.
const filesToServe = (await files(output)).filter(path =>
  !path.startsWith('./assets/flight-sample.rdb-') && !path.startsWith('./assets/flight-directory-'))
const assets = filesToServe.filter(path => !path.startsWith('./assets/syntax/'))
const syntax = filesToServe.filter(path => path.startsWith('./assets/syntax/'))
const syntaxWorker = (await readFile(new URL('../src/syntax-worker.js', import.meta.url), 'utf8'))
  .replace('__SYNTAX_FILES__', JSON.stringify(syntax))
const restWorker = await readFile(new URL('../src/rest-worker.js', import.meta.url), 'utf8')
const hash = createHash('sha256').update(await readFile(fileURLToPath(import.meta.url))).update(restWorker).update(syntaxWorker)
for (const path of assets) hash.update(path).update(await readFile(resolve(output, path)))
const revision = hash.digest('hex').slice(0, 16)
await writeFile(resolve(output, 'service-worker.js'), `
${restWorker}
${syntaxWorker}
const prefix = 'reddb-browser-example:' + self.registration.scope + ':'
const current = prefix + '${revision}'
const assets = ${JSON.stringify(['./', ...assets])}
const requests = assets.map(path => new Request(new URL(path, self.registration.scope), { cache: path.startsWith('./assets/') ? 'force-cache' : 'reload' }))
self.addEventListener('install', event => event.waitUntil(caches.open(current).then(cache => cache.addAll(requests))))
self.addEventListener('message', event => {
  if (event.data?.type === 'ACTIVATE_UPDATE') event.waitUntil(self.skipWaiting())
})
self.addEventListener('activate', event => event.waitUntil((async () => {
  for (const name of await caches.keys()) if (name.startsWith(prefix) && name !== current) await caches.delete(name)
  await self.clients.claim()
})()))
self.addEventListener('fetch', event => {
  if (event.request.method !== 'GET' || !event.request.url.startsWith(self.registration.scope)) return
  if (syntaxFiles.has(event.request.url)) {
    event.respondWith(readSyntax(event.request, current))
    return
  }
  event.respondWith(caches.open(current).then(async cache => await cache.match(event.request, { ignoreSearch: event.request.mode === 'navigate' }) || fetch(event.request)))
})
`)
