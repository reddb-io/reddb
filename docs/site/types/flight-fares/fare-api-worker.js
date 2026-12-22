// Only requests from a page in this lab can read that page's selected RedDB file.
const endpoint = new URL('api/latest-fare', self.registration.scope).href
const prefix = 'reddb-fare-lab:' + self.registration.scope + ':'
const cacheName = prefix + '__FARE_REVISION__'
const shell = new URL('index.html', self.registration.scope).href
const assets = new Set(__FARE_ASSETS__.map(path => new URL(path, self.registration.scope).href))
self.addEventListener('install', event => event.waitUntil((async () => {
  const cache = await caches.open(cacheName)
  const requests = [...assets].map(url => new Request(url, { cache: 'reload' }))
  try {
    // Chromium can reject addAll for a binary the database worker is loading.
    // Read each binary completely before handing it to CacheStorage.
    const binaries = requests.filter(request => /\.(wasm|gz)$/.test(request.url))
    for (const request of binaries) {
      // Reuse the fingerprinted Wasm the database just loaded.
      const response = await fetch(request, { cache: 'force-cache' })
      if (!response.ok) throw new Error('Could not cache ' + request.url + ' (' + response.status + ')')
      const headers = new Headers(response.headers)
      headers.delete('Content-Encoding')
      headers.delete('Content-Length')
      await cache.put(request, new Response(await response.arrayBuffer(), { headers }))
    }
    const remaining = requests.filter(request => !binaries.includes(request))
    for (let i = 0; i < remaining.length; i += 8) await cache.addAll(remaining.slice(i, i + 8))
    await self.skipWaiting()
  } catch (error) {
    await caches.delete(cacheName)
    throw error
  }
})()))
self.addEventListener('activate', event => event.waitUntil((async () => {
  for (const key of await caches.keys()) if (key.startsWith(prefix) && key !== cacheName) await caches.delete(key)
  await self.clients.claim()
})()))
self.addEventListener('fetch', event => {
  const request = event.request
  if (__SERVE_FARES__ && request.url === endpoint) { event.respondWith(reply(event)); return }
  if (request.method !== 'GET' || request.cache === 'no-store') return
  const url = new URL(request.url)
  url.hash = ''
  url.search = ''
  const target = request.mode === 'navigate' && url.href === self.registration.scope ? shell : url.href
  if (syntaxFiles.has(request.url)) event.respondWith(readSyntax(request, cacheName))
  else if (assets.has(target)) event.respondWith(readAsset(request, target))
})

// Keep the installed snapshot intact for offline sessions. While online, the stable
// page and asset URLs must follow the current deployment, including under this scope.
async function readAsset(request, target) {
  const cached = () => caches.match(target, { cacheName })
  // Vite fingerprints every browser/assets URL, including the Wasm binaries.
  if (!self.navigator.onLine || new URL(target).pathname.includes('/browser/assets/')) {
    const snapshot = await cached()
    if (snapshot) return snapshot
  }
  try {
    const response = await fetch(request, { cache: 'no-cache' })
    return response.status >= 500 ? await cached() || response : response
  } catch (error) {
    const snapshot = await cached()
    if (snapshot) return snapshot
    throw error
  }
}

async function reply(event) {
  const headers = { 'Cache-Control': 'no-store' }
  if (event.request.method !== 'GET') return new Response(null, { status: 405, headers: { ...headers, Allow: 'GET' } })
  const client = event.clientId && await self.clients.get(event.clientId)
  if (!client || !client.url.startsWith(self.registration.scope)) {
    return Response.json({ error: 'Open the flight fare lab to select a local database.' }, { status: 503, headers })
  }
  const channel = new MessageChannel()
  try {
    const result = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('The database tab did not respond.')), 20000)
      channel.port1.onmessage = e => { clearTimeout(timer); resolve(e.data) }
      const refresh = event.request.headers.get('X-Fare-Refresh') === '1' || event.request.cache === 'reload'
      client.postMessage({ type: 'read-latest-fare', refresh }, [channel.port2])
    })
    headers['X-Fare-Cache'] = result.cache
    if (Number.isFinite(result.queryMs)) headers['Server-Timing'] = 'reddb;dur=' + result.queryMs.toFixed(2)
    return Response.json(result.body, { status: result.status, headers })
  } catch (error) {
    return Response.json({ error: error.message }, { status: 503, headers })
  } finally { channel.port1.close() }
}
