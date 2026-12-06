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
    // Chromium can reject cache.addAll for the sample while OPFS is seeding it.
    const sample = requests.find(request => new URL(request.url).pathname.endsWith('.gz'))
    if (sample) {
      const response = await fetch(sample)
      if (!response.ok) throw new Error('Could not cache the fare sample: ' + response.status)
      await cache.put(sample, new Response(await response.arrayBuffer(), {
        headers: { 'Content-Type': 'application/gzip' },
      }))
    }
    const remaining = requests.filter(request => request !== sample)
    for (let i = 0; i < remaining.length; i += 8) await cache.addAll(remaining.slice(i, i + 8))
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
  if (request.url === endpoint) { event.respondWith(reply(event)); return }
  if (request.method !== 'GET') return
  const url = new URL(request.url)
  url.search = ''
  const target = request.mode === 'navigate' && url.href === self.registration.scope ? shell : url.href
  if (assets.has(target)) event.respondWith(caches.open(cacheName).then(async cache => await cache.match(target) || fetch(request)))
})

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
