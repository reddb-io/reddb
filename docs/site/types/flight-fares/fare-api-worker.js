// Only requests from a page in this lab can read that page's selected RedDB file.
const endpoint = new URL('api/latest-fare', self.registration.scope).href
self.addEventListener('install', event => event.waitUntil(self.skipWaiting()))
self.addEventListener('activate', event => event.waitUntil(self.clients.claim()))
self.addEventListener('fetch', event => {
  if (event.request.url !== endpoint) return
  event.respondWith(reply(event))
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
      client.postMessage({ type: 'read-latest-fare', refresh: event.request.cache === 'reload' }, [channel.port2])
    })
    headers['X-Fare-Cache'] = result.cache
    if (Number.isFinite(result.queryMs)) headers['Server-Timing'] = 'reddb;dur=' + result.queryMs.toFixed(2)
    return Response.json(result.body, { status: result.status, headers })
  } catch (error) {
    return Response.json({ error: error.message }, { status: 503, headers })
  } finally { channel.port1.close() }
}
