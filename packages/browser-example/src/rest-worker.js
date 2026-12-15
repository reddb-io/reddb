// Compiled into the two demo service workers. Only the requesting tab owns
// the database and the list of published fields. Never fall back to HTTP.
self.addEventListener('message', event => {
  if (event.data?.type === 'rest-ready') event.ports[0]?.postMessage(true)
})

self.addEventListener('fetch', event => {
  const url = new URL(event.request.url)
  if (url.origin !== self.location.origin || !url.pathname.startsWith('/rest/v1/')) return
  event.respondWith(localRest(event, url))
})

async function localRest(event, url) {
  const fail = (status, error) => Response.json({ ok: false, error }, {
    status, headers: { 'Cache-Control': 'no-store' },
  })
  const client = event.clientId && await self.clients.get(event.clientId)
  if (!client || client.type !== 'window' || !client.url.startsWith(self.registration.scope)) {
    return fail(403, 'Open the local REST lab first.')
  }
  const { method, headers, body } = event.request
  if (!['GET', 'POST', 'PATCH', 'DELETE'].includes(method)) return fail(405, 'Unsupported method')
  if (url.href.length > 4608) return fail(414, 'URL too long')
  let text = ''
  // Firefox exposes the uploaded bytes through blob() but can omit Request.body.
  if (method !== 'GET') {
    const stream = body ?? (await event.request.blob()).stream()
    const reader = stream.getReader()
    const decoder = new TextDecoder('utf-8', { fatal: true })
    let bytes = 0
    try {
      for (;;) {
        const { done, value } = await reader.read()
        if (done) break
        bytes += value.length
        if (bytes > 8192) {
          void reader.cancel()
          return fail(413, 'Body too large')
        }
        text += decoder.decode(value, { stream: true })
      }
      text += decoder.decode()
    } catch { return fail(400, 'Invalid body') }
  }
  const channel = new MessageChannel()
  try {
    const reply = await new Promise((resolve, reject) => {
      const timeout = setTimeout(reject, 20000)
      channel.port1.onmessage = event => { clearTimeout(timeout); resolve(event.data) }
      client.postMessage({
        type: 'rest-request', method, path: url.pathname + url.search,
        body: text, prefer: headers.get('prefer') || '',
      }, [channel.port2])
    })
    return new Response(reply.body || null, { status: reply.status, headers: reply.headers })
  } catch {
    return fail(503, 'The local tab did not respond. Check the table before retrying a write.')
  } finally { channel.port1.close() }
}
