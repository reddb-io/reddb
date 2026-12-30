const syntaxFiles = new Set(__SYNTAX_FILES__.map(path => new URL(path, self.registration.scope).href))

async function readSyntax(request, cacheName) {
  const cached = await caches.match(request, { cacheName })
  if (cached) return cached
  const response = await fetch(request)
  if (response.ok) {
    try {
      const cache = await caches.open(cacheName)
      await cache.put(request, response.clone())
    } catch {
    }
  }
  return response
}
