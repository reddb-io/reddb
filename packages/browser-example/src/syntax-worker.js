// Only cache fingerprinted syntax files from this build, after a page asks for them.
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
      // Storage limits must not prevent highlighting while online.
    }
  }
  return response
}
