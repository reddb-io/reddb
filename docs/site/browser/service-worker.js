// Retire only the standalone demo's cache. Leave open tabs and OPFS files alone.
self.addEventListener('install', event => event.waitUntil(self.skipWaiting()))
self.addEventListener('activate', event => event.waitUntil((async () => {
  const prefix = 'reddb-browser-example:' + self.registration.scope + ':'
  for (const name of await caches.keys()) if (name.startsWith(prefix)) await caches.delete(name)
  await self.registration.unregister()
})()))
