// All inputs come from the same docs build. Only the manifest is revalidated.
// Cache entries are addressed by their bytes, never by a reader's query.
const root = new URL('./search/', import.meta.url)
const store = Promise.resolve().then(() => caches.open('reddb-docs-search-v1')).catch(() => null)
const encoder = new TextEncoder()
const decoder = new TextDecoder()
function normalize(text) {
  return text.toLowerCase().normalize('NFD').replace(/\p{M}/gu, '')
}

async function asset(digest, extension) {
  if (!/^[a-f0-9]{64}$/.test(digest)) throw Error('Invalid search asset')
  const url = new URL(digest + extension, root)
  const cache = await store
  const cached = await cache?.match(url).catch(() => null)
  const response = cached ?? await fetch(url)
  if (!response.ok) throw Error('Missing search asset')
  const bytes = await response.arrayBuffer()
  const sha = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes))
  if (Array.from(sha, n => n.toString(16).padStart(2, '0')).join('') !== digest) {
    await cache?.delete(url)
    throw Error('Invalid search asset')
  }
  if (!cached) await cache?.put(url, new Response(bytes)).catch(() => {})
  if (extension === '.wasm') return bytes
  const stream = new Response(bytes).body.pipeThrough(new DecompressionStream('gzip'))
  return new Response(stream).arrayBuffer()
}

async function load() {
  const manifest = await (await fetch(new URL('manifest.json', root), { cache: 'no-cache' })).json()
  const model = asset(manifest.model, '.bin').catch(() => null)
  const [{ instance }, index] = await Promise.all([
    asset(manifest.engine, '.wasm').then(bytes => WebAssembly.instantiate(bytes)),
    asset(manifest.index, '.bin'),
  ])
  const engine = instance.exports
  function send(bytes) {
    const offset = engine.input(bytes.length)
    new Uint8Array(engine.memory.buffer, offset, bytes.length).set(bytes)
  }
  const count = new DataView(index).getUint32(0, true)
  const records = JSON.parse(decoder.decode(new Uint8Array(index, 4 + count * 256)))
  if (!count || records.length !== count) throw Error('Invalid section count')
  for (const [i, record] of records.entries()) {
    const text = encoder.encode(normalize(record.label + '\t' + record.body))
    const input = new Uint8Array(256 + text.length)
    input.set(new Uint8Array(index, 4 + i * 256, 256))
    input.set(text, 256)
    send(input)
    engine.add()
  }
  // A slow or unavailable model never blocks keyword results.
  model.then(async buffer => {
    if (!buffer) return
    const bytes = new Uint8Array(buffer)
    send(bytes.subarray(bytes.indexOf(0) + 1))
    engine.load_model()
    const cache = await store
    const current = Object.values(manifest)
    for (const request of await cache?.keys() ?? []) {
      if (request.url.startsWith(root.href) && !current.some(hash => request.url.includes(hash))) {
        await cache.delete(request)
      }
    }
  }).catch(() => {})
  return query => {
    send(encoder.encode(normalize(query)))
    const length = engine.search()
    const ids = new Uint32Array(engine.memory.buffer, engine.results(), length)
    return Array.from(ids, i => {
      const { id, label, body } = records[i]
      const description = body.length > 105 ? body.slice(0, 105).replace(/\s+\S*$/, '') + '…' : body
      return { id, label, description }
    })
  }
}

const ready = load().catch(() => null)
self.onmessage = async ({ data: { id, query } }) => {
  try {
    const search = await ready
    self.postMessage({ id, hits: search?.(query) ?? [] })
  } catch {
    self.postMessage({ id, hits: [] })
  }
}
