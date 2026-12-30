const slot = document.querySelector('#docs-search')
const root = new URL('./', import.meta.url)

function stylesheet(href, integrity) {
  const link = document.createElement('link')
  link.rel = 'stylesheet'
  link.href = href
  if (integrity) { link.integrity = integrity; link.crossOrigin = 'anonymous' }
  return link
}

async function searchSections(query, signal) {
  const api = await import('./pagefind/pagefind.js')
  await api.options({ baseUrl: root.pathname })
  const { results } = await api.search(query)
  signal.throwIfAborted()
  const records = await Promise.all(results.slice(0, 12).map(hit => hit.data()))
  return records.map(({ url, meta, excerpt }) => {
    const text = excerpt.replace(/<\/?mark>/g, '').replaceAll('&lt;', '<').replaceAll('&gt;', '>').replaceAll('&amp;', '&')
    const detail = text.startsWith(meta.title + '.') ? text.slice(meta.title.length + 1).trim() : text
    const description = detail.length > 105 ? detail.slice(0, 105).replace(/\s+\S*$/, '') + '\u2026' : detail
    return { id: url.slice(root.pathname.length), label: meta.title, description }
  })
}

function hybridSearch() {
  let worker, sequence = 0
  const pending = new Map()
  function warm() {
    if (worker !== undefined) return
    try {
      worker = new Worker(new URL('./search-worker.js', root), { type: 'module' })
      worker.onmessage = ({ data }) => pending.get(data.id)?.(data.hits)
      worker.onerror = () => {
        worker.terminate()
        worker = null
        for (const finish of pending.values()) finish([])
      }
    } catch { worker = null }
  }
  document.addEventListener('reddb:open-search', warm, { once: true })
  return async (query, signal) => {
    warm()
    signal.throwIfAborted()
    if (worker) {
      const hits = await new Promise(resolve => {
        const id = ++sequence
        const cancel = () => finish([])
        const timer = setTimeout(cancel, 3000)
        function finish(hits) {
          clearTimeout(timer)
          signal.removeEventListener('abort', cancel)
          pending.delete(id)
          resolve(hits)
        }
        pending.set(id, finish)
        signal.addEventListener('abort', cancel, { once: true })
        worker.postMessage({ id, query })
      })
      signal.throwIfAborted()
      if (hits.length) return hits
    }
    return searchSections(query, signal)
  }
}

async function localSearch() {
  const { mountSearch } = await import('./browser/docs-ui.js')
  slot.replaceChildren()
  mountSearch(slot, slot.hasAttribute('data-hybrid') ? hybridSearch() : searchSections)
}

function loadAsset(element) {
  return new Promise((resolve, reject) => {
    element.onload = resolve
    element.onerror = reject
    document.head.append(element)
  })
}

async function hostedSearch() {
  const cdn = 'https://cdn.jsdelivr.net/npm/@docsearch/'
  const css = stylesheet(cdn + 'css@5.2.0/dist/style.css', 'sha384-+ZcdQUTKowEFpIPXD2WZud08kttV6S9MyMTAk9GTwgVlJQo+ueh4jqy6uLKFl+kN')
  const js = document.createElement('script')
  js.src = cdn + 'js@5.2.0/dist/umd/docsearch.js'
  js.integrity = 'sha384-nL00dbbCWBiPhyZGC4zvSZnPY8bqMr8JfHIbkPpSW5KHQ0nNYRxqRKB+wGkujZpu'
  js.crossOrigin = 'anonymous'
  await Promise.all([loadAsset(css), loadAsset(js)])
  const { appId, searchKey, index } = slot.dataset
  window.docsearch({ container: slot, appId, apiKey: searchKey, indices: [index] })
}

if (location.hostname === 'docs.reddb.io' && slot.dataset.appId) {
  await hostedSearch().catch(localSearch)
} else {
  await localSearch()
}
