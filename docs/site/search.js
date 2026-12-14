const slot = document.querySelector('#docs-search')
const root = new URL('./', import.meta.url)

function stylesheet(href, integrity) {
  const link = document.createElement('link')
  link.rel = 'stylesheet'
  link.href = href
  if (integrity) { link.integrity = integrity; link.crossOrigin = 'anonymous' }
  return link
}

function localSearch() {
  document.head.append(stylesheet(new URL('pagefind/pagefind-component-ui.css', root)))
  const config = document.createElement('pagefind-config')
  config.setAttribute('bundle-path', new URL('pagefind/', root).pathname)
  config.setAttribute('base-url', root.pathname)
  const trigger = document.createElement('pagefind-modal-trigger')
  trigger.setAttribute('placeholder', 'Search')
  document.body.append(config, document.createElement('pagefind-modal'))
  slot.replaceChildren(trigger)
  return import('./pagefind/pagefind-component-ui.js')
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

// Hosted records point at canonical production URLs. Previews use their own index.
if (location.hostname === 'docs.reddb.io' && slot.dataset.appId) {
  await hostedSearch().catch(localSearch)
} else {
  await localSearch()
}
