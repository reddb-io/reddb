import { latestFare } from './docs-engine'
import { timestampNs } from './fare-series'
import type { Rows, Result } from './docs-graph'

export async function priceHistory(data: Rows): Promise<Result> {
  const timeCol = data.columns.indexOf('timestamp'), priceCol = data.columns.indexOf('value'), avgCol = data.columns.indexOf('trailing_cents')
  if ([timeCol, priceCol, avgCol].includes(-1)) throw new Error('Select timestamp, value and trailing_cents to plot the moving average.')
  const samples = data.rows.map(row => {
    const ns = timestampNs(row[timeCol]), cents = row[priceCol], trailing = row[avgCol]
    if (typeof cents !== 'number' || !Number.isSafeInteger(cents) || typeof trailing !== 'number' || !Number.isFinite(trailing)) throw new Error('Invalid euro-cent series.')
    return { x: Number(ns / 1_000_000n), timestamp: ns.toString(), y: cents / 100, trailing: trailing / 100 }
  })
  const forecasts: { x: number; y: number }[] = []
  const euros = (n: number) => Number(n.toFixed(2))
  const rows = samples.map(({ x, y }, i) => {
    const forecast = i >= 3 ? samples[i - 1].trailing : null
    if (forecast !== null) forecasts.push({ x, y: forecast })
    return [new Date(x).toISOString().slice(0, 10), y, i ? euros(y - samples[i - 1].y) : null,
      forecast === null ? null : euros(forecast), forecast === null ? null : euros(y - forecast)]
  })
  return { columns: ['Date (UTC)', 'Fare (€)', 'Change (€)', 'Forecast (€)', 'Error (€)'], rows,
    series: [{ id: 'quote', label: 'Quoted fare', data: samples }, { id: 'forecast', label: 'Three-quote forecast', data: forecasts }] }
}

// The file remains with its exclusive owner. The service worker only routes the fixed GET.
export function serveFareRequests(event: MessageEvent) {
  if (event.source !== navigator.serviceWorker.controller || event.data?.type !== 'read-latest-fare' || !event.ports.length) return
  const port = event.ports[0]
  void latestFare(event.data.refresh === true)
    .then(reply => port.postMessage(reply), () => port.postMessage({ status: 503, cache: 'MISS', body: { error: 'Could not read the local fare database.' } }))
    .finally(() => port.close())
}

export async function prepareFareWorker() {
  if (!navigator.serviceWorker) throw new Error('This browser requires service workers on HTTPS or localhost for the fare API.')
  const worker = new URL('./fare-api-worker.js', document.baseURI).href
  if (navigator.serviceWorker.controller?.scriptURL === worker) return
  const registration = await navigator.serviceWorker.register(worker, { scope: './' })
  if (navigator.serviceWorker.controller?.scriptURL !== worker) {
    await new Promise<void>((resolve, reject) => {
      const installing = registration.installing
      const clean = () => {
        clearTimeout(timer)
        navigator.serviceWorker.removeEventListener('controllerchange', check)
        installing?.removeEventListener('statechange', check)
      }
      const check = () => {
        if (navigator.serviceWorker.controller?.scriptURL === worker) { clean(); resolve() }
        else if (installing?.state === 'redundant') { clean(); reject(new Error('Could not download the offline fare lab.')) }
      }
      const timer = setTimeout(() => { clean(); reject(new Error('The local API could not take control of this page.')) }, 120000)
      installing?.addEventListener('statechange', check)
      navigator.serviceWorker.addEventListener('controllerchange', check)
      check()
    })
  }
}

export async function fetchFare(refresh: boolean) {
  await prepareFareWorker()
  // Firefox bypasses the service worker for no-store/reload requests while offline.
  return fetch(new URL('./api/latest-fare', document.baseURI), {
    headers: refresh ? { 'X-Fare-Refresh': '1' } : undefined,
  })
}
