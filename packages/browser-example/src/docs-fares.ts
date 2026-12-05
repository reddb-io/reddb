import { latestFare } from './docs-engine'
import type { Rows, Result } from './docs-graph'

export async function priceHistory(data: Rows): Promise<Result> {
  const timeCol = data.columns.indexOf('quoted_at_ms'), priceCol = data.columns.indexOf('fare_cents')
  if (timeCol < 0 || priceCol < 0) throw new Error('Select quoted_at_ms and fare_cents to fit the moving average.')
  const samples = data.rows.map(row => {
    const time = row[timeCol], cents = row[priceCol]
    if (typeof time !== 'number' || !Number.isFinite(new Date(time).getTime()) || typeof cents !== 'number' || !Number.isSafeInteger(cents)) {
      throw new Error('Expected UTC milliseconds and an integer price in cents.')
    }
    return { x: time, y: cents / 100 }
  }).sort((a, b) => a.x - b.x)
  const { instance } = await WebAssembly.instantiateStreaming(fetch(new URL('./fare-stats.wasm', import.meta.url)))
  const average = instance.exports.mean_of_three as (a: number, b: number, c: number) => number
  const forecasts: { x: number; y: number }[] = []
  const euros = (n: number) => Number(n.toFixed(2))
  const rows = samples.map(({ x, y }, i) => {
    const forecast = i >= 3 ? average(samples[i - 3].y, samples[i - 2].y, samples[i - 1].y) : null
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

export async function fetchFare(refresh: boolean) {
  if (!navigator.serviceWorker) throw new Error('This browser requires service workers on HTTPS or localhost for the fare API.')
  const worker = new URL('./fare-api-worker.js', document.baseURI).href
  await navigator.serviceWorker.register(worker, { scope: './' })
  if (navigator.serviceWorker.controller?.scriptURL !== worker) {
    await new Promise<void>((resolve, reject) => {
      const clean = () => { clearTimeout(timer); navigator.serviceWorker.removeEventListener('controllerchange', check) }
      const check = () => { if (navigator.serviceWorker.controller?.scriptURL === worker) { clean(); resolve() } }
      const timer = setTimeout(() => { clean(); reject(new Error('The local API could not take control of this page.')) }, 15000)
      navigator.serviceWorker.addEventListener('controllerchange', check)
      check()
    })
  }
  return fetch(new URL('./api/latest-fare', document.baseURI), { cache: refresh ? 'reload' : 'no-store' })
}
