import assert from 'node:assert/strict'

// WASI reads new Date().getTime() in the database Worker, outside the page clock.
// Leave performance.now(), scheduling and the service worker on their real clocks.
export async function controlWorkerClock(page, script) {
  const workers = page.workers().filter(worker => new URL(worker.url(), page.url()).pathname.endsWith('/' + script))
  assert.equal(workers.length, 1, 'Expected one active ' + script)
  const clock = await workers[0].evaluateHandle(() => {
    let now = Date.UTC(2030, 0, 1)
    self.Date = class extends Date {
      constructor(...args) { super(...(args.length ? args : [now])) }
      static now() { return now }
    }
    return ms => { now += ms }
  })
  return ms => clock.evaluate((advance, ms) => advance(ms), ms)
}
