import init, { runConformance, entityTimestamps, runtimeClockValues } from './wasm/conformance.js'

try {
  await init()
  const realNow = Date.now
  const midnight = Date.UTC(2028, 1, 29)
  try {
    for (const now of [midnight - 1, midnight]) {
      Date.now = () => now
      const ms = BigInt(now)
      const timestamps = entityTimestamps()
      if (timestamps.length !== 4 || !timestamps.every(stamp => stamp === ms / 1000n)) {
        throw new Error('WASM entity timestamps must match host Unix seconds at ' + now)
      }
      const clocks = runtimeClockValues()
      const expected = [ms, ms, ms / 86_400_000n, ms % 86_400_000n]
      if (clocks.length !== expected.length || !clocks.every((value, i) => value === expected[i])) {
        throw new Error('Unexpected WASM clock scalars at ' + now + ': ' + clocks)
      }
    }
  } finally { Date.now = realNow }
  self.postMessage({ passed: runConformance().split(',') })
} catch (failure) {
  self.postMessage({ error: failure.message || String(failure) })
}
