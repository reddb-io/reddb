import init, { verifyNativeSnapshot } from './wasm/conformance.js'

self.onmessage = async ({ data: snapshot }) => {
  try {
    await init()
    self.postMessage({ entities: verifyNativeSnapshot(snapshot) })
  } catch (failure) {
    self.postMessage({ error: failure.message || String(failure) })
  }
}
