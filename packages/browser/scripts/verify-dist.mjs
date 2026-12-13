import { readFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const directory = resolve(dirname(fileURLToPath(import.meta.url)), '..')
for (const path of ['src/index.js', 'src/index.d.ts', 'src/protocol.js', 'src/worker.js', 'src/wasm/embedded-host.js', 'src/wasm/embedded-driver.js', 'src/wasm/embedded-driver.d.ts', 'src/wasm/LICENSE-wasi-shim', 'src/wasm/reddb_wasm.js', 'LICENSE']) {
  if (!readFileSync(resolve(directory, path)).length) throw new Error(`Missing browser distribution file: ${path}`)
}
for (const name of ['reddb_wasm_bg.wasm', 'reddb_ffi.wasm']) {
  const wasm = readFileSync(resolve(directory, 'src/wasm', name))
  if (wasm.length < 8 || !wasm.subarray(0, 8).equals(Buffer.from([0, 97, 115, 109, 1, 0, 0, 0]))) {
    throw new Error('Build the browser WASM before packing: pnpm --filter @reddb-io/browser build')
  }
  if (WebAssembly.Module.customSections(new WebAssembly.Module(wasm), 'name').length) {
    throw new Error(`${name} still contains debug names. Rebuild the browser WASM before packing.`)
  }
}
