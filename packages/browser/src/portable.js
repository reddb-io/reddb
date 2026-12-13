import { RedDB, RedDBError } from './wasm/embedded-driver.js'
import { openEmbeddedRuntime } from './wasm/embedded-host.js'

async function bundledModule() {
  const { readFile } = await import('node:fs/promises')
  return WebAssembly.compile(await readFile(new URL('./wasm/reddb_ffi.wasm', import.meta.url)))
}

/** Share only compiled code. Every connection owns its own memory and database. */
export async function connectMemory({ module, memoryBudgetBytes } = {}) {
  if (memoryBudgetBytes !== undefined && (!Number.isSafeInteger(memoryBudgetBytes) || memoryBudgetBytes <= 0)) {
    throw new RedDBError('INVALID_ARGUMENT', 'memoryBudgetBytes must be a positive safe integer')
  }
  if (module === undefined) module = await bundledModule()
  if (!(module instanceof WebAssembly.Module)) {
    throw new RedDBError('INVALID_ARGUMENT', 'Expected a compiled RedDB WebAssembly.Module')
  }
  const runtime = await openEmbeddedRuntime(module, undefined, false, false, memoryBudgetBytes)
  return new RedDB({
    async call(method, params) {
      try { return runtime.invoke(method, params) }
      catch (error) { throw new RedDBError(error.code ?? 'EMBEDDED_FAILED', error.message) }
    },
    async close() { runtime.close() },
  }, { transport: 'embedded' })
}
