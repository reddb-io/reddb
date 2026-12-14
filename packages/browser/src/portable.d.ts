import type { RedDB } from './wasm/embedded-driver.js'

/** In-memory only. Calls execute in the calling thread. Close the handle after use. */
export function connectMemory(options?: {
  /** Pass a trusted, precompiled @reddb-io/browser/engine.wasm to avoid filesystem access. */
  module?: WebAssembly.Module
  memoryBudgetBytes?: number
}): Promise<RedDB>
