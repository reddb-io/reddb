import type { RedDB } from './wasm/embedded-driver.js'

export function connectMemory(options?: {
  module?: WebAssembly.Module
  memoryBudgetBytes?: number
}): Promise<RedDB>
