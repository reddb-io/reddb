import { existsSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'

import { RedDBError } from './protocol.js'
import { platformPackageNames } from './platform-binary.js'

const require = createRequire(import.meta.url)

export function resolveNativeAddon({
  resolve = (id) => require.resolve(id),
  env = process.env,
  names = platformPackageNames(),
} = {}) {
  const override = env.REDDB_NATIVE_ADDON
  if (typeof override === 'string' && override !== '') return override
  for (const name of names) {
    let manifest
    try {
      manifest = resolve(`${name}/package.json`)
    } catch {
      continue
    }
    const addon = join(dirname(manifest), 'reddb.node')
    if (existsSync(addon)) return addon
  }
  return null
}

export function openNativeEngine(path, addonPath) {
  const { Engine } = require(addonPath)
  return Engine.open(path)
}

export class NativeRpcClient {
  constructor(engine) {
    this.engine = engine
    this.nextId = 1
    this.closed = false
    this.closeReason = null
    this.tail = Promise.resolve()
  }

  call(method, params = {}) {
    if (this.closed) {
      return Promise.reject(
        new RedDBError('CLIENT_CLOSED', `client is closed: ${this.closeReason ?? 'unknown'}`),
      )
    }
    const id = this.nextId++
    const request = JSON.stringify({ jsonrpc: '2.0', id, method, params })
    const run = this.tail.then(() => this.engine.call(request))
    this.tail = run.then(
      () => undefined,
      () => undefined,
    )
    return run.then((line) => {
      const envelope = JSON.parse(line)
      if (method === 'close') this.#shutdown('close requested')
      if (envelope.error) {
        throw new RedDBError(
          envelope.error.code ?? 'UNKNOWN',
          envelope.error.message ?? 'unknown error',
          envelope.error.data,
        )
      }
      return envelope.result
    })
  }

  async close() {
    if (this.closed) return
    try {
      await this.call('close', {})
    } catch {
    }
    this.#shutdown('close requested')
    this.engine.close()
  }

  #shutdown(reason) {
    if (this.closed) return
    this.closed = true
    this.closeReason = reason
  }
}
