const NEWLINE = 0x0a // '\n'
const encoder = new TextEncoder()
const decoder = new TextDecoder('utf-8')

export class RedDBError extends Error {
  constructor(code, message, data) {
    super(message)
    this.name = 'RedDBError'
    this.code = code
    this.data = data ?? null
  }
}

export class RpcClient {
  constructor(child) {
    this.child = child
    this.nextId = 1
    this.pending = new Map()
    this.closed = false
    this.closeReason = null
    this.readerPromise = this.#readLoop()
  }

  call(method, params = {}) {
    if (this.closed) {
      return Promise.reject(
        new RedDBError('CLIENT_CLOSED', `client is closed: ${this.closeReason ?? 'unknown'}`),
      )
    }
    const id = this.nextId++
    const envelope = JSON.stringify({ jsonrpc: '2.0', id, method, params })
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject })
      this.child.stdin.write(encoder.encode(envelope + '\n')).catch((err) => {
        this.pending.delete(id)
        reject(err)
      })
    })
  }

  async close() {
    if (this.closed) return
    try {
      await this.call('close', {})
    } catch {
    }
    this.#shutdown('close requested')
    try {
      this.child.stdin.end()
    } catch {
    }
    await this.child.wait()
  }

  async #readLoop() {
    let buffer = new Uint8Array(0)
    try {
      for await (const chunk of this.child.stdout) {
        const merged = new Uint8Array(buffer.length + chunk.length)
        merged.set(buffer, 0)
        merged.set(chunk, buffer.length)
        buffer = merged

        let start = 0
        for (let i = 0; i < buffer.length; i++) {
          if (buffer[i] === NEWLINE) {
            const lineBytes = buffer.subarray(start, i)
            this.#dispatchLine(decoder.decode(lineBytes))
            start = i + 1
          }
        }
        if (start > 0) {
          buffer = buffer.subarray(start)
        }
      }
    } catch (err) {
      this.#shutdown(`stdout reader error: ${err.message}`)
      return
    }
    this.#shutdown('server stdout closed')
  }

  #dispatchLine(line) {
    if (!line.trim()) return
    let envelope
    try {
      envelope = JSON.parse(line)
    } catch (err) {
      this.#shutdown(`malformed server response: ${err.message}`)
      return
    }
    const id = envelope.id
    if (id === null || id === undefined) {
      return
    }
    const pending = this.pending.get(id)
    if (!pending) {
      return
    }
    this.pending.delete(id)
    if (envelope.error) {
      pending.reject(
        new RedDBError(
          envelope.error.code ?? 'UNKNOWN',
          envelope.error.message ?? 'unknown error',
          envelope.error.data,
        ),
      )
    } else {
      pending.resolve(envelope.result)
    }
  }

  #shutdown(reason) {
    if (this.closed) return
    this.closed = true
    this.closeReason = reason
    const err = new RedDBError('CLIENT_CLOSED', reason)
    for (const { reject } of this.pending.values()) {
      reject(err)
    }
    this.pending.clear()
  }
}
