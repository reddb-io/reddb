import { Readable, Writable, Transform } from 'node:stream'
import { RedDBError } from './protocol.js'
import { classifyNdjsonFrame } from './core/ndjson.js'

export { classifyNdjsonFrame }

function cancelError(reason) {
  const suffix = typeof reason === 'string' && reason.length > 0 ? `: ${reason}` : ''
  return new RedDBError('STREAM_CANCELLED', `stream cancelled${suffix}`)
}

export class RowReadable extends Readable {
  constructor(sessionPromise, { signal } = {}) {
    super({ objectMode: true })
    this._sessionPromise = sessionPromise
    this._session = null
    this._iter = null
    this._pumping = false
    this._ended = false
    this._cancelReason = undefined
    this.descriptor = null
    this.cursor = null
    this.endInfo = null
    if (signal) {
      if (signal.aborted) {
        queueMicrotask(() => this.cancel(abortReason(signal)))
      } else {
        signal.addEventListener('abort', () => this.cancel(abortReason(signal)), { once: true })
      }
    }
  }

  async _resolveIter() {
    if (this._iter) return this._iter
    this._session = await this._sessionPromise
    this._iter = this._session[Symbol.asyncIterator]()
    return this._iter
  }

  _read() {
    if (this._pumping) return
    this._pumping = true
    this._pump().then(
      () => {
        this._pumping = false
      },
      (err) => {
        this._pumping = false
        this.destroy(err instanceof Error ? err : new RedDBError('STREAM_ERROR', String(err)))
      },
    )
  }

  async _pump() {
    const iter = await this._resolveIter()
    for (;;) {
      const { value: frame, done } = await iter.next()
      if (done) {
        this._ended = true
        this.push(null)
        return
      }
      if (frame.type === 'descriptor') {
        this.descriptor = frame.value
        this.emit('descriptor', frame.value)
        continue
      }
      if (frame.type === 'cursor') {
        this.cursor = frame.value
        this.emit('cursor', frame.value)
        continue
      }
      if (frame.type === 'end') {
        this.endInfo = frame.value
        this._ended = true
        this.push(null)
        return
      }
      if (!this.push(frame.value)) {
        return
      }
    }
  }

  _destroy(err, callback) {
    const session = this._ended ? null : this._session
    const reason = this._cancelReason
    Promise.resolve(session && session.cancel ? session.cancel(reason) : undefined)
      .catch(() => {})
      .finally(() => callback(err))
  }

  cancel(reason) {
    if (this.destroyed) return Promise.resolve()
    this._cancelReason = reason
    return new Promise((resolve) => {
      this.once('close', resolve)
      this.destroy(cancelError(reason))
    })
  }
}

export class RowWritable extends Writable {
  constructor(sessionPromise, { signal } = {}) {
    super({ objectMode: true })
    this._sessionPromise = sessionPromise
    this._session = null
    this._finished = false
    this._cancelReason = undefined
    this._completion = null
    this._completionPromise = new Promise((resolve, reject) => {
      this._completion = { resolve, reject }
    })
    this._completionPromise.catch(() => {})
    if (signal) {
      if (signal.aborted) {
        queueMicrotask(() => this.cancel(abortReason(signal)))
      } else {
        signal.addEventListener('abort', () => this.cancel(abortReason(signal)), { once: true })
      }
    }
  }

  async _resolveSession() {
    if (!this._session) this._session = await this._sessionPromise
    return this._session
  }

  _write(row, _enc, callback) {
    this._resolveSession()
      .then((session) => session.write(row))
      .then(() => callback(), (err) => callback(err))
  }

  _final(callback) {
    this._resolveSession()
      .then((session) => session.close())
      .then(
        (end) => {
          this._finished = true
          this._completion.resolve(end)
          callback()
        },
        (err) => {
          this._completion.reject(err)
          callback(err)
        },
      )
  }

  _destroy(err, callback) {
    if (err) this._completion.reject(err)
    const session = this._finished ? null : this._session
    const reason = this._cancelReason
    Promise.resolve(session && session.cancel ? session.cancel(reason) : undefined)
      .catch(() => {})
      .finally(() => callback(err))
  }

  completion() {
    return this._completionPromise
  }

  cancel(reason) {
    if (this.destroyed) return Promise.resolve()
    this._cancelReason = reason
    return new Promise((resolve) => {
      this.once('close', resolve)
      this.destroy(cancelError(reason))
    })
  }
}

function abortReason(signal) {
  const reason = signal?.reason
  if (typeof reason === 'string') return reason
  if (reason && typeof reason.message === 'string') return reason.message
  return 'aborted'
}

export function splitNdjson() {
  let buffer = ''
  const parseLine = (line, push, callback) => {
    const trimmed = line.trim()
    if (trimmed.length === 0) return true
    let parsed
    try {
      parsed = JSON.parse(trimmed)
    } catch (err) {
      callback(new RedDBError('NDJSON_PARSE_ERROR', `invalid NDJSON line: ${err.message}`))
      return false
    }
    const row = parsed && typeof parsed === 'object' && 'row' in parsed ? parsed.row : parsed
    push(row)
    return true
  }
  return new Transform({
    readableObjectMode: true,
    writableObjectMode: false,
    transform(chunk, _enc, callback) {
      buffer += chunk.toString('utf8')
      let nl
      while ((nl = buffer.indexOf('\n')) !== -1) {
        const line = buffer.slice(0, nl)
        buffer = buffer.slice(nl + 1)
        if (!parseLine(line, (row) => this.push(row), callback)) return
      }
      callback()
    },
    flush(callback) {
      if (parseLine(buffer, (row) => this.push(row), callback)) callback()
    },
  })
}

export function createSelectStream(client, sql, opts = {}) {
  if (typeof client.streamSelect !== 'function') {
    throw new RedDBError(
      'STREAMING_UNSUPPORTED',
      'the active transport does not support streaming reads (use red:// or http(s)://)',
    )
  }
  if (opts.cursor == null && (typeof sql !== 'string' || sql.trim().length === 0)) {
    throw new RedDBError('INVALID_STREAM_QUERY', 'stream() requires a non-empty SQL string')
  }
  const sessionPromise = Promise.resolve().then(() =>
    client.streamSelect({ sql, cursor: opts.cursor, signal: opts.signal }),
  )
  return new RowReadable(sessionPromise, { signal: opts.signal })
}

export function createInputStream(client, target, opts = {}) {
  if (typeof client.streamInput !== 'function') {
    throw new RedDBError(
      'STREAMING_UNSUPPORTED',
      'the active transport does not support streaming writes (use red:// or http(s)://)',
    )
  }
  if (typeof target !== 'string' || target.trim().length === 0) {
    throw new RedDBError('INVALID_STREAM_TARGET', 'inputStream() requires a non-empty target table')
  }
  const sessionPromise = Promise.resolve().then(() =>
    client.streamInput({
      target,
      columns: opts.columns,
      signal: opts.signal,
    }),
  )
  return new RowWritable(sessionPromise, { signal: opts.signal })
}
