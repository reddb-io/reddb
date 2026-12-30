import { RedDBError } from './core/errors.js'
import { classifyNdjsonFrame } from './core/ndjson.js'

export { classifyNdjsonFrame }

function cancelError(reason) {
  const suffix = typeof reason === 'string' && reason.length > 0 ? `: ${reason}` : ''
  return new RedDBError('STREAM_CANCELLED', `stream cancelled${suffix}`)
}

function toError(err) {
  return err instanceof Error ? err : new RedDBError('STREAM_ERROR', String(err))
}

function deferred() {
  let resolve
  let reject
  const promise = new Promise((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

function abortReason(signal) {
  const reason = signal?.reason
  if (typeof reason === 'string') return reason
  if (reason && typeof reason.message === 'string') return reason.message
  return 'aborted'
}

function attachEvents(target) {
  const listeners = new Map()
  target.on = (event, fn) => {
    let set = listeners.get(event)
    if (!set) {
      set = new Set()
      listeners.set(event, set)
    }
    set.add(fn)
    return target
  }
  target.off = (event, fn) => {
    listeners.get(event)?.delete(fn)
    return target
  }
  target.once = (event, fn) => {
    const wrapper = (...args) => {
      target.off(event, wrapper)
      fn(...args)
    }
    return target.on(event, wrapper)
  }
  return (event, ...args) => {
    const set = listeners.get(event)
    if (!set) return
    for (const fn of [...set]) {
      try {
        fn(...args)
      } catch {
      }
    }
  }
}

export class RowReadable {
  constructor(sessionPromise, { signal } = {}) {
    this._sessionPromise = sessionPromise
    this._session = null
    this._iter = null
    this._ended = false
    this._cancelled = false
    this._cancelReason = undefined
    this._cancelDone = null
    this._controller = null
    this.descriptor = null
    this.cursor = null
    this.endInfo = null
    this._emit = attachEvents(this)

    this._stream = new ReadableStream({
      start: (controller) => {
        this._controller = controller
      },
      pull: (controller) => this._pull(controller),
      cancel: (reason) => this._forwardCancel(reason),
    })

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

  async _pull(controller) {
    if (this._cancelled) return
    let iter
    try {
      iter = await this._resolveIter()
    } catch (err) {
      if (this._cancelled) return
      const e = toError(err)
      this._emit('error', e)
      controller.error(e)
      return
    }
    for (;;) {
      let result
      try {
        result = await iter.next()
      } catch (err) {
        if (this._cancelled) return
        const e = toError(err)
        this._emit('error', e)
        controller.error(e)
        return
      }
      if (this._cancelled) return
      const { value: frame, done } = result
      if (done) {
        this._ended = true
        this._emit('end', this.endInfo)
        controller.close()
        return
      }
      if (frame.type === 'descriptor') {
        this.descriptor = frame.value
        this._emit('descriptor', frame.value)
        continue
      }
      if (frame.type === 'cursor') {
        this.cursor = frame.value
        this._emit('cursor', frame.value)
        continue
      }
      if (frame.type === 'end') {
        this.endInfo = frame.value
        this._ended = true
        this._emit('end', frame.value)
        controller.close()
        return
      }
      controller.enqueue(frame.value)
      return
    }
  }

  _forwardCancel(reason) {
    return Promise.resolve(this._sessionPromise)
      .then((session) => (session && session.cancel ? session.cancel(reason) : undefined))
      .catch(() => {})
  }

  async *[Symbol.asyncIterator]() {
    const reader = this._stream.getReader()
    try {
      for (;;) {
        const { value, done } = await reader.read()
        if (done) return
        yield value
      }
    } finally {
      reader.releaseLock()
    }
  }

  cancel(reason) {
    if (this._cancelled || this._ended) return this._cancelDone ?? Promise.resolve()
    this._cancelled = true
    this._cancelReason = reason
    try {
      this._controller?.error(cancelError(reason))
    } catch {
    }
    this._emit('close')
    this._cancelDone = this._forwardCancel(reason)
    return this._cancelDone
  }
}

export class RowWritable {
  constructor(sessionPromise, { signal } = {}) {
    this._sessionPromise = sessionPromise
    this._sessionResolved = null
    this._finished = false
    this._cancelled = false
    this._cancelReason = undefined
    this._cancelDone = null
    this.endInfo = null
    this._emit = attachEvents(this)

    const completion = deferred()
    this._completionPromise = completion.promise
    this._resolveCompletion = completion.resolve
    this._rejectCompletion = completion.reject
    this._completionPromise.catch(() => {})

    this._stream = new WritableStream({
      write: async (row) => {
        const session = await this._resolveSession()
        await session.write(row)
      },
      close: async () => {
        const session = await this._resolveSession()
        const end = await session.close()
        this.endInfo = end
        this._finished = true
        this._resolveCompletion(end)
        this._emit('finish', end)
      },
      abort: async () => {
        const session = await this._resolveSession().catch(() => null)
        if (session && session.cancel) {
          try {
            await session.cancel(this._cancelReason)
          } catch {
          }
        }
      },
    })
    this._writer = this._stream.getWriter()
    this._writer.closed.then(
      () => {},
      (err) => {
        const e = this._cancelled ? cancelError(this._cancelReason) : toError(err)
        this._rejectCompletion(e)
        if (!this._cancelled) this._emit('error', e)
      },
    )

    if (signal) {
      if (signal.aborted) {
        queueMicrotask(() => this.cancel(abortReason(signal)))
      } else {
        signal.addEventListener('abort', () => this.cancel(abortReason(signal)), { once: true })
      }
    }
  }

  async _resolveSession() {
    if (!this._sessionResolved) {
      this._sessionResolved = await this._sessionPromise
    }
    return this._sessionResolved
  }

  write(row) {
    const p = this._writer.write(row)
    p.catch(() => {})
    return p
  }

  end() {
    const p = this._writer.close()
    p.catch(() => {})
    return p
  }

  completion() {
    return this._completionPromise
  }

  cancel(reason) {
    if (this._cancelled || this._finished) return this._cancelDone ?? Promise.resolve()
    this._cancelled = true
    this._cancelReason = reason
    this._rejectCompletion(cancelError(reason))
    this._emit('close')
    this._cancelDone = Promise.resolve(this._writer.abort(cancelError(reason))).catch(() => {})
    return this._cancelDone
  }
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
