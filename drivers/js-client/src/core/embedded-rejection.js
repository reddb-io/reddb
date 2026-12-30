import { RedDBError } from './errors.js'

export const EMBEDDED_REJECTION_MESSAGE =
  'embedded schemes (memory:// / tmp:// / file://) are not supported.\n'
  + 'Use the full `red` binary for in-memory or file-backed engines.'

export class EmbeddedNotSupported extends RedDBError {
  constructor(uri) {
    super('EmbeddedNotSupported', EMBEDDED_REJECTION_MESSAGE, { uri })
    this.name = 'EmbeddedNotSupported'
    this.uri = uri
  }
}

export function isEmbeddedUri(uri) {
  if (typeof uri !== 'string') return false
  const trimmed = uri.trim()
  if (
    trimmed === 'red://'
    || trimmed === 'red:'
    || trimmed === 'red:/'
    || trimmed === 'red:///'
    || trimmed === 'red://:memory'
    || trimmed === 'red://:memory:'
  ) {
    return true
  }
  if (trimmed.startsWith('red:///')) return true
  if (['memory://', 'memory:', 'tmp://', 'tmp:'].includes(trimmed)) return true
  if (trimmed.startsWith('file://')) return true
  return false
}

export function rejectEmbeddedUri(uri) {
  if (typeof uri !== 'string' || uri.length === 0) {
    throw new TypeError(
      "connect() requires a URI string (e.g. 'red://localhost:5050' or 'grpc://host:55055')",
    )
  }
  if (isEmbeddedUri(uri)) {
    throw new EmbeddedNotSupported(uri)
  }
  return uri.trim()
}
