export class RedDBError extends Error {
  constructor(code, message, data) {
    super(message)
    this.name = 'RedDBError'
    this.code = code
    this.data = data ?? null
  }
}
