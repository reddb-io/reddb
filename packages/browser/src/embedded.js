import { WASI, File, OpenFile, Directory, PreopenDirectory, ConsoleStdout, SyncOPFSFile, wasi } from '@bjorn3/browser_wasi_shim'

// All other files are private to this instance. A mounted file must already
// have an exclusive OPFS SyncAccessHandle for the entire instance lifetime.
const DATABASE = 'database.rdb'
function preopen(access, created, journal) {
  const root = new PreopenDirectory('/', [['tmp', new Directory([])]])
  if (!access) return root
  const mounts = new Map([[DATABASE, new SyncOPFSFile(access)]])
  if (!created) root.dir.contents.set(DATABASE, mounts.get(DATABASE))
  if (journal) {
    const path = DATABASE + '-uwal'
    const inode = new SyncOPFSFile(journal)
    mounts.set(path, inode)
    if (journal.getSize()) root.dir.contents.set(path, inode)
  }
  const create = root.dir.create_entry_for_path.bind(root.dir)
  root.dir.create_entry_for_path = (path, directory) => {
    const inode = mounts.get(path)
    if (!inode || directory) return create(path, directory)
    root.dir.contents.set(path, inode)
    return { ret: 0, entry: inode }
  }
  // An unlink or rename must not replace the mounted durable inode with RAM.
  const durable = new Set(mounts.values())
  const mounted = path => durable.has(root.path_lookup(path, 0).inode_obj)
  const unlinkFile = root.path_unlink_file.bind(root)
  root.path_unlink_file = path => mounted(path) ? wasi.ERRNO_PERM : unlinkFile(path)
  const unlink = root.path_unlink.bind(root)
  root.path_unlink = path => mounted(path)
    ? { ret: wasi.ERRNO_PERM, inode_obj: null } : unlink(path)
  const link = root.path_link.bind(root)
  root.path_link = (path, entry, allowDir) => mounted(path)
    ? wasi.ERRNO_PERM : link(path, entry, allowDir)
  return root
}

// WASI has no file-lock syscall. The browser owns the outer OPFS fence.
// Track descriptor locks inside the worker, independently for each inode.
function descriptorLocks(host) {
  const held = new Map()
  return {
    close(fd) { held.delete(fd); return host.wasiImport.fd_close(fd) },
    lock(fd, kind) {
      const file = host.fds[fd]?.file
      if (!file || kind < 0 || kind > 3) return 2
      if (!kind) { held.delete(fd); return 0 }
      for (const [other, lock] of held) {
        if (fd === other || file !== lock.file) continue
        if (kind === 3 || lock.kind === 3) {
          if (kind === lock.kind) return 1
        } else if (kind === 2 || lock.kind === 2) return 1
      }
      held.set(fd, { file, kind })
      return 0
    },
  }
}

// Rust owns request shaping, status handling, backoff and decoding. Worker XHR
// lets the synchronous embedded ABI use browser HTTP without blocking the page.
function providerImports(memory, enabled) {
  const decoder = new TextDecoder()
  let response, sleeper
  return {
    ai_http_send(ptr, len, timeout, size) {
      if (!enabled) return -1
      response = undefined
      const [method, url, headers, body] = JSON.parse(decoder.decode(new Uint8Array(memory(), ptr, len)))
      const request = new XMLHttpRequest()
      try {
        request.open(method, url, false)
        request.responseType = 'arraybuffer'
        request.timeout = timeout >>> 0
        for (const [name, value] of headers) request.setRequestHeader(name, value)
        request.send(body)
      } catch { return 0 }
      if (!request.status) return 0
      if (request.response?.byteLength > 10 * 1024 * 1024) return -2
      response = new Uint8Array(request.response)
      new DataView(memory()).setUint32(size, response.length, true)
      return request.status
    },
    ai_http_read(ptr, len) {
      new Uint8Array(memory(), ptr, len).set(response)
      response = undefined
    },
    ai_retry_wait(ms) {
      // The backing memory stays private to this worker, including on pages
      // without cross-origin isolation. Atomics.wait parks without spinning.
      sleeper ??= new Int32Array(new WebAssembly.Memory({ initial: 1, maximum: 1, shared: true }).buffer)
      Atomics.wait(sleeper, 0, 0, ms)
    },
  }
}

// Only the private preopened directory of each instance is visible to Rust.
export async function openEmbeddedRuntime(source, access, created = false, temp = false, memoryBudgetBytes, allowProviderRequests = false, journal) {
  const root = preopen(access, created, journal)
  const env = ['TMPDIR=/tmp']
  if (allowProviderRequests === true) env.push('REDDB_BROWSER_PROVIDER_REQUESTS=1')
  if (memoryBudgetBytes !== undefined) env.push('REDDB_MEMORY_BUDGET=' + memoryBudgetBytes)
  const host = new WASI(['reddb'], env, [
    new OpenFile(new File([])), ConsoleStdout.lineBuffered(console.info),
    ConsoleStdout.lineBuffered(console.error), root,
  ], { debug: false })
  let instance
  const locks = descriptorLocks(host)
  const imports = {
    reddb_host: {
      file_lock: locks.lock,
      ...providerImports(() => instance.exports.memory.buffer, allowProviderRequests === true),
    },
    wasi_snapshot_preview1: {
      ...host.wasiImport,
      fd_close: locks.close,
      random_get(start, length) {
        const bytes = new Uint8Array(instance.exports.memory.buffer, start, length)
        for (let offset = 0; offset < length; offset += 65536) {
          crypto.getRandomValues(bytes.subarray(offset, offset + 65536))
        }
        return 0
      },
    },
  }
  if (source instanceof WebAssembly.Module) {
    instance = await WebAssembly.instantiate(source, imports)
  } else {
    const binary = await fetch(source)
    if (!binary.ok) throw new Error('Unable to load the embedded RedDB WebAssembly module')
    instance = (await WebAssembly.instantiateStreaming(binary, imports)).instance
  }
  host.initialize(instance)
  const api = instance.exports
  if (api.reddb_abi_version() !== 1) throw new Error('Unsupported RedDB embedded ABI')
  const slots = api.malloc(12)
  if (!slots) throw new Error('Unable to allocate RedDB output slots')
  const word = offset => new DataView(api.memory.buffer).getUint32(slots + offset, true)
  const decoder = new TextDecoder()
  function take(pointer) {
    if (!pointer) return ''
    try {
      const bytes = new Uint8Array(api.memory.buffer)
      return decoder.decode(bytes.subarray(pointer, bytes.indexOf(0, pointer)))
    } finally { api.reddb_string_free(pointer) }
  }
  function check(status) {
    if (status) throw new Error(take(word(8)) || 'RedDB embedded operation failed')
  }
  const encoder = new TextEncoder()
  function allocate(text) {
    const bytes = encoder.encode(text + '\0')
    const ptr = api.malloc(bytes.length)
    if (!ptr) throw new Error('Unable to allocate RedDB input')
    new Uint8Array(api.memory.buffer).set(bytes, ptr)
    return ptr
  }
  const path = access ? allocate('/' + DATABASE) : temp ? allocate('tmp://') : 0
  try { check(api.reddb_open(path, slots, slots + 8)) }
  catch (error) { api.free(slots); throw error }
  finally { if (path) api.free(path) }
  const handle = word(0)
  let closed = false
  return {
    invoke(method, params = {}) {
      if (closed) throw new Error('RedDB embedded session is closed')
      const ptr = allocate(JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }))
      let status
      // A trap or a thrown host I/O error interrupts the Rust call. Retire
      // this instance before any cleanup can checkpoint a partial mutation.
      try { status = api.reddb_call(handle, ptr, slots + 4, slots + 8) }
      catch (cause) {
        closed = true
        throw Object.assign(new Error(cause.message || String(cause)), { code: 'EMBEDDED_FAILED' })
      }
      try {
        check(status)
        const response = JSON.parse(take(word(4)))
        if (response.error) throw Object.assign(new Error(response.error.message), { code: response.error.code })
        return response.result
      } finally { api.free(ptr) }
    },
    close() {
      if (closed) return
      closed = true
      try { check(api.reddb_close(handle, slots + 8)) }
      finally { api.free(slots) }
    },
  }
}
