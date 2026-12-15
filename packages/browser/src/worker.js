import init, * as wasm from './wasm/reddb_wasm.js'
import { RUNTIME_ABI_VERSION, VALUE_ENCODING, MAX_QUERY_PARAMETERS, MAX_DATABASE_BACKUP_BYTES } from './protocol.js'

let embedded
let artifact
let database
let access
let release
let ownership
let queue = Promise.resolve()
let initialized
let databaseName
const vaultKeys = new Map()

function initialize() {
  return initialized ??= (async () => {
    await init()
    if (typeof wasm.runtimeInfo !== 'function') throw error('VERSION_MISMATCH', 'WASM runtime metadata is missing')
    let info
    try { info = wasm.runtimeInfo() }
    catch { throw error('VERSION_MISMATCH', 'WASM binary does not expose the expected runtime ABI') }
    if (info.abiVersion !== RUNTIME_ABI_VERSION || info.valueEncoding !== VALUE_ENCODING) {
      throw error('VERSION_MISMATCH', 'WASM runtime ABI does not match this worker')
    }
    return info
  })()
}

function error(code, message) {
  return Object.assign(new Error(message), { code })
}

function synchronous(value) {
  if (value && typeof value.then === 'function') {
    value.catch(() => {})
    throw error('STORAGE_UNSUPPORTED', 'This browser implements asynchronous OPFS access; synchronous access is required')
  }
  return value
}

async function openEmbeddedRuntime(access, created, { temp, initialSql = [], memoryBudgetBytes, allowProviderRequests, journal } = {}) {
  const host = new URL('./wasm/embedded-host.js', import.meta.url)
  const { openEmbeddedRuntime } = await import(/* @vite-ignore */ host.href)
  const runtime = await openEmbeddedRuntime(new URL('./wasm/reddb_ffi.wasm', import.meta.url), access, created, temp, memoryBudgetBytes, allowProviderRequests, journal)
  try {
    for (const sql of initialSql) runtime.invoke('query', { sql })
    return runtime
  } catch (failure) {
    runtime.close()
    throw failure
  }
}

async function open(name, kind = 'artifact', create = false, { backup, filePath = [name + '.rdb'], initialSql, memoryBudgetBytes, allowProviderRequests } = {}) {
  const sqlDatabase = kind !== 'artifact'
  const restoring = backup !== undefined
  if (kind !== 'embedded') await initialize()
  if (embedded || artifact || database) throw error('INVALID_ARGUMENT', 'This worker already owns an open file')
  const path = filePath.join('/')
  const lockName = path.endsWith('.rdb') ? 'reddb-browser:' + path.slice(0, -4) : 'reddb-browser-file:' + path
  const filename = filePath.at(-1)
  await new Promise((resolve, reject) => {
    ownership = navigator.locks.request(lockName, { ifAvailable: true }, async (lock) => {
      if (!lock) throw error('FILE_BUSY', 'This artifact is already open in another worker or tab')
      let directory
      let journalDirectory, journal
      let emptyJournal = false
      let created = false
      let opened = false
      try {
        const root = await navigator.storage.getDirectory()
        directory = await root.getDirectoryHandle('reddb-browser', { create: !sqlDatabase || create || restoring })
        for (const segment of filePath.slice(0, -1)) directory = await directory.getDirectoryHandle(segment, { create })
        let file
        try {
          file = await directory.getFileHandle(filename, { create: !sqlDatabase })
          if (restoring) throw error('DATABASE_EXISTS', 'Restore requires a new database name; existing files are never overwritten')
        }
        catch (failure) {
          if (!sqlDatabase || (!create && !restoring) || failure.name !== 'NotFoundError') throw failure
          file = await directory.getFileHandle(filename, { create: true })
          created = true
        }
        if (typeof file.createSyncAccessHandle !== 'function') {
          throw error('STORAGE_UNSUPPORTED', 'This browser does not support synchronous OPFS access in a dedicated worker')
        }
        access = await file.createSyncAccessHandle()
        if (kind === 'embedded') {
          // Keep the paged engine's native WAL in a separate OPFS namespace.
          // It shares the database Web Lock, including restore and recovery.
          journalDirectory = await root.getDirectoryHandle('reddb-browser-journals', { create: true })
          for (const segment of filePath.slice(0, -1)) journalDirectory = await journalDirectory.getDirectoryHandle(segment, { create: true })
          const journalFile = await journalDirectory.getFileHandle(filename, { create: true })
          journal = await journalFile.createSyncAccessHandle()
          if (created && synchronous(journal.getSize())) {
            synchronous(journal.truncate(0))
            synchronous(journal.flush())
          }
        }
        if (restoring) {
          let offset = 0
          while (offset < backup.byteLength) {
            const written = synchronous(access.write(backup.subarray(offset, offset + 1024 * 1024), { at: offset }))
            if (!written) throw error('ARTIFACT_ERROR', 'Unable to write the complete database backup')
            offset += written
          }
          synchronous(access.flush())
          backup = undefined
        }
        const fileIo = {
          readAt: (buffer, offset) => synchronous(access.read(buffer, { at: offset })),
          writeAt: (buffer, offset) => synchronous(access.write(buffer, { at: offset })),
          getSize: () => synchronous(access.getSize()),
          truncate: (size) => synchronous(access.truncate(size)),
          flush: () => synchronous(access.flush()),
        }
        if (kind === 'embedded') {
          embedded = await openEmbeddedRuntime({
            getSize: fileIo.getSize, truncate: fileIo.truncate, flush: fileIo.flush,
            read: (buffer, { at }) => fileIo.readAt(buffer, at),
            write: (buffer, { at }) => fileIo.writeAt(buffer, at),
          }, created && !restoring, { initialSql: created && !restoring ? initialSql : undefined, memoryBudgetBytes, allowProviderRequests, journal })
        } else if (sqlDatabase) database = created && !restoring
          ? wasm.BrowserDatabase.create(fileIo, name, Date.now())
          : wasm.BrowserDatabase.open(fileIo, name)
        else artifact = fileIo.getSize() === 0
            ? wasm.BrowserArtifact.create(fileIo, name, Date.now())
            : wasm.BrowserArtifact.open(fileIo, name)
        databaseName = sqlDatabase ? name : undefined
        opened = true
        const lifetime = new Promise((resolveRelease) => { release = resolveRelease })
        resolve()
        await lifetime
        if (journal) emptyJournal = synchronous(journal.getSize()) === 0
      } catch (failure) {
        const reported = sqlDatabase && failure.name === 'NotFoundError'
          ? error('DATABASE_NOT_FOUND', 'The local .rdb file does not exist') : failure
        throw reported
      } finally {
        artifact?.free()
        artifact = undefined
        database?.free()
        database = undefined
        databaseName = undefined
        try { if (journal) synchronous(journal.close()) }
        finally { try { if (access) synchronous(access.close()) } finally { access = undefined } }
        // Reject through ownership.catch only after cleanup, before the SDK can
        // terminate this Worker. An interrupted restore may leave a new file;
        // existing destinations are always preserved.
        if ((restoring || kind === 'embedded') && created && !opened) {
          await directory.removeEntry(filename)
        }
        if (journal && (emptyJournal || (created && !opened))) await journalDirectory.removeEntry(filename)
      }
    })
    // Observe early lock/open failures, including ifAvailable returning null.
    ownership.catch(reject)
  })
}

function bytes(value) {
  if (!(value instanceof Uint8Array)) throw error('INVALID_ARGUMENT', 'Expected a Uint8Array')
  return value
}

function backupBytes(value) {
  const backup = bytes(value)
  if (!backup.byteLength || backup.byteLength > MAX_DATABASE_BACKUP_BYTES) {
    throw error('INVALID_ARGUMENT', 'Expected a nonempty .rdb backup of at most 256 MiB')
  }
  return backup
}

function exportBackup() {
  const size = synchronous(access.getSize())
  if (!Number.isSafeInteger(size) || size < 1 || size > MAX_DATABASE_BACKUP_BYTES) {
    throw error('BACKUP_SIZE_LIMIT', 'Database backups must fit within 256 MiB')
  }
  synchronous(access.flush())
  const backup = new Uint8Array(size)
  let offset = 0
  while (offset < size) {
    const read = synchronous(access.read(backup.subarray(offset, offset + 1024 * 1024), { at: offset }))
    if (!read) throw error('ARTIFACT_ERROR', 'Unable to read the complete database backup')
    offset += read
  }
  return backup
}

// Some WebViews expose OPFS but deny access or provide only asynchronous handles.
async function probeStorage() {
  if (!navigator.locks?.request || !navigator.storage?.getDirectory ||
      !globalThis.FileSystemFileHandle?.prototype.createSyncAccessHandle) return 'STORAGE_UNSUPPORTED'
  const name = 'reddb-probe-' + crypto.randomUUID()
  try {
    return await navigator.locks.request(name, async () => {
      const root = await navigator.storage.getDirectory()
      const file = await root.getFileHandle(name, { create: true })
      try {
        const handle = await file.createSyncAccessHandle()
        try {
          const byte = new Uint8Array(1)
          if (synchronous(handle.write(Uint8Array.of(42), { at: 0 })) !== 1) return 'STORAGE_IO'
          synchronous(handle.flush())
          if (synchronous(handle.read(byte, { at: 0 })) !== 1 || byte[0] !== 42) return 'STORAGE_IO'
          return null
        } finally { synchronous(handle.close()) }
      } finally { await root.removeEntry(name) }
    })
  } catch (failure) {
    if (failure.code === 'STORAGE_UNSUPPORTED' || failure.name === 'NotSupportedError') return 'STORAGE_UNSUPPORTED'
    if (failure.name === 'NotAllowedError' || failure.name === 'SecurityError') return 'STORAGE_DENIED'
    if (failure.name === 'QuotaExceededError') return 'STORAGE_QUOTA'
    throw failure
  }
}

async function execute(method, params) {
  if (method === 'initialize' || method === 'info') return initialize()
  if (method === 'probeStorage') return probeStorage()
  if (method === 'openEmbedded') {
    if (embedded || artifact || database) throw error('INVALID_ARGUMENT', 'This worker already owns a database')
    if (params.name !== undefined) return open(params.name, 'embedded', params.create, {
      backup: params.backup === undefined ? undefined : backupBytes(params.backup),
      initialSql: params.initialSql, memoryBudgetBytes: params.memoryBudgetBytes, allowProviderRequests: params.allowProviderRequests,
    })
    if (params.path !== undefined) {
      const segments = params.path.replace(/^\/+/, '').split('/')
      if (segments.some(part => !part || part === '.' || part === '..' || part.includes('\\') || part.includes('\0'))) {
        throw error('INVALID_NAME', 'Expected a file path within OPFS')
      }
      return open(undefined, 'embedded', true, { filePath: segments, memoryBudgetBytes: params.memoryBudgetBytes, allowProviderRequests: params.allowProviderRequests })
    }
    embedded = await openEmbeddedRuntime(undefined, false, params)
    return
  }
  if (method === 'invoke' && embedded) return embedded.invoke(params.method, params.params)
  if (method === 'clearAskSession' && embedded) return embedded.clearAskSession()
  if (method === 'exportBackup' && embedded) {
    if (!access) throw error('INVALID_ARGUMENT', 'Export requires a named OPFS database')
    // Paged files may still have committed frames in their journal. The worker
    // serializes checkpoint and copy with every operation on the exclusive owner.
    try { embedded.invoke('checkpoint', {}); return exportBackup() }
    catch (failure) {
      if (failure.code === 'BACKUP_SIZE_LIMIT') throw failure
      throw error('EMBEDDED_FAILED', failure.message)
    }
  }
  if (method === 'open') return open(params.name)
  if (method === 'restoreDatabase') return open(params.name, 'database', false, { backup: backupBytes(params.backup) })
  if (method === 'openDatabase') {
    if (typeof params.create !== 'boolean') throw error('INVALID_ARGUMENT', 'Expected a boolean create option')
    return open(params.name, 'database', params.create)
  }
  if (method === 'validateQuery' || method === 'executeScalar') {
    await initialize()
    if (typeof params.sql !== 'string') throw error('INVALID_ARGUMENT', 'Expected an RQL string')
    return method === 'validateQuery' ? wasm.validateQuery(params.sql) : wasm.executeScalar(params.sql)
  }
  if (method === 'close') {
    if (embedded) {
      try { embedded.close() }
      finally {
        embedded = undefined
        if (access) { release(); await ownership }
      }
      return
    }
    if (artifact || database) {
      release()
      await ownership
    }
    return
  }
  if (!artifact && !database) throw error('CLOSED', 'The file is not open')
  if (database) {
    if (method.startsWith('vault')) {
      if (typeof database.vaultInitialized !== 'function') throw error('VERSION_MISMATCH', 'WASM local Vault support is missing')
      if (method === 'vaultLock') { vaultKeys.get(databaseName)?.free(); vaultKeys.delete(databaseName); return }
      if (method === 'vaultStatus') {
        const initialized = database.vaultInitialized()
        const key = vaultKeys.get(databaseName)
        if (key) {
          try { database.vaultKeys(key) }
          catch (failure) {
            key.free(); vaultKeys.delete(databaseName)
            if (failure.code !== 'VAULT_LOCKED') throw failure
          }
        }
        return { initialized, locked: !vaultKeys.has(databaseName) }
      }
      if (method === 'vaultUnlock') {
        if (typeof params.password !== 'string' || typeof params.create !== 'boolean') throw error('INVALID_ARGUMENT', 'Expected a Vault password and explicit creation option')
        // Drop an earlier key even on failed unlock; never keep a stale unlocked state.
        vaultKeys.get(databaseName)?.free(); vaultKeys.delete(databaseName)
        const key = database.vaultUnlock(params.password, params.create)
        params.password = undefined
        vaultKeys.set(databaseName, key)
        return
      }
      const key = vaultKeys.get(databaseName)
      if (!key) throw error('VAULT_LOCKED', 'Unlock this local Vault first')
      if (method === 'vaultKeys') return database.vaultKeys(key)
      if (typeof params.name !== 'string') throw error('INVALID_ARGUMENT', 'Expected a Vault key name')
      if (method === 'vaultReveal') return database.vaultReveal(key, params.name) ?? null
      if (method === 'vaultPut' || method === 'vaultDelete') {
        if (method === 'vaultPut' && typeof params.value !== 'string') throw error('INVALID_ARGUMENT', 'Expected a string secret')
        return database.vaultPut(key, params.name, method === 'vaultDelete' ? undefined : params.value)
      }
      throw error('INVALID_ARGUMENT', 'Unknown Vault operation')
    }
    if (method === 'catalog') {
      if (typeof database.catalog !== 'function') throw error('VERSION_MISMATCH', 'WASM catalog inspection is missing')
      return database.catalog()
    }
    if (method === 'readQuery') {
      if (typeof params.sql !== 'string' || !Array.isArray(params.params) || params.params.length > MAX_QUERY_PARAMETERS || !Array.isArray(params.scopes) || params.scopes.length > 64) throw error('INVALID_ARGUMENT', 'Expected SQL, parameters and at most 64 inspection scopes')
      if (typeof database.readQuery !== 'function') throw error('VERSION_MISMATCH', 'WASM scoped reads are missing')
      return database.readQuery(params.sql, params.params, params.scopes)
    }
    if (method === 'inTransaction') return database.inTransaction()
    if (method === 'exportBackup') {
      try { database.checkHealthy(); return exportBackup() }
      catch (failure) {
        if (failure.code !== 'DATABASE_ERROR' && failure.code !== 'BACKUP_SIZE_LIMIT') {
          release()
          await ownership
        }
        throw failure
      }
    }
    if (method !== 'query' && method !== 'queryWithParams') throw error('QUERY_UNSUPPORTED', 'This database handle exposes local SQL')
    if (typeof params.sql !== 'string') throw error('INVALID_ARGUMENT', 'Expected an RQL string')
    if (method === 'queryWithParams') {
      if (!Array.isArray(params.params) || params.params.length > MAX_QUERY_PARAMETERS) {
        throw error('INVALID_ARGUMENT', 'Expected an array of at most 65536 positional parameters')
      }
      if (typeof database.queryWithParams !== 'function') throw error('VERSION_MISMATCH', 'WASM parameter binding is missing')
      return database.queryWithParams(params.sql, params.params, Date.now())
    }
    return database.query(params.sql, Date.now())
  }
  switch (method) {
    case 'generation': return artifact.generation()
    case 'readWal': return artifact.readWal()
    case 'readSnapshot': return artifact.readSnapshot()
    case 'append':
      if (!Array.isArray(params.payloads)) throw error('INVALID_ARGUMENT', 'Expected an array of WAL payloads')
      return artifact.append(params.payloads.map(bytes))
    case 'checkpoint':
      if (!Number.isInteger(params.minWalBytes) || params.minWalBytes < 0 || params.minWalBytes > 0xffffffff) {
        throw error('INVALID_ARGUMENT', 'WAL capacity must be an unsigned 32-bit integer')
      }
      return artifact.checkpoint(bytes(params.snapshot), params.minWalBytes)
    default: throw error('INVALID_ARGUMENT', `Unknown artifact operation: ${method}`)
  }
}

self.onmessage = ({ data }) => {
  const { id, method, params = {} } = data ?? {}
  if (data?.abiVersion !== RUNTIME_ABI_VERSION) {
    self.postMessage({ abiVersion: RUNTIME_ABI_VERSION, id, error: { code: 'VERSION_MISMATCH', message: 'SDK runtime ABI does not match this worker' } })
    return
  }
  // Opening is asynchronous; all following operations wait for ownership.
  queue = queue.then(async () => {
    try {
      const result = await execute(method, params)
      self.postMessage({ abiVersion: RUNTIME_ABI_VERSION, id, result }, method === 'exportBackup' ? [result.buffer] : [])
    } catch (failure) {
      self.postMessage({ abiVersion: RUNTIME_ABI_VERSION, id, error: { code: failure.code || 'ARTIFACT_ERROR', message: failure.message || String(failure) } })
    }
  })
}
