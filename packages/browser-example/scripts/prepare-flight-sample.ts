import { closeSync, fstatSync, ftruncateSync, openSync, readSync, writeSync } from 'node:fs'
import { mkdir, mkdtemp, readFile, rmdir, unlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createRequire } from 'node:module'
import { pathToFileURL } from 'node:url'
import { gzipSync } from 'node:zlib'
import type { Database } from '@reddb-io/browser'
import { populateFlights, seedStations } from '../src/flight-directory.ts'
import { flightSampleMemoryBytes, migrateFlightModels } from '../src/flight-models.ts'
import { migrateFareSeries } from '../src/fare-series.ts'

type Seed = (db: Pick<Database, 'query'>) => Promise<void>

export async function createDatabaseImage(root: string, seed: Seed, upgrade?: Seed) {
  const require = createRequire(join(root, 'package.json'))
  const wasm = new URL('./src/wasm/reddb_wasm.js', pathToFileURL(require.resolve('@reddb-io/browser/package.json')))
  const { BrowserArtifact, BrowserDatabase, initSync } = await import(wasm.href)
  initSync({ module: await readFile(new URL('reddb_wasm_bg.wasm', wasm)) })
  const temporary = await mkdtemp(join(tmpdir(), 'reddb-flight-sample-'))
  const path = join(temporary, 'sample.rdb'), fd = openSync(path, 'wx+')
  try {
    // The pinned browser Wasm writes its native artifact through the same synchronous I/O interface as OPFS.
    const handle = {
      readAt: (buffer: Uint8Array, at: number) => readSync(fd, buffer, 0, buffer.length, at),
      writeAt: (buffer: Uint8Array, at: number) => writeSync(fd, buffer, 0, buffer.length, at),
      truncate: (size: number) => ftruncateSync(fd, size), getSize: () => fstatSync(fd).size, flush() {},
    }
    const db = BrowserDatabase.create(handle, 'flight-sample', 0)
    try {
      const writer = { query: async (sql: string, params?: unknown[]) => params ? db.queryWithParams(sql, params, 0) : db.query(sql, 0) }
      await seed(writer)
      db.checkHealthy()
    } finally { db.free() }
    if (upgrade) {
      // Ship a native checkpoint. Replaying the bulk-import WAL at first open
      // otherwise reads several gigabytes through the browser's OPFS handle.
      const { openEmbeddedRuntime } = await import(new URL('embedded-host.js', wasm).href)
      const bytes = await readFile(new URL('reddb_ffi.wasm', wasm))
      const binary = URL.createObjectURL(new Blob([bytes], { type: 'application/wasm' }))
      try {
        const native = await openEmbeddedRuntime(binary, {
          ...handle,
          read: (buffer: Uint8Array, { at }: { at: number }) => handle.readAt(buffer, at),
          write: (buffer: Uint8Array, { at }: { at: number }) => handle.writeAt(buffer, at),
        }, false, false, flightSampleMemoryBytes)
        try {
          await upgrade({
            query: async (sql, params = []) => native.invoke('query', { sql, params, result_format: 'table' }),
          })
        } finally { native.close() }
      } finally { URL.revokeObjectURL(binary) }

      // The build file still contains older import checkpoints. Repack only the
      // published snapshot, and never discard committed WAL entries.
      const source = BrowserArtifact.open(handle, 'flight-sample')
      let snapshot: Uint8Array | undefined
      try {
        if (source.readWal().length) throw new Error('The flight sample still has uncheckpointed writes')
        snapshot = source.readSnapshot()
      } finally { source.free() }
      if (!snapshot) throw new Error('The flight sample has no checkpoint')
      handle.truncate(0)
      const compact = BrowserArtifact.create(handle, 'flight-sample', 0)
      try { compact.checkpoint(snapshot, 0) }
      finally { compact.free() }
    }
    return await readFile(path)
  } finally {
    closeSync(fd)
    await unlink(path)
    await rmdir(temporary)
  }
}

export async function prepareFlightSample(root: string) {
  const image = await createDatabaseImage(root, async db => {
    await seedStations(db)
    await populateFlights(db, new Set(), async () => JSON.parse(await readFile(join(root, 'src/flight-directory.json'), 'utf8')))
  }, async db => {
    await migrateFareSeries(db, new Set(['flight_prices']))
    await migrateFlightModels(db)
  })
  const generated = join(root, '.generated')
  await mkdir(generated, { recursive: true })
  const compressed = gzipSync(image)
  await writeFile(join(generated, 'flight-sample.rdb.gz'), compressed)
  return { downloadMB: Math.round(compressed.length / 1e6), storageMB: Math.round(image.length / 1e6) }
}
