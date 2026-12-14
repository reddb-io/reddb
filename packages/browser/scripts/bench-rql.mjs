import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { readFileSync, writeFileSync } from 'node:fs'
import { cpus } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { parseArgs } from 'node:util'
import { wasiSdk } from './wasi-sdk.mjs'

const root = fileURLToPath(new URL('../../../', import.meta.url))
const { values: { target, check, out } } = parseArgs({ options: {
  target: { type: 'string', default: 'all' },
  check: { type: 'boolean', default: false },
  out: { type: 'string' },
} })
assert(['native', 'wasm', 'all'].includes(target), 'Expected --target native, wasm or all')
const args = check ? [] : ['--bench']

function exec(command, args, env = process.env) {
  return execFileSync(command, args, {
    cwd: root, env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'],
  }).trim()
}

async function compile(wasm) {
  const env = { ...process.env }
  const build = ['build', '--locked', '--release', '-p', 'reddb-io-rql',
    '--bench', 'parsing', '--bench', 'allocations', '--message-format=json-render-diagnostics']
  if (wasm) {
    build.push('--target', 'wasm32-wasip1')
    if (!env.CC_wasm32_wasip1 || !env.AR_wasm32_wasip1 || !env.WASI_SYSROOT) {
      const metadata = JSON.parse(exec('cargo', ['metadata', '--format-version', '1', '--no-deps']))
      const sdk = await wasiSdk(metadata.target_directory)
      const ext = process.platform === 'win32' ? '.exe' : ''
      env.CC_wasm32_wasip1 ??= join(sdk, 'bin', 'clang' + ext)
      env.AR_wasm32_wasip1 ??= join(sdk, 'bin', 'llvm-ar' + ext)
      env.WASI_SYSROOT ??= join(sdk, 'share', 'wasi-sysroot')
    }
  }
  const bins = {}
  for (const line of exec('cargo', build, env).split('\n')) {
    const artifact = JSON.parse(line)
    if (artifact.executable && artifact.target.kind.includes('bench')) {
      bins[artifact.target.name] = artifact.executable
    }
  }
  assert(bins.parsing && bins.allocations, 'Missing RQL benchmark binaries')
  return bins
}

function combine(timing, memory) {
  const pairs = new Set(timing.map(row => row.case + '/' + row.stage))
  assert.equal(pairs.size, 60, 'Expected the 50 SQL measurements plus ten borrowed lexer cases')
  assert(pairs.has('insert100/lexer_borrowed'))
  assert(pairs.has('insert100/parse_reuse'))
  assert.equal(timing.length, pairs.size)
  assert.equal(memory.length, timing.length)
  return timing.map((row, i) => {
    const { allocs, reallocs, requested_bytes, ...key } = memory[i]
    assert.deepEqual(key, { case: row.case, stage: row.stage, bytes: row.bytes })
    assert([allocs, reallocs, requested_bytes].every(Number.isSafeInteger))
    if (!check) assert(row.median_ns > 0, 'Unresolved timer for ' + row.case + '/' + row.stage)
    return { ...row, allocs, reallocs, requested_bytes }
  })
}

function native(bin) {
  return exec(bin, args).split('\n').map(line => JSON.parse(line))
}

async function inBrowser(page, bin) {
  return page.evaluate(async ({ bytes, args }) => {
    const { WASI, File, OpenFile, ConsoleStdout } = globalThis.WasiShim
    const output = []
    const errors = []
    const host = new WASI(['rql', ...args], [], [
      new OpenFile(new File([])),
      ConsoleStdout.lineBuffered(line => output.push(line)),
      ConsoleStdout.lineBuffered(line => errors.push(line)),
    ])
    const { instance } = await WebAssembly.instantiate(
      Uint8Array.from(atob(bytes), c => c.charCodeAt(0)), { wasi_snapshot_preview1: host.wasiImport })
    try {
      const code = host.start(instance)
      if (code !== 0) throw new Error('WASI exit ' + code)
    } catch (error) {
      throw new Error([error, ...errors].join('\n'))
    }
    return output.map(line => JSON.parse(line))
  }, { bytes: readFileSync(bin).toString('base64'), args })
}

const results = []
const nativeBins = target !== 'wasm' && await compile(false)
const wasmBins = target !== 'native' && await compile(true)
if (nativeBins) {
  results.push({ target: 'native', rows: combine(native(nativeBins.parsing), native(nativeBins.allocations)) })
}
if (wasmBins) {
  const { build } = await import('vite')
  const { chromium, firefox, webkit } = await import('playwright')
  const [shim] = await build({
    configFile: false, logLevel: 'error',
    build: {
      write: false,
      lib: {
        entry: fileURLToPath(import.meta.resolve('@bjorn3/browser_wasi_shim')),
        name: 'WasiShim', formats: ['iife'],
      },
    },
  })
  for (const name of (process.env.REDDB_BROWSER_BROWSERS || 'chromium,firefox').split(',')) {
    const browser = await { chromium, firefox, webkit }[name].launch()
    try {
      const page = await browser.newPage()
      await page.addScriptTag({ content: shim.output[0].code })
      const timing = await inBrowser(page, wasmBins.parsing)
      const memory = await inBrowser(page, wasmBins.allocations)
      results.push({ target: 'wasm32-wasip1', browser: name, version: browser.version(), rows: combine(timing, memory) })
    } finally {
      await browser.close()
    }
  }
}
const report = JSON.stringify({
  revision: exec('git', ['rev-parse', 'HEAD']), rustc: exec('rustc', ['-Vv']),
  node: process.version, platform: process.platform, cpu: cpus()[0]?.model, check, results,
}, null, 2) + '\n'
if (out) writeFileSync(out, report)
else process.stdout.write(report)
