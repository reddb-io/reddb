import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { copyFileSync, mkdirSync, readFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { build } from 'vite'
import { wasiSdk } from './wasi-sdk.mjs'

const root = fileURLToPath(new URL('../../../', import.meta.url))
const out = resolve(root, 'packages/browser/src/wasm')
const toolchain = readFileSync(join(root, 'rust-toolchain.toml'), 'utf8').match(/channel\s*=\s*"([^"]+)"/)[1]
const metadata = JSON.parse(execFileSync('cargo', ['+' + toolchain, 'metadata', '--format-version', '1', '--no-deps'], { cwd: root, encoding: 'utf8' }))
execFileSync('rustup', ['target', 'add', '--toolchain', toolchain, 'wasm32-wasip1'], { stdio: 'inherit' })
const env = { ...process.env }
if (!env.CC_wasm32_wasip1 || !env.AR_wasm32_wasip1 || !env.WASI_SYSROOT) {
  const sdk = await wasiSdk(metadata.target_directory)
  const ext = process.platform === 'win32' ? '.exe' : ''
  env.CC_wasm32_wasip1 ??= join(sdk, 'bin', 'clang' + ext)
  env.AR_wasm32_wasip1 ??= join(sdk, 'bin', 'llvm-ar' + ext)
  env.WASI_SYSROOT ??= join(sdk, 'share', 'wasi-sysroot')
}
// Include the source digest in the link argument so Cargo relinks after C edits.
const heap = join(root, 'packages/browser/scripts/wasm-heap.c')
const digest = createHash('sha256').update(readFileSync(heap)).digest('hex').slice(0, 16)
const object = join(metadata.target_directory, 'wasm-heap-' + digest + '.o')
mkdirSync(metadata.target_directory, { recursive: true })
execFileSync(env.CC_wasm32_wasip1, ['--target=wasm32-wasip1', '--sysroot=' + env.WASI_SYSROOT,
  '-O3', '-c', heap, '-o', object], { cwd: root, stdio: 'inherit', env })
const args = ['rustc', '--locked', '-p', 'reddb-io-ffi', '--lib', '--release', '--target', 'wasm32-wasip1', '--',
  '-C', 'strip=symbols', '-C', 'link-arg=--wrap=sbrk', '-C', 'link-arg=' + object,
  '-C', 'link-arg=-zstack-size=8388608', '-C', 'link-arg=--export=malloc', '-C', 'link-arg=--export=free']
execFileSync('cargo', ['+' + toolchain, ...args], { cwd: root, stdio: 'inherit', env })
mkdirSync(out, { recursive: true })
copyFileSync(join(metadata.target_directory, 'wasm32-wasip1/release/reddb_ffi.wasm'), join(out, 'reddb_ffi.wasm'))
await build({
  configFile: false,
  build: {
    outDir: out, emptyOutDir: false,
    rolldownOptions: { external: /^node:/ },
    lib: {
      entry: {
        'embedded-host': resolve(root, 'packages/browser/src/embedded.js'),
        'embedded-driver': resolve(root, 'packages/browser/scripts/embedded-driver.mjs'),
      },
      formats: ['es'], fileName: (_format, name) => name + '.js',
    },
  },
})
const shim = dirname(fileURLToPath(import.meta.resolve('@bjorn3/browser_wasi_shim')))
copyFileSync(join(shim, '../LICENSE-MIT'), join(out, 'LICENSE-wasi-shim'))
copyFileSync(resolve(root, 'drivers/js/index.d.ts'), join(out, 'embedded-driver.d.ts'))
