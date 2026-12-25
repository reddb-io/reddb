// Checks the Rust code of both browser engines without building the package.
// It needs no installed npm packages.
import { execFileSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { wasiSdk } from './wasi-sdk.mjs'

const root = fileURLToPath(new URL('../../../', import.meta.url))
const toolchain = readFileSync(join(root, 'rust-toolchain.toml'), 'utf8').match(/channel\s*=\s*"([^"]+)"/)[1]
const targets = ['wasm32-unknown-unknown', 'wasm32-wasip1']
execFileSync('rustup', ['target', 'add', '--toolchain', toolchain, ...targets], { stdio: 'inherit' })

// The embedded engine compiles C code too.
const sdk = await wasiSdk(join(root, 'target'))
const env = {
  ...process.env,
  CC_wasm32_wasip1: join(sdk, 'bin', 'clang'),
  AR_wasm32_wasip1: join(sdk, 'bin', 'llvm-ar'),
  WASI_SYSROOT: join(sdk, 'share', 'wasi-sysroot'),
}
const check = (target, ...options) => execFileSync(
  'cargo', ['+' + toolchain, 'check', '--locked', '--target', target, ...options],
  { cwd: root, stdio: 'inherit', env },
)
check('wasm32-unknown-unknown', '-p', 'reddb-io-wasm')
check('wasm32-wasip1', '-p', 'reddb-io-ffi', '--lib')
