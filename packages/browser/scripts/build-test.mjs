import { execFileSync } from 'node:child_process'
import { readFileSync, mkdirSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = resolve(dirname(fileURLToPath(import.meta.url)), '../../..')
const toolchain = readFileSync(resolve(root, 'rust-toolchain.toml'), 'utf8').match(/channel\s*=\s*"([^"]+)"/)[1]
execFileSync('cargo', [`+${toolchain}`, 'build', '--locked', '-p', 'reddb-io-engine', '--example', 'browser_conformance', '--target', 'wasm32-unknown-unknown', '--release'], { cwd: root, stdio: 'inherit' })
const metadata = JSON.parse(execFileSync('cargo', [`+${toolchain}`, 'metadata', '--format-version', '1', '--no-deps'], { cwd: root, encoding: 'utf8' }))
const out = resolve(root, 'packages/browser/test/wasm')
mkdirSync(out, { recursive: true })
// Exercise both kernels without requiring SIMD in the distributed browser module.
for (const feature of ['-simd128', '+simd128']) {
  const output = resolve(out, 'cosine.wasm')
  execFileSync('rustc', [
    `+${toolchain}`, '--edition=2021', '--crate-type=cdylib', '--target=wasm32-unknown-unknown',
    '-O', '-C', `target-feature=${feature}`, 'packages/browser/test/cosine.rs', '-o', output,
  ], { cwd: root, stdio: 'inherit' })
  const { instance } = await WebAssembly.instantiate(readFileSync(output))
  for (const dim of [0, 1, 7, 8, 9, 31, 384, 767, 768, 769, 1536]) {
    for (let count = 0; count <= 15; count++) instance.exports.check_cosine(dim, count)
  }
}
execFileSync(process.env.WASM_BINDGEN || 'wasm-bindgen', [
  resolve(metadata.target_directory, 'wasm32-unknown-unknown/release/examples/browser_conformance.wasm'),
  '--target', 'web', '--out-dir', out, '--out-name', 'conformance',
], { cwd: root, stdio: 'inherit' })
execFileSync('cargo', [`+${toolchain}`, 'build', '--locked', '-p', 'reddb-io-wasm', '--example', 'pager_conformance', '--target', 'wasm32-unknown-unknown', '--release'], { cwd: root, stdio: 'inherit' })
execFileSync(process.env.WASM_BINDGEN || 'wasm-bindgen', [
  resolve(metadata.target_directory, 'wasm32-unknown-unknown/release/examples/pager_conformance.wasm'),
  '--target', 'web', '--out-dir', out, '--out-name', 'pager',
], { cwd: root, stdio: 'inherit' })
