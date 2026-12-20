import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { createReadStream, existsSync } from 'node:fs'
import { mkdir, mkdtemp, rename, rm } from 'node:fs/promises'
import { join } from 'node:path'

const checksums = {
  'x86_64-linux': 'b761e3a0721dbae9c09a0059e5fdb2bf917d1b4a8a7b430fb3b5aafb0984b2c4',
  'arm64-linux': 'f7e243dff54d60bcc576e94d6166b69f410f2500ae4a9ceef34315be10e77971',
  'riscv64-linux': '71417f267b3a2015780b10045707eecec9fef6d064d2f79e82ad0618f9e4eac5',
  'x86_64-macos': '87d27fa8adc68dee59bfbf2e22a6d34ef717c34d6bf1d8af2a56fc929d9ce0eb',
  'arm64-macos': '9c59398106b417f8f14913380fdf0097a8cc0ff4af9eb3ce0065a859e88d49e9',
  'x86_64-windows': 'cccb5c323a9b34f0349a9b09e8804a0a7632c68c3310f4b5f437ed57d7e71d8f',
  'arm64-windows': '45e1c71f3e965621e7b98ebe1d37b0e4b1f77f3e8072113ffb4534e67b1a4b7c',
}

export async function wasiSdk(targetDirectory) {
  if (process.env.WASI_SDK_PATH) return process.env.WASI_SDK_PATH
  // The Rust cache can restore the SDK directory without its compiler binaries.
  // Keep the checksummed SDK outside Cargo's target directory on Actions.
  if (process.env.GITHUB_ACTIONS === 'true' && process.env.RUNNER_TEMP) targetDirectory = process.env.RUNNER_TEMP
  const arch = process.arch === 'x64' ? 'x86_64' : process.arch
  const os = { darwin: 'macos', win32: 'windows', linux: 'linux' }[process.platform]
  const host = arch + '-' + os
  if (!checksums[host]) throw new Error('Set WASI_SDK_PATH to the installed WASI SDK')
  const name = 'wasi-sdk-34.0-' + host
  const installed = join(targetDirectory, name)
  if (existsSync(installed)) return installed
  await mkdir(targetDirectory, { recursive: true })
  const staging = await mkdtemp(join(targetDirectory, 'wasi-sdk-install-'))
  try {
    const archive = join(staging, 'sdk.tar.gz')
    const url = 'https://github.com/WebAssembly/wasi-sdk/releases/download/wasi-sdk-34/' + name + '.tar.gz'
    execFileSync('curl', ['--fail', '--location', '--retry', '3', '-o', archive, url], { stdio: 'inherit' })
    const digest = createHash('sha256')
    for await (const chunk of createReadStream(archive)) digest.update(chunk)
    if (digest.digest('hex') !== checksums[host]) throw new Error('WASI SDK checksum mismatch')
    execFileSync('tar', ['-xzf', archive, '-C', staging], { stdio: 'inherit' })
    try { await rename(join(staging, name), installed) }
    catch (error) { if (!existsSync(installed)) throw error }
    return installed
  } finally { await rm(staging, { recursive: true, force: true }) }
}
