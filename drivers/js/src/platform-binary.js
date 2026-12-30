import { existsSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'

const require = createRequire(import.meta.url)

export function detectLibc(platform = process.platform) {
  if (platform !== 'linux') return null
  const header = process.report?.getReport?.()?.header
  return header?.glibcVersionRuntime ? 'glibc' : 'musl'
}

export function platformPackageNames({
  platform = process.platform,
  arch = process.arch,
  libc = detectLibc(platform),
} = {}) {
  const supported =
    (platform === 'linux' && (arch === 'x64' || arch === 'arm64')) ||
    (platform === 'darwin' && arch === 'arm64') ||
    (platform === 'win32' && arch === 'x64')
  if (!supported) return []
  const base = `@reddb-io/red-${platform}-${arch}`
  if (platform !== 'linux') return [base]
  return libc === 'musl' ? [`${base}-musl`, base] : [base, `${base}-musl`]
}

export function addonPackageNames({
  platform = process.platform,
  arch = process.arch,
  libc = detectLibc(platform),
} = {}) {
  const supported =
    (platform === 'linux' && libc !== 'musl' && (arch === 'x64' || arch === 'arm64')) ||
    (platform === 'darwin' && arch === 'arm64') ||
    (platform === 'win32' && arch === 'x64')
  if (!supported) return []
  return [`@reddb-io/red-addon-${platform}-${arch}`]
}

export function resolvePlatformBinary({
  platform = process.platform,
  arch = process.arch,
  libc = detectLibc(platform),
  resolve = (id) => require.resolve(id),
} = {}) {
  const binName = platform === 'win32' ? 'red.exe' : 'red'
  for (const name of platformPackageNames({ platform, arch, libc })) {
    let manifest
    try {
      manifest = resolve(`${name}/package.json`)
    } catch {
      continue
    }
    const binary = join(dirname(manifest), 'bin', binName)
    if (existsSync(binary)) return binary
  }
  return null
}
