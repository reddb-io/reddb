#!/usr/bin/env node

import { createHash } from 'node:crypto'
import { chmodSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

export const PLATFORMS = [
  { key: 'linux-x64', os: 'linux', cpu: 'x64', libc: 'glibc', asset: 'red-linux-x86_64', required: true, hasAddon: true },
  { key: 'linux-x64-musl', os: 'linux', cpu: 'x64', libc: 'musl', asset: 'red-linux-x86_64-static', required: true, hasAddon: false },
  { key: 'linux-arm64', os: 'linux', cpu: 'arm64', libc: 'glibc', asset: 'red-linux-aarch64', required: true, hasAddon: true },
  { key: 'linux-arm64-musl', os: 'linux', cpu: 'arm64', libc: 'musl', asset: 'red-linux-aarch64-static', required: true, hasAddon: false },
  { key: 'darwin-arm64', os: 'darwin', cpu: 'arm64', asset: 'red-macos-aarch64', required: false, hasAddon: true },
  { key: 'win32-x64', os: 'win32', cpu: 'x64', asset: 'red-windows-x86_64.exe', required: false, hasAddon: true },
]

export function enabledPlatforms(env = process.env) {
  return PLATFORMS.filter((p) => {
    const os = p.os === 'win32' ? 'WINDOWS' : p.os === 'darwin' ? 'MACOS' : 'LINUX'
    return env[`ENABLE_${os}_${p.cpu.toUpperCase()}`] !== 'false'
  })
}

export const packageName = (p) => `@reddb-io/red-${p.key}`

export const addonPackageName = (p) => `@reddb-io/red-addon-${p.key}`

export const MAX_UNPACKED_PACKAGE_BYTES = 95 * 1024 * 1024

export const addonAssetName = (p) => `${p.asset.replace(/^red-/, 'reddb-node-').replace(/\.exe$/, '')}.node`

export function parseSha256Sums(text) {
  const sums = new Map()
  for (const line of text.split('\n')) {
    const m = line.match(/^([0-9a-fA-F]{64})\s+\*?(\S+)\s*$/)
    if (m) sums.set(m[2], m[1].toLowerCase())
  }
  return sums
}

export function platformManifest(p, version) {
  return {
    name: packageName(p),
    version,
    description: `The RedDB \`red\` binary for ${p.os} ${p.cpu}${p.libc ? ` (${p.libc})` : ''}. Installed automatically by @reddb-io/cli and @reddb-io/sdk; do not depend on it directly.`,
    engines: { node: '>=22' },
    os: [p.os],
    cpu: [p.cpu],
    ...(p.libc ? { libc: [p.libc] } : {}),
    files: ['bin/'],
    bin: { red: `bin/${p.os === 'win32' ? 'red.exe' : 'red'}` },
    license: 'MIT',
    homepage: 'https://github.com/reddb-io/reddb',
    repository: { type: 'git', url: 'git+https://github.com/reddb-io/reddb.git' },
    publishConfig: { access: 'public' },
  }
}

export function addonManifest(p, version) {
  return {
    name: addonPackageName(p),
    version,
    description: `The embedded RedDB native Node addon for ${p.os} ${p.cpu}${p.libc ? ` (${p.libc})` : ''}. Installed automatically by @reddb-io/sdk; do not depend on it directly.`,
    engines: { node: '>=22' },
    os: [p.os],
    cpu: [p.cpu],
    ...(p.libc ? { libc: [p.libc] } : {}),
    files: ['reddb.node'],
    license: 'MIT',
    homepage: 'https://github.com/reddb-io/reddb',
    repository: { type: 'git', url: 'git+https://github.com/reddb-io/reddb.git' },
    publishConfig: { access: 'public' },
  }
}

function assertSizeBudget(name, assetName, payloadBytes, manifestBytes, maxUnpackedBytes) {
  const unpackedBytes = payloadBytes + manifestBytes
  if (maxUnpackedBytes != null && unpackedBytes > maxUnpackedBytes) {
    const mib = (n) => `${(n / (1024 * 1024)).toFixed(2)} MiB`
    throw new Error(
      `unpacked size budget exceeded for ${name}: ${unpackedBytes} bytes (${mib(unpackedBytes)}; ${assetName}=${mib(payloadBytes)}) exceeds max ${maxUnpackedBytes} bytes (${mib(maxUnpackedBytes)})`,
    )
  }
}

export function buildPackages({
  version,
  assetsDir,
  outDir,
  allowMissing = false,
  platforms = PLATFORMS,
  maxUnpackedBytes = MAX_UNPACKED_PACKAGE_BYTES,
}) {
  const sumsPath = join(assetsDir, 'SHA256SUMS')
  if (!existsSync(sumsPath)) throw new Error(`SHA256SUMS not found in ${assetsDir}`)
  const sums = parseSha256Sums(readFileSync(sumsPath, 'utf8'))

  const built = []
  for (const p of platforms) {
    const assetPath = join(assetsDir, p.asset)
    if (!existsSync(assetPath)) {
      if (p.required && !allowMissing) throw new Error(`required asset missing: ${p.asset}`)
      continue
    }
    const expected = sums.get(p.asset)
    if (!expected) throw new Error(`no SHA256SUMS entry for ${p.asset}; refusing to package an unverified binary`)
    const body = readFileSync(assetPath)
    const actual = createHash('sha256').update(body).digest('hex')
    if (actual !== expected) throw new Error(`sha256 mismatch for ${p.asset}: expected ${expected}, got ${actual}`)

    const manifestJson = JSON.stringify(platformManifest(p, version), null, 2) + '\n'
    const manifestBytes = Buffer.byteLength(manifestJson, 'utf8')
    assertSizeBudget(packageName(p), p.asset, body.length, manifestBytes, maxUnpackedBytes)

    const dir = join(outDir, `red-${p.key}`)
    mkdirSync(join(dir, 'bin'), { recursive: true })
    const binary = join(dir, 'bin', p.os === 'win32' ? 'red.exe' : 'red')
    writeFileSync(binary, body)
    chmodSync(binary, 0o755)
    writeFileSync(join(dir, 'package.json'), manifestJson)
    built.push(dir)

    const addonName = addonAssetName(p)
    const addonPath = join(assetsDir, addonName)
    if (existsSync(addonPath)) {
      const addonBody = readFileSync(addonPath)
      const addonExpected = sums.get(addonName)
      if (!addonExpected) throw new Error(`no SHA256SUMS entry for ${addonName}; refusing to package an unverified addon`)
      const addonActual = createHash('sha256').update(addonBody).digest('hex')
      if (addonActual !== addonExpected) throw new Error(`sha256 mismatch for ${addonName}: expected ${addonExpected}, got ${addonActual}`)

      const addonManifestJson = JSON.stringify(addonManifest(p, version), null, 2) + '\n'
      const addonManifestBytes = Buffer.byteLength(addonManifestJson, 'utf8')
      assertSizeBudget(addonPackageName(p), addonName, addonBody.length, addonManifestBytes, maxUnpackedBytes)

      const addonDir = join(outDir, `red-addon-${p.key}`)
      mkdirSync(addonDir, { recursive: true })
      writeFileSync(join(addonDir, 'reddb.node'), addonBody)
      writeFileSync(join(addonDir, 'package.json'), addonManifestJson)
      built.push(addonDir)
    }
  }
  return built
}

export function injectOptionalDependencies(
  manifestPath,
  version,
  platforms = PLATFORMS,
  { includeAddons } = {},
) {
  const json = JSON.parse(readFileSync(manifestPath, 'utf8'))
  json.optionalDependencies = { ...json.optionalDependencies }
  for (const p of PLATFORMS) {
    delete json.optionalDependencies[packageName(p)]
    delete json.optionalDependencies[addonPackageName(p)]
  }
  for (const p of platforms) json.optionalDependencies[packageName(p)] = version
  if (includeAddons ?? (json.name === '@reddb-io/sdk')) {
    for (const p of platforms) {
      if (p.hasAddon) json.optionalDependencies[addonPackageName(p)] = version
    }
  }
  writeFileSync(manifestPath, JSON.stringify(json, null, 2) + '\n')
}

function parseArgs(argv) {
  const opts = { _: [] }
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === '--allow-missing') opts.allowMissing = true
    else if (a.startsWith('--')) opts[a.slice(2)] = argv[++i]
    else opts._.push(a)
  }
  return opts
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [cmd, ...rest] = process.argv.slice(2)
  const opts = parseArgs(rest)
  try {
    if (cmd === 'build') {
      if (!opts.version || !opts.assets || !opts.out) throw new Error('build needs --version, --assets and --out')
      const maxUnpackedBytes = opts['max-unpacked-bytes']
        ? Number(opts['max-unpacked-bytes'])
        : MAX_UNPACKED_PACKAGE_BYTES
      if (!Number.isFinite(maxUnpackedBytes) || maxUnpackedBytes <= 0) {
        throw new Error(`invalid --max-unpacked-bytes value: ${opts['max-unpacked-bytes']}`)
      }
      const dirs = buildPackages({
        version: opts.version,
        assetsDir: opts.assets,
        outDir: opts.out,
        allowMissing: opts.allowMissing,
        platforms: enabledPlatforms(),
        maxUnpackedBytes,
      })
      if (dirs.length === 0) throw new Error('no platform packages were built')
      process.stdout.write(dirs.join('\n') + '\n')
    } else if (cmd === 'inject') {
      if (!opts.version || opts._.length === 0) throw new Error('inject needs --version and at least one package.json')
      for (const file of opts._) injectOptionalDependencies(file, opts.version, enabledPlatforms())
    } else {
      throw new Error('usage: npm-platform-packages.mjs build|inject (see file header)')
    }
  } catch (err) {
    process.stderr.write(`npm-platform-packages: ${err.message}\n`)
    process.exit(1)
  }
}
