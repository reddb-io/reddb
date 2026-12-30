import { existsSync, mkdirSync, writeFileSync, chmodSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, resolve, join } from 'node:path'

import { resolveBin } from './internal/bin-resolver/index.js'
import { fetchReleaseAsset } from './internal/asset-fetcher/index.js'

const HERE = dirname(fileURLToPath(import.meta.url))
const PACKAGE_ROOT = resolve(HERE, '..')

export const DEFAULT_REPO = 'reddb-io/reddb'

export function binaryName(platform = process.platform) {
  return platform === 'win32' ? 'red.exe' : 'red'
}

export function tryResolveBinary({ packageRoot = PACKAGE_ROOT, platform = process.platform } = {}) {
  try {
    return resolveBin({ name: binaryName(platform), packageRoot, envVar: 'REDDB_BIN' })
  } catch {
    return null
  }
}

export async function ensureBinary({
  version,
  packageRoot = PACKAGE_ROOT,
  platform = process.platform,
  arch = process.arch,
  repo = process.env.REDDB_MCP_REPO || DEFAULT_REPO,
  fetchAsset = fetchReleaseAsset,
} = {}) {
  if (typeof version !== 'string' || version === '') {
    throw new TypeError('ensureBinary: `version` must be a non-empty string')
  }

  const existing = tryResolveBinary({ packageRoot, platform })
  if (existing) {
    return existing
  }

  const tag = normalizeTag(process.env.REDDB_MCP_VERSION || version)
  const body = await fetchAsset({ repo, tag, platform, arch, binName: 'red' })

  const binDir = join(packageRoot, 'bin')
  mkdirSync(binDir, { recursive: true })
  const dest = join(binDir, binaryName(platform))
  writeFileSync(dest, body)
  if (platform !== 'win32') {
    chmodSync(dest, 0o755)
  }
  return dest
}

function normalizeTag(value) {
  const v = String(value).trim()
  return v.startsWith('v') ? v : `v${v}`
}
