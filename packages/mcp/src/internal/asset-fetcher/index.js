import { composeAssetName } from './asset-name.js'
import { downloadFollowingRedirects } from './download.js'
import { sha256Hex, verifySha256, ChecksumMismatchError } from './checksum.js'

const REPO_PATTERN = /^[A-Za-z0-9._-]+\/[A-Za-z0-9._-]+$/

const TAG_PATTERN = /^[A-Za-z0-9._+-]+$/

export class ChecksumUnavailableError extends Error {
  constructor(assetName) {
    super(
      `no SHA256SUMS entry for ${assetName}; refusing to install an unverified binary ` +
        `(set REDDB_POSTINSTALL_ALLOW_UNVERIFIED=1 to override)`,
    )
    this.name = 'ChecksumUnavailableError'
    this.code = 'CHECKSUM_UNAVAILABLE'
    this.assetName = assetName
  }
}

export function sha256FromSumsFile(text, assetName) {
  for (const line of String(text).split('\n')) {
    const match = line.trim().match(/^([0-9a-fA-F]{64})\s+\*?(.+)$/)
    if (match && match[2].trim() === assetName) {
      return match[1].toLowerCase()
    }
  }
  return null
}

export async function fetchReleaseAsset({ repo, tag, platform, arch, binName, sha256 } = {}) {
  if (typeof repo !== 'string' || repo === '') {
    throw new TypeError('fetchReleaseAsset: `repo` must be a non-empty string (e.g. "reddb-io/reddb")')
  }
  if (typeof tag !== 'string' || tag === '') {
    throw new TypeError('fetchReleaseAsset: `tag` must be a non-empty string (e.g. "v0.2.9")')
  }
  if (typeof platform !== 'string' || platform === '') {
    throw new TypeError('fetchReleaseAsset: `platform` must be a non-empty string')
  }
  if (typeof arch !== 'string' || arch === '') {
    throw new TypeError('fetchReleaseAsset: `arch` must be a non-empty string')
  }

  if (!REPO_PATTERN.test(repo)) {
    throw new TypeError(`fetchReleaseAsset: \`repo\` must be "owner/name", got ${JSON.stringify(repo)}`)
  }
  if (!TAG_PATTERN.test(tag)) {
    throw new TypeError(`fetchReleaseAsset: \`tag\` contains unsupported characters: ${JSON.stringify(tag)}`)
  }

  const assetName = composeAssetName({ platform, arch, binName })
  const base = `https://github.com/${repo}/releases/download/${tag}`
  const body = await downloadFollowingRedirects(`${base}/${assetName}`)

  if (sha256) {
    verifySha256(body, sha256)
    return body
  }

  let expected = null
  try {
    const sums = await downloadFollowingRedirects(`${base}/SHA256SUMS`)
    expected = sha256FromSumsFile(sums.toString('utf8'), assetName)
  } catch {
    expected = null
  }
  if (expected) {
    if (sha256Hex(body) !== expected) {
      throw new ChecksumMismatchError(expected, sha256Hex(body))
    }
    return body
  }
  if (allowUnverified()) {
    return body
  }
  throw new ChecksumUnavailableError(assetName)
}

function allowUnverified() {
  const raw = process.env.REDDB_POSTINSTALL_ALLOW_UNVERIFIED
  return raw === '1' || raw === 'true' || raw === 'yes'
}
