export class UnsupportedPlatformError extends Error {
  constructor(platform, arch) {
    super(`unsupported platform/arch combination: ${platform}/${arch}`)
    this.name = 'UnsupportedPlatformError'
    this.code = 'UNSUPPORTED_PLATFORM'
    this.platform = platform
    this.arch = arch
  }
}

export function composeAssetName({ platform, arch, binName }) {
  if (typeof binName !== 'string' || binName === '') {
    throw new TypeError('composeAssetName: `binName` must be a non-empty string')
  }
  if (platform === 'linux' && arch === 'x64') return `${binName}-linux-x86_64`
  if (platform === 'linux' && arch === 'arm64') return `${binName}-linux-aarch64`
  if (platform === 'darwin' && arch === 'arm64') return `${binName}-macos-aarch64`
  if (platform === 'win32' && arch === 'x64') return `${binName}-windows-x86_64.exe`
  throw new UnsupportedPlatformError(platform, arch)
}
