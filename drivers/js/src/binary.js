import { platformPackageNames, resolvePlatformBinary } from './platform-binary.js'

function defaultBinaryName() {
  if (typeof process !== 'undefined' && process.platform === 'win32') {
    return 'red.exe'
  }
  return 'red'
}

export function resolveSdkBinary() {
  const override = process.env?.REDDB_BIN
  if (typeof override === 'string' && override !== '') {
    return override
  }
  const legacy = process.env?.REDDB_BINARY_PATH
  if (typeof legacy === 'string' && legacy !== '') {
    return legacy
  }
  const packaged = resolvePlatformBinary()
  if (packaged) {
    return packaged
  }
  const wanted = platformPackageNames()[0]
  const expected = wanted
    ? `the ${wanted} package (an optionalDependency of @reddb-io/sdk)`
    : `no prebuilt package is published for ${process.platform}/${process.arch}`
  throw new Error(
    `reddb: binary "${defaultBinaryName()}" not found.\n` +
      `  expected:    ${expected}\n` +
      `  override:    set REDDB_BIN=/path/to/${defaultBinaryName()}\n` +
      `  fix:         reinstall without --no-optional / --omit=optional, and make sure\n` +
      `               ${process.platform}/${process.arch} is a supported platform;\n` +
      `               or build it: cargo build --release --bin red`,
  )
}

export function resolveCliBinary() {
  const override = process.env?.REDDB_BIN
  if (typeof override === 'string' && override !== '') {
    return override
  }
  return resolvePlatformBinary() ?? defaultBinaryName()
}
