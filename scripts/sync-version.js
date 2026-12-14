#!/usr/bin/env node
'use strict'

/**
 * Syncs the version from root package.json across every publishable
 * artifact in this repo.
 *
 * Runs automatically via the npm "version" lifecycle hook:
 *   pnpm version patch
 *     1. pnpm bumps package.json (e.g. 0.2.4 → 0.2.5)
 *     2. pnpm runs this script
 *     3. We update every manifest + lockfile to match
 *     4. We stage the changed files so pnpm includes them in the
 *        version commit
 *     5. pnpm commits + creates the git tag
 *
 * After this, `git push --follow-tags` triggers the release workflow
 * and the engine + driver versions stay locked in sync.
 *
 * Files updated:
 *   - package.json                    (@reddb-io/cli npm — source of truth)
 *   - Cargo.toml                      (engine crate)
 *   - Cargo.lock                      (workspace package versions)
 *   - crates/reddb-* Cargo.toml       (publishable workspace crates)
 *   - crates/reddb-mcu/firmware/nano-esp32 (standalone firmware and path packages)
 *   - drivers/js/package.json         (@reddb-io/sdk npm)
 *   - packages/browser/package.json   (@reddb-io/browser npm)
 *   - drivers/js-client/package.json  (@reddb-io/client npm — optional, Lane T #136)
 *   - drivers/bun/package.json        (@reddb-io/client-bun npm)
 *   - packages/internal-*.package.json (private npm workspace support packages)
 *   - drivers/node/Cargo.toml         (reddb-io-node addon)
 *   - drivers/node/Cargo.lock         (path package versions)
 *   - drivers/python/Cargo.toml       (reddb-io-python internal name)
 *   - drivers/python/Cargo.lock       (path package versions)
 *   - drivers/python/pyproject.toml   (reddb PyPI)
 *
 * Source of truth: the root npm manifest's `version` field.
 */

const { execSync } = require('node:child_process')
const fs = require('node:fs')
const path = require('node:path')

const root = path.resolve(__dirname, '..')

const pkgPath = path.join(root, 'package.json')
const pkg = JSON.parse(fs.readFileSync(pkgPath, 'utf8'))
const version = pkg.version

if (!version || !/^\d+\.\d+\.\d+/.test(version)) {
  console.error(`Invalid version in package.json: ${version}`)
  process.exit(1)
}

const targets = [
  {
    label: 'package.json (@reddb-io/cli)',
    file: path.join(root, 'package.json'),
    type: 'package-json',
  },
  {
    label: 'Cargo.toml',
    file: path.join(root, 'Cargo.toml'),
    type: 'cargo-toml',
  },
  // Publishable workspace members stay at the same version as the
  // umbrella reddb crate so the release workflow can publish them in
  // dependency order without version drift.
  {
    label: 'crates/reddb-tonic/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-tonic', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-tonic-prost/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-tonic-prost', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-types/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-types', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-crypto/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-crypto', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-file/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-file', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-engine/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-engine', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-mcu/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-mcu', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-mcu/firmware/nano-esp32/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-mcu', 'firmware', 'nano-esp32', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-rql/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-rql', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-wire/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-wire', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-grpc-proto/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-grpc-proto', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-server/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-server', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-client/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-client', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'crates/reddb-client-connector/Cargo.toml',
    file: path.join(root, 'crates', 'reddb-client-connector', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'packages/browser/package.json',
    file: path.join(root, 'packages', 'browser', 'package.json'),
    type: 'package-json',
  },
  {
    label: 'drivers/js/package.json',
    file: path.join(root, 'drivers', 'js', 'package.json'),
    type: 'package-json',
  },
  {
    label: 'packages/internal-asset-fetcher/package.json',
    file: path.join(root, 'packages', 'internal-asset-fetcher', 'package.json'),
    type: 'package-json',
  },
  {
    label: 'packages/internal-bin-resolver/package.json',
    file: path.join(root, 'packages', 'internal-bin-resolver', 'package.json'),
    type: 'package-json',
  },
  {
    label: 'packages/mcp/package.json (@reddb-io/mcp)',
    file: path.join(root, 'packages', 'mcp', 'package.json'),
    type: 'package-json',
  },
  {
    // The chart's `appVersion` is the image tag `helm install` pulls. It was
    // not synced, drifted to 0.1.2 — a tag that does not exist on ghcr — and
    // installs fell back to `latest` or failed outright. Bumping it by hand
    // only resets the clock; syncing it is what stops the drift.
    label: 'charts/reddb/Chart.yaml (appVersion)',
    file: path.join(root, 'charts', 'reddb', 'Chart.yaml'),
    type: 'helm-chart',
  },
  {
    // Lane T (#136) introduces drivers/js-client/. Until that lane
    // merges, the file may not exist on this branch — `optional: true`
    // makes the sync step a no-op skip instead of failing the version
    // bump.
    label: 'drivers/js-client/package.json',
    file: path.join(root, 'drivers', 'js-client', 'package.json'),
    type: 'package-json',
    optional: true,
  },
  {
    label: 'drivers/bun/package.json',
    file: path.join(root, 'drivers', 'bun', 'package.json'),
    type: 'package-json',
  },
  {
    label: 'drivers/node/Cargo.toml',
    file: path.join(root, 'drivers', 'node', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'drivers/python/Cargo.toml',
    file: path.join(root, 'drivers', 'python', 'Cargo.toml'),
    type: 'cargo-toml',
  },
  {
    label: 'drivers/python/pyproject.toml',
    file: path.join(root, 'drivers', 'python', 'pyproject.toml'),
    type: 'pyproject-toml',
  },
]

const SKIPPED = Symbol('skipped')
const changes = []
let failed = 0

for (const t of targets) {
  try {
    const before = apply(t)
    if (before === SKIPPED) {
      changes.push({ label: t.label, before: '(missing)', after: '(skipped)', skipped: true })
    } else {
      changes.push({ label: t.label, before, after: version })
    }
  } catch (err) {
    failed++
    console.error(`  FAIL ${t.label}: ${err.message}`)
  }
}

console.log(`synced version: → ${version}`)
for (const c of changes) {
  const arrow = c.skipped ? '·' : c.before === version ? '=' : '→'
  console.log(`  ${c.label.padEnd(32)} ${c.before} ${arrow} ${c.after}`)
}

if (failed > 0) {
  process.exit(1)
}

// Keep path package versions in Cargo.lock aligned without refreshing the
// dependency graph. `cargo generate-lockfile` can upgrade transitive crates;
// release version bumps should not do that.
syncCargoLock(path.join(root, 'Cargo.lock'), [
  'reddb-io',
  'reddb-io-types',
  'reddb-io-crypto',
  'reddb-io-file',
  'reddb-io-rql',
  'reddb-io-engine',
  'reddb-io-mcu',
  'reddb-io-wire',
  'reddb-io-tonic',
  'reddb-io-tonic-prost',
  'reddb-io-grpc-proto',
  'reddb-io-server',
  'reddb-io-client',
  'reddb-io-client-connector',
])
syncCargoLock(path.join(root, 'crates', 'reddb-mcu', 'firmware', 'nano-esp32', 'Cargo.lock'), [
  'reddb-mcu-nano-esp32',
  'reddb-io-mcu',
  'reddb-io-engine',
  'reddb-io-file',
  'reddb-io-rql',
  'reddb-io-types',
])
syncCargoLock(path.join(root, 'drivers', 'node', 'Cargo.lock'), [
  'reddb-io',
  'reddb-io-types',
  'reddb-io-crypto',
  'reddb-io-file',
  'reddb-io-rql',
  'reddb-io-engine',
  'reddb-io-wire',
  'reddb-io-tonic',
  'reddb-io-tonic-prost',
  'reddb-io-grpc-proto',
  'reddb-io-server',
  'reddb-io-client',
  'reddb-io-node',
])
syncCargoLock(path.join(root, 'drivers', 'python', 'Cargo.lock'), [
  'reddb-io',
  'reddb-io-types',
  'reddb-io-crypto',
  'reddb-io-file',
  'reddb-io-rql',
  'reddb-io-engine',
  'reddb-io-wire',
  'reddb-io-tonic',
  'reddb-io-tonic-prost',
  'reddb-io-grpc-proto',
  'reddb-io-server',
  'reddb-io-client',
  'reddb-io-client-connector',
  'reddb-io-python',
])

// Bun's exact workspace dependency must also match in the pnpm importer.
const pnpmLockPath = path.join(root, 'pnpm-lock.yaml')
const pnpmLock = fs.readFileSync(pnpmLockPath, 'utf8')
const updatedPnpmLock = pnpmLock.replace(
  /(  drivers\/bun:\r?\n    dependencies:\r?\n      '@reddb-io\/client':\r?\n        specifier: )[^\r\n]+/,
  `$1${version}`,
)
if (updatedPnpmLock !== pnpmLock) fs.writeFileSync(pnpmLockPath, updatedPnpmLock)

// Stage every file that the version bump touches so pnpm's
// version commit picks them up in one atomic commit.
const stageList = [
  'package.json',
  'Cargo.toml',
  'Cargo.lock',
  'pnpm-lock.yaml',
  'crates/reddb-types/Cargo.toml',
  'crates/reddb-crypto/Cargo.toml',
  'crates/reddb-file/Cargo.toml',
  'crates/reddb-rql/Cargo.toml',
  'crates/reddb-engine/Cargo.toml',
  'crates/reddb-mcu/Cargo.toml',
  'crates/reddb-mcu/firmware/nano-esp32/Cargo.toml',
  'crates/reddb-mcu/firmware/nano-esp32/Cargo.lock',
  'crates/reddb-wire/Cargo.toml',
  'crates/reddb-tonic/Cargo.toml',
  'crates/reddb-tonic-prost/Cargo.toml',
  'crates/reddb-grpc-proto/Cargo.toml',
  'crates/reddb-server/Cargo.toml',
  'crates/reddb-client/Cargo.toml',
  'crates/reddb-client-connector/Cargo.toml',
  'drivers/js/package.json',
  'packages/browser/package.json',
  'packages/internal-asset-fetcher/package.json',
  'packages/internal-bin-resolver/package.json',
  'packages/mcp/package.json',
  'charts/reddb/Chart.yaml',
  // drivers/js-client/package.json comes from Lane T (#136); the
  // .filter() below drops it from the stage list when absent.
  'drivers/js-client/package.json',
  'drivers/bun/package.json',
  'drivers/node/Cargo.toml',
  'drivers/node/Cargo.lock',
  'drivers/python/Cargo.toml',
  'drivers/python/Cargo.lock',
  'drivers/python/pyproject.toml',
]
  .map((f) => path.join(root, f))
  .filter((f) => fs.existsSync(f))

if (stageList.length > 0) {
  try {
    execSync(`git add ${stageList.map((f) => `"${f}"`).join(' ')}`, {
      cwd: root,
      stdio: 'pipe',
    })
  } catch (err) {
    console.warn(`  WARN git add: ${err.message.split('\n')[0]}`)
  }
}

console.log(`  staged ${stageList.length} files for the version commit`)

function apply(target) {
  if (!fs.existsSync(target.file)) {
    if (target.optional) {
      return SKIPPED
    }
    throw new Error(`missing file`)
  }
  const original = fs.readFileSync(target.file, 'utf8')
  let before = null
  let updated = null

  if (target.type === 'cargo-toml') {
    const match = original.match(/^version = "(.+?)"/m)
    if (!match) throw new Error(`no top-level version line`)
    before = match[1]
    updated = original.replace(/^version = ".*"/m, `version = "${version}"`)
  } else if (target.type === 'package-json') {
    const json = JSON.parse(original)
    before = json.version ?? null
    json.version = version
    for (const field of ['dependencies', 'devDependencies', 'optionalDependencies', 'peerDependencies']) {
      if (!json[field]) continue
      for (const name of Object.keys(json[field])) {
        if (name.startsWith('@reddb-io/internal-')) json[field][name] = 'workspace:^'
        if (name === '@reddb-io/client') json[field][name] = version
      }
    }
    updated = JSON.stringify(json, null, 2) + '\n'
  } else if (target.type === 'helm-chart') {
    const match = original.match(/^appVersion: "(.+?)"/m)
    if (!match) throw new Error(`no appVersion line`)
    before = match[1]
    updated = original.replace(/^appVersion: ".*"/m, `appVersion: "${version}"`)
  } else if (target.type === 'pyproject-toml') {
    const match = original.match(/^version = "(.+?)"/m)
    if (!match) throw new Error(`no top-level version line in [project]`)
    before = match[1]
    updated = original.replace(/^version = ".*"/m, `version = "${version}"`)
  } else {
    throw new Error(`unknown target type: ${target.type}`)
  }

  if (updated !== original) {
    fs.writeFileSync(target.file, updated)
  }
  return before
}

function syncCargoLock(file, packageNames) {
  if (!fs.existsSync(file)) return
  let content = fs.readFileSync(file, 'utf8')
  let updated = content

  for (const name of packageNames) {
    const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
    const pattern = new RegExp(`(\\[\\[package\\]\\]\\r?\\nname = "${escaped}"\\r?\\nversion = ")([^"]+)(")`, 'm')
    if (!pattern.test(updated)) {
      console.warn(`  WARN ${path.relative(root, file)}: package ${name} not found`)
      continue
    }
    updated = updated.replace(pattern, `$1${version}$3`)
  }

  if (updated !== content) {
    fs.writeFileSync(file, updated)
  }
}
