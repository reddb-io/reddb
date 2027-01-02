import assert from 'node:assert/strict'
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import {
  ChildExitError,
  EXPECTED_REPO,
  MAIN_REF,
  SECRETS,
  WifSecretError,
  runMode,
} from './org-wif-secret.mjs'

function pinnedResp(secretName, token, suffix = 'versions/1') {
  return {
    status: 200,
    text: async () =>
      JSON.stringify({
        name: `${secretName}/${suffix}`,
        payload: { data: Buffer.from(token, 'utf8').toString('base64') },
      }),
  }
}

function baseEnv(overrides = {}) {
  return {
    GITHUB_ACTIONS: 'true',
    GITHUB_REPOSITORY: EXPECTED_REPO,
    GITHUB_REF: 'refs/tags/v0.9.0',
    GITHUB_EVENT_NAME: 'push',
    GOOGLE_AUTH_TOKEN: 'ya29.fixture-google-auth-token-123456',
    ACTIONS_ID_TOKEN_REQUEST_TOKEN: 'oidc-secret',
    ACTIONS_ID_TOKEN_REQUEST_URL: 'https://oidc.example',
    ...overrides,
  }
}

test('exec-cargo injects CARGO_REGISTRY_TOKEN, scrubs OIDC, and redacts outputFile', async () => {
  const token = 'cioFixture%Token1234567890'
  const tmp = mkdtempSync(join(tmpdir(), 'reddb-wif-test-'))
  const logFile = join(tmp, 'cargo.log')
  const masks = []
  try {
    await runMode('exec-cargo', ['cargo', 'publish', '--locked', '-p', 'reddb-io'], baseEnv(), {
      fetchImpl: async (_url, opts) => {
        assert.equal(opts.redirect, 'error')
        return pinnedResp(SECRETS.cargo, token)
      },
      writeLine: (l) => masks.push(l),
      outputFile: logFile,
      runProc: (cmd, args, opts) => {
        assert.equal(cmd, 'cargo')
        assert.equal(args[0], 'publish')
        assert.equal(opts.env.CARGO_REGISTRY_TOKEN, token)
        assert.equal(opts.env.GOOGLE_AUTH_TOKEN, undefined)
        assert.equal(opts.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN, undefined)
        return { status: 0, stdout: `uploaded ok (leak=${token})`, stderr: '' }
      },
    })
    assert.ok(masks.includes('::add-mask::cioFixture%25Token1234567890'))
    const written = readFileSync(logFile, 'utf8')
    assert.ok(written.includes('uploaded ok'))
    assert.equal(written.includes(token), false)
    assert.ok(written.includes('[REDACTED]'))
  } finally {
    rmSync(tmp, { recursive: true, force: true })
  }
})

test('exec-npm scrubs OIDC while exec-npm-provenance retains OIDC for npm provenance', async () => {
  const token = 'npm_FixtureToken1234567890'
  let npmrc1 = null
  await runMode('exec-npm', ['pnpm', 'publish', '--access', 'public'], baseEnv(), {
    fetchImpl: async () => pinnedResp(SECRETS.npm, token),
    writeLine: () => {},
    runProc: (_cmd, _args, opts) => {
      assert.equal(opts.env.GOOGLE_AUTH_TOKEN, undefined)
      assert.equal(opts.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN, undefined)
      assert.equal(opts.env.NODE_AUTH_TOKEN, token)
      npmrc1 = opts.env.npm_config_userconfig
      return { status: 0 }
    },
  })
  assert.equal(existsSync(npmrc1), false)

  let npmrc2 = null
  await assert.rejects(
    () =>
      runMode('exec-npm-provenance', ['npm', 'publish', 'pkg.tgz', '--provenance'], baseEnv(), {
        fetchImpl: async () => pinnedResp(SECRETS.npm, token),
        writeLine: () => {},
        runProc: (_cmd, _args, opts) => {
          assert.equal(opts.env.GOOGLE_AUTH_TOKEN, undefined)
          assert.equal(opts.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN, 'oidc-secret')
          npmrc2 = opts.env.npm_config_userconfig
          return { status: 4 }
        },
      }),
    (err) => err instanceof ChildExitError && err.code === 4,
  )
  assert.equal(existsSync(npmrc2), false)
})

test('export-release-pat and exec-merge-version-pr enforce main context and strict allowlists', async () => {
  const pat = 'github_pat_11FIXTURE0000000000000000'
  const tmp = mkdtempSync(join(tmpdir(), 'reddb-pat-test-'))
  const ghEnvFile = join(tmp, 'github_env')
  try {
    await runMode(
      'export-release-pat',
      [],
      baseEnv({ GITHUB_REF: MAIN_REF, GITHUB_EVENT_NAME: 'push', GITHUB_ENV: ghEnvFile }),
      {
        fetchImpl: async () => pinnedResp(SECRETS.pat, pat),
        writeLine: () => {},
      },
    )
    const envContent = readFileSync(ghEnvFile, 'utf8')
    assert.match(envContent, /^RELEASE_PAT_TOKEN<<WIF_PAT_[0-9a-f]{32}\n/)
    assert.ok(envContent.includes(`\n${pat}\n`))

    await runMode(
      'exec-merge-version-pr',
      ['bash', 'scripts/release/release-next-version.sh', '4567'],
      baseEnv({ GITHUB_REF: MAIN_REF, GITHUB_EVENT_NAME: 'workflow_dispatch' }),
      {
        fetchImpl: async () => pinnedResp(SECRETS.pat, pat),
        writeLine: () => {},
        runProc: (cmd, args, opts) => {
          assert.equal(cmd, 'bash')
          assert.deepEqual(args, ['scripts/release/release-next-version.sh', '4567'])
          assert.equal(opts.env.MERGE_TOKEN, pat)
          assert.equal(opts.env.GOOGLE_AUTH_TOKEN, undefined)
          assert.equal(opts.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN, undefined)
          return { status: 0 }
        },
      },
    )
  } finally {
    rmSync(tmp, { recursive: true, force: true })
  }

  for (const [mode, argv, envPatch] of [
    ['export-release-pat', [], { GITHUB_REF: 'refs/tags/v1.0.0' }],
    ['exec-merge-version-pr', ['bash', 'scripts/release/release-next-version.sh', 'not-a-number'], { GITHUB_REF: MAIN_REF }],
    ['exec-merge-version-pr', ['bash', '-c', 'env'], { GITHUB_REF: MAIN_REF }],
    ['exec-cargo', ['cargo', 'publish'], { GITHUB_EVENT_NAME: 'pull_request' }],
    ['exec-npm', ['pnpm', 'publish'], { GITHUB_EVENT_NAME: 'push', GITHUB_REF: MAIN_REF }],
  ]) {
    await assert.rejects(
      () =>
        runMode(mode, argv, baseEnv(envPatch), {
          fetchImpl: async () => {
            throw new Error('must not call network')
          },
          writeLine: () => {},
        }),
      WifSecretError,
    )
  }
})
