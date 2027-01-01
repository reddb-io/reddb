# GitHub Actions and local checks

`quick-checks.yml` is the only PR and merge group workflow. It also runs on
pushes to main or develop. It checks manifests, workflow policy, version consistency and
small fixtures on one Ubuntu runner with a six-minute limit. When those pass
and code changed, a second job compiles the tests of every crate, without
running them. Once a PR that changes the Rust code or its tests is no draft, the
unit and integration tests run too, from [`tests.yml`](tests.yml).

Core CI runs once per night on the default branch at 05:23 UTC (02:23 in São
Paulo). It runs the same tests and the backup and crash drills, outside the
publication workflow. A nightly failure does not hold up a release. It opens the
issue "The nightly run is red", and the next green night closes it.

## What a change needs before the merge

| Change | Required |
| --- | --- |
| README | Quick checks including install commands, documentation assets and bookmarks |
| Documentation pages | README checks plus generated contract matrix and analytics checks |
| CI policy and workflow files | Workflow and release rules. Editing the test workflow runs the suite. Editing quick checks exercises the shared primitives. |
| Rust tests | Quick checks, workspace and browser compilation, and the full suite once ready. No changeset required. |
| Rust program | The same checks plus a [changeset](../../.changeset/README.md) |
| Driver, package or deployment code | Quick checks, compilation and a changeset. The Rust suite runs if the change also touches a Rust suite input. |
| Storage, log, recovery, replication | the same, and a kill test for the new case in the PR |

[`pr_rules.py`](../scripts/pr_rules.py) tells them apart by the changed files.
Mixed changes combine the checks. A rename counts both the old and new path.
The `Compile all tests` and `Tests` jobs still report their required results when
no Rust work is needed. Unrecognized files keep the workspace compilation.
`Tests` includes the existing kill and power cut tests. It starts when the PR
is ready for review. To run it on a branch before then:

```sh
gh workflow run quick-checks.yml --ref <branch> -f tests=true
```

The automated `changeset-release/main` PR does not repeat `Tests`. A manual
version PR on a maintenance branch follows the usual file rules. Changes to
`Cargo.toml` or `Cargo.lock` there trigger the Rust suite. For a maintenance
patch, include the generated version files with the backport before starting
the suite so the reviewed candidate is tested together. The driver tests run
before publication.

## Automatic releases

The repository variable `AUTOMATIC_RELEASES` turns them on. Anything else than
`on`, or no variable, is a pause.

```sh
gh variable set AUTOMATIC_RELEASES --body on
gh variable set AUTOMATIC_RELEASES --body pause
```

| When | What happens |
| --- | --- |
| A PR is merged | `changesets.yml` updates the version PR from all changesets on main |
| No release is running | It starts the quick checks on the version PR, merges it when they are green, tags the version commit and starts `release.yml` |
| A release is running | The version PR waits. The last job of the release starts `changesets.yml` again |
| Something is red | Nothing is merged or tagged, and an issue is opened |

The tag names the version commit. What reaches main while its checks run is in
the next version. A new major version is never merged automatically. During a
pause a manual run of `changesets.yml` opens the version PR, or tags the version
that was merged. Changesets with no package bumps do not block that manual
release. The tag still points to the version commit, even if later changes
landed on main. A pause does not stop a run that has started: cancel it too.
Do not tag by hand while automatic releases are on.

If a release fails before it is published, its tag stays and its number is lost.
Do nothing by hand: merge the repair with its changeset, and it goes out with the
next number.

A stable version waits until the one before it is published, and `release.yml`
refuses a version older than the published one, so `latest` never goes back.
GitHub keeps only one waiting run: a third release tagged by hand while one runs
and one waits cancels the waiting one. Automatic releases never tag a third.

The author of the version commit and of the tag is `filipeforattini`. For the merge
commit GitHub takes the owner of the token. The secret `RELEASE_PAT`, a token of
`filipeforattini` for this repository with write access to contents and pull
requests, sets the same author there. Without it the merge commit names
`github-actions[bot]`, and everything else works.

## Workflow entry points

| Task | Workflow | When it runs |
| --- | --- | --- |
| Check a change | `quick-checks.yml` | PR, merge group, main or develop push, or manual |
| Test the database or a release candidate | `ci.yml` | Nightly core suite or manual selection |
| Prepare the version PR and tag | `changesets.yml` | Main push when enabled, or manual |
| Build and publish | `release.yml` | Release tag or manual |
| Deploy the verified documentation | `docs.yml` | Dispatched by Release or a maintainer |

Two files are called only from other workflows. PRs and CI share
[`tests.yml`](tests.yml). Release calls [`release-site.yml`](release-site.yml)
to build the site. Neither starts a separate run.

## Manual checks

For a one-off check, dispatch an existing workflow with `--ref <branch>`.
Pushing a temporary workflow file registers it in Actions even if the branch
never reaches main.

Choose `CI` and leave `component` set to `none` to reproduce the nightly suite. Use
`full_ci=true` for the full suite. For a single check, use one of the
following commands with the other inputs at their defaults.

```sh
gh workflow run ci.yml -f component=browser
gh workflow run ci.yml -f component=drivers
gh workflow run ci.yml -f component=images
gh workflow run ci.yml -f nano_only=true
```

To check a finished Linux binary without building or publishing, use
`component=release-behaviour` in CI. This replaces the standalone
`release-behaviour.yml` dispatch. Supply a published tag or a candidate Release
run ID. The optional `only` filter matches check titles.

```sh
gh workflow run ci.yml -f component=release-behaviour -f tag=v1.2.3
gh workflow run ci.yml -f component=release-behaviour -f run=123456789 -f only=restart
```

The full suite includes extra feature, driver and platform checks. To run it
independently of releases, use `gh workflow run ci.yml --ref main -f full_ci=true`.
Previews, component runs and the nightly suite have separate cancellation groups.

## Release channels

Stable builds compile native Node addons in parallel with server binaries.
The SDK tests download the matching pair from the same run before publication.
Pages deployment runs separately after dispatch. Follow the link in the release
job summary for its final status. Previews and build-only runs cannot cancel a
publication.

Tag pushes still use the stable release path. Manual `stable` and `next`
dispatches retain their version and registry controls. Only `stable` accepts
`build_only=true`. Use `preview_platforms=true` to inspect platform selection
without publishing anything.

The two manual candidate modes publish artifacts. Both ignore `version` and
`publish_cargo` and run independently of the stable platform matrix.

| Command | Published output |
| --- | --- |
| `gh workflow run release.yml -f channel=rc` | Linux x86_64 GitHub pre-release and npm packages tagged `rc`. The version uses the manifest version and the Release run number. No crates.io upload. |
| `gh workflow run release.yml -f channel=staging` | Signed Linux amd64 server image tagged `stg-<commit>` in GHCR and a qualification receipt. No GitHub release or npm publish. |

Published server, client and staging images are checked by digest. The
[image check](../actions/check-images/action.yml), [driver tests](../actions/driver-release-tests/action.yml),
[Browser build](../actions/browser-release/action.yml) and [Nano firmware build](../actions/nano-release/action.yml)
run as composite actions inside their parent jobs.

## Local checks

Run these commands from the repository root with GNU Make and a Unix shell.
Use `make -n <target>` to inspect a command. Recipes live in the
[Makefile](../../Makefile) and [local checks](../../scripts/local-checks.mk).
Use the repository Rust toolchain and protoc 28.3 for server builds. Local
checks report failures directly and do not create GitHub issues or upload
artifacts. Keep reports with the revision you tested.

| Check | Command |
| --- | --- |
| Dependency updates, including the Python lockfile | `make check-deps` |
| Rust advisories across four lockfiles | `make audit` (cargo-audit 0.22) |
| 90% line coverage per crate | `make coverage-crypto coverage-file coverage-types coverage-wire coverage-rql` |
| Advisory parser coverage | `make coverage-parser` writes `target/parser.lcov` |
| [Parser fuzzing](../../fuzz/README.md) | `make fuzz-parsers FUZZ_SECONDS=60` (default 2700 seconds per target) |
| Backup and restore, fault injection | `make drill-nightly`, `make test-dst-sweep test-dst-storage` |
| Recovery and storage growth | `make -k test-storage-apocalypse test-memory-regressions test-dst-storage test-native-recovery` |
| [TLA+ models](../../specs/tla/README.md) | `make check-tla` (JDK 17 and pinned `tools/tla2tools.jar`) |
| SQL reference, Park migration, gRPC compatibility | `make check-sql-reference`, `make test-park`, `make test-grpc` |
| PostgreSQL clients and NetBird | `make test-pgwire` or `make test-pgwire-compare` for the differential suites (Docker and Python cryptography) |
| Native engine, browser, example, JS/WASM codecs | `make test-browser-native`, `make test-browser`, `make test-browser-example`, `make test-client-codecs` |
| KV and query harness tests and captured checksums | `make check-benchmarks` |
| KV samples against disposable Redis, columnar reads | `make bench-kv` (Docker and free port 5000), `make bench-columnar` |
| Performance and space | `make perf-gate` or [compare two builds](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/perf/paired-comparison.md) |
| Bootstrap importer and optimized runtime qualifier | `make operator-bootstrap`, `make runtime-qualification` (clean Linux x86_64 GNU checkout) |

Coverage requires `rustup component add llvm-tools-preview` and
`cargo install cargo-llvm-cov --locked`. Run coverage commands sequentially.

Browser and codec checks use Node 22, pnpm 9.15, the Rust `wasm32-unknown-unknown`
target and wasm-bindgen CLI 0.2.120. Interop also uses Dart 3.13.7 and .NET 8.
Install dependencies once before running the relevant checks.

```sh
pnpm install --frozen-lockfile --ignore-scripts --filter @reddb-io/browser-example... --filter @reddb-io/browser
pnpm --filter @reddb-io/browser exec playwright install --with-deps chromium firefox webkit
```

## Standard public runners

### Nightly qualification

The ordinary public group must admit both
`reddb-io/reddb/.github/workflows/ci.yml@refs/heads/main` and
`reddb-io/reddb/.github/workflows/tests.yml@refs/heads/main`.
After an operator verifies both entries, set the repository Actions variable
`REDDB_NIGHTLY_RUNNERS=trial` and run `gh workflow run ci.yml --ref main`.
Check the job runner names, queue times, test counts and storage reports.
Compare a second run of the same commit for cache reuse. If both pass and
the unit jobs fit, set the variable to `true` for the schedule. Unset it to
restore the previous routing. Trial mode leaves the schedule unchanged.

The organization runs selection, lint, version and contract checks, Helm,
the validation sidecar, the unit build and its six partitions, and test reporting.
Keep the integration shards and the other heavy jobs on hosted runners
until larger workers are verified.
The issue reporter stays hosted so a worker failure can still be reported.
PRs and release publishing keep their existing runners.

### Sharing Linux test binaries

One Linux x64 job builds the library and binary tests. Six unit jobs fetch
its Nextest archive by artifact ID, check its SHA-256 and run disjoint
partitions. They use the same runner pool, workspace path and Nextest
version as the build. If the one-day archive expires, rerun the workflow.

Four hosted jobs start alongside the unit build. Each builds and runs
only its share of the enabled integration targets. Cargo selects matching
names across workspace packages, so targets with the same name stay on
the same runner. Sharing one archive for these tests cost 11.47 GB per
download in [the trial](https://github.com/reddb-io/reddb/actions/runs/52661492579).

On the same Rust source, [the prior workflow](https://github.com/reddb-io/reddb/actions/runs/52656696575)
took 33m 00s and [the split build](https://github.com/reddb-io/reddb/actions/runs/52668661672)
took 22m 19s from the start of Quick checks to the end of Tests. Both
reported the same 17,017 unique test IDs. Runner load and cache hits vary.

The unit build and integration shards restore the same Rust dependencies.
Only the first integration shard saves that cache outside pull requests.
The separate MCU, doctest and persistence job uses its own cache.
PR builds also read compiler outputs from the shared sccache. They skip
writes because only that PR could restore them. A retry may recompile
more code. Nightly and manual runs still populate the compiler cache.

The report requires all ten partition results and the separate MCU,
doctest and persistence checks. Windows, ARM, WebAssembly and release
checks keep their own builds because the target or build profile differs.

### Contract and release runners

After the public runner group admits `reddb-io/reddb/.github/workflows/ci.yml@refs/heads/main`,
set the repository Actions variable `REDDB_USE_PUBLIC_RUNNERS=true` for the
contract and docs matrix checks on main. Unset it to return to hosted execution.
The release site uses a read-only reusable workflow on `main`. Its checkout and
browser artifact come from the calling release. After the runner group admits
`release-site.yml@refs/heads/main`, set `RELEASE_WORKERS=qualify` for a manual
`build_only=true` run on main. Set it to `live` to prioritize the site build
for Changesets bot dispatches on version tags. Unset it to restore hosted
execution. Tag pushes, other branches and manual publications stay hosted.
For a native build comparison, first confirm the release runner group admits
`reddb-io/reddb/.github/workflows/release.yml@refs/heads/main`. Record the
current `RELEASE_WORKERS` value and run the hosted baseline below on main.
Set `RELEASE_WORKERS=native-qualify` and repeat on the same main commit with
no version override. Restore the prior value when finished. Only the GNU
Linux x64 server and minimal client move to the organization runner. This
trial cannot produce a `RedDB-Build` receipt.

Only the trial's crates.io verification job substitutes the run ID for the
patch number in its checkout. This lets Cargo verify changed packages on
main when the checked-in version already exists on crates.io. The binaries
keep their checked-in version. Publication always verifies the real version.

The trial also keeps instrumented dependencies in a separate cache for each
GNU Linux server target. Compare two successful runs on the same commit.
Read the native job summaries for Cargo artifact counts and seconds per pass.
An exact cache hit alone does not show how much compilation was avoided.
Check CPU usage and throttling, peak memory where available, and target size
against the runner limits. Both passes log target size and filesystem free
space every 30 seconds, including during failed builds. These samples can
miss brief peaks and post-job cache compression. Filesystem free space
alone does not account for pod quotas. Compare queue time and the last
platform to finish before changing capacity. The trial regenerates the training data on each
run, discards the optimized output directory after smoke testing and skips
cache saves on failed jobs. Normal releases keep their previous cache keys.

In the trial, each native platform builds its embedded library on a separate
hosted runner alongside the server. This keeps Cargo from enabling server
features in library dependencies. Check both the `ffi-<platform>` and
`<platform>` artifacts and confirm the ABI, CLI and SDK checks pass. Compare
the time until both jobs finish, including queues, and record total runner
minutes, cache transfers and disk usage.

Stable tags built from source also split the GNU Linux library from the
server and client on GitHub-hosted runners. Both jobs must pass before
publication. The release collects their files under the same download names.
Manual qualification and approved archive promotion keep one bundle per
platform. Stable tags use the existing release cache keys.

In this trial the static ARM64 build stays on GitHub and uses a separate
cache for dependencies built with profile instrumentation. Run the trial
twice on the same commit. Check the cache restore and the time for Static
Pass 1 on both runs. Training starts with an empty profile directory every
time. Compare runs only if training succeeded on both. The final build keeps
the release optimization settings. Ordinary releases keep their original
cache and discard the instrumented build directory.

Native builds, static builds, Node addons and crates.io package checks can
restore compatible Rust caches from `main`. Only runs on `main` save them.
GitHub scopes other writes to their branch or tag, so the next tag cannot
reuse them. A retry on the same tag may need to rebuild dependencies.

The remaining release jobs, including publication, use GitHub runners:
`ubuntu-24.04`, `ubuntu-24.04-arm`, `windows-2025` and `macos-15`.
The ARM64 release leg remains native. Platform switches below retain their
existing defaults; this migration does not enable additional targets.

Quick checks reject paid Blacksmith runner labels, including those in JSON
platform matrices.

Validate the actual stable release build path without publication:

```sh
gh workflow run release.yml --repo reddb-io/reddb --ref <branch> \
  -f channel=stable -f build_only=true -f publish_cargo=false
```

### Measure a published release

Fetch the published tag, then run `python3 scripts/release/release_time.py RUN_ID`
with Python 3.11 or later and the GitHub CLI. Use the completed Release run
for the tag. The clock starts when the first source build job starts and ends
when the release workflow completes. A `RedDB-Build` receipt brings the
earlier build and the entire wait for publication into the same measurement.
The command exits unsuccessfully above 20 minutes or if it cannot verify the
run. A cancelled or failed publication cannot pass the budget.

### Reuse qualified native binaries on a stable tag

For a release from the **exact commit** built above, wait for the entire
first attempt to pass. Review the native packages and copy the
`RedDB-Build` line from the **Record native release artifacts** job summary.
Add it as a separate paragraph when creating the annotated tag, before
pushing it through the normal release process.

```sh
git tag -a "v$VERSION" "$QUALIFIED_COMMIT" -m "Release v$VERSION" \
  -m "RedDB-Build: $RUN_ID $FINGERPRINT"
```

The tag pins the repository, commit, version, platform selection and each
native archive ID and SHA-256. The tag workflow restores the native servers,
clients, FFI packages, static binaries and Node addons. Smoke tests, SDK
integration, driver checks, crate verification, Browser, site, firmware,
container checks and publication gates still run. A mismatch or expired
archive stops promotion. Never move a published tag.

For a different commit (including a squash merge), a rerun, or a release
without an approved build, omit the trailer for the full source build.
Lightweight tags and ordinary Changesets tags keep that behavior.

### Build-only checks

`build_only` defaults to the checked-out version and skips every publishing
job plus public-release asset verification. Binary builds, native smoke tests,
checksums, driver tests, the Browser package, the site with its playground
and the non-blocking binary size report still execute. The run also builds the
server and client images locally and fails if either has a HIGH or CRITICAL
vulnerability or the server does not boot. Normal tag/manual releases
retain their publication conditions. Rust compilation uses two concurrent jobs
on standard runners; the native runner capacity is recorded in job summaries.

## Release components

Full CI and stable releases run the Browser action to test the packed
Browser engines in Chromium, Firefox and WebKit and the in-memory SDK on
Node.js, Bun and Deno. A local workerd test checks the precompiled module.
Stable releases with Linux x64 enabled use the packed engine and three
native members to verify offline conflict resolution. The stable release builds the playground and
documentation with that same tarball before publishing. The Pages deployment
on `main` checks the archive against `SHA256SUMS` when the latest tag and
the checkout have identical Git trees. This includes a version PR merge
that preserves every file. Any tree difference or a manual deployment
without a tag triggers a rebuild from the checkout. The deployment
reports its own status in Deploy Documentation.

Full CI and stable releases also call the Nano action. To exercise just
the MCU host tests and the Nano ESP32 cross-build, dispatch `ci.yml` with
`nano_only=true`. The stable release builds firmware in parallel. The optional
`publish-nano` job attaches the archive and its own `.sha256` file after the
GitHub release exists. No registry publication depends on this job.

## Platform switches

Multiplatform workflows declare `ENABLE_*` variables in their top-level `env`.
Values must be `true` or `false`. Repository Actions variables with the same
names override the workflow defaults, so platforms can be changed without a commit.

| Variable | Default |
| --- | --- |
| `ENABLE_LINUX_X64` | `true` |
| `ENABLE_LINUX_ARM64` | `true` |
| `ENABLE_WINDOWS_X64` | `true` |
| `ENABLE_WINDOWS_ARM64` | `false` |
| `ENABLE_MACOS_X64` | `false` |
| `ENABLE_MACOS_ARM64` | `false` |
| `ENABLE_LINUX_ARMV7` | `false` |
| `ENABLE_LINUX_X86` | `false` |

`x64` means x86_64; `ARM64` means aarch64. glibc/musl and baseline variants
follow their OS/architecture switch. A flag only enables targets already supported
by that workflow; it does not add new build targets. Older tags keep their original
workflow configuration.

The lightweight `Select platforms` job filters matrices before platform runners
are allocated. Disabled platforms create no build/test runner. All native
platforms can be disabled; jobs that require their artifacts then skip. Portable
web packages and platform-independent orchestration keep their existing behavior. The
automatic Quick checks lane remains separate from manual release-adjacent
jobs.

Example (change only future runs):

```sh
gh variable set ENABLE_MACOS_ARM64 --body true
gh variable set ENABLE_WINDOWS_ARM64 --body false
```

Inspect the `Select platforms` job summary to see the effective selection.

Select `preview_platforms: true` in Run workflow to execute only the lightweight
platform selector. Builds, tests and publication are all skipped in this mode.
