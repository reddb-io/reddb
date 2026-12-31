# Changesets

This folder is managed by [Changesets](https://github.com/changesets/changesets) — every PR that needs a release entry drops a markdown file here describing the bump and what changed. The CI Release PR aggregates all changesets into a single version bump + tag + GitHub Release + npm/crates/PyPI publish.

## Daily workflow for contributors

When your PR touches anything user-visible (driver behaviour, server behaviour, schema, public API, etc.), run:

```bash
pnpm changeset
```

The CLI asks:

1. **Which packages changed?** Pick from `@reddb-io/{cli,sdk,client,client-bun}`. These four are **locked together** (`fixed` in `config.json`) — touching one bumps all four to the same version. That keeps the npm SDK in sync with the engine binary.
2. **What kind of bump?** `patch` for fixes, `minor` for back-compat features, `major` for breaking changes. Lock-step group all bump to the highest level chosen.
3. **Summary.** One line — this lands in `CHANGELOG.md` and the GitHub Release notes via `@changesets/changelog-github`.

This creates `.changeset/<random-slug>.md`. Commit it with your code change in the same PR.

A PR that changes only CI, tests or docs needs no changeset. The quick checks refuse a change of the program without one. If nobody who uses RedDB can notice the change, commit an empty one: `pnpm changeset --empty`.

## What the CI does

While the repository variable `AUTOMATIC_RELEASES` is `on`, every merge to `main` updates the version PR, and the PR is merged, tagged and released when its checks are green. See [Automatic releases](../.github/workflows/README.md#automatic-releases).

A version can also be made by hand while automatic releases are paused. Merge it back to `main` before you switch them on again, otherwise the same version number is offered twice.

Otherwise run `.github/workflows/changesets.yml` manually on `main` from Actions or with `gh workflow run changesets.yml --ref main`. Run it again after merging the version PR to tag and dispatch the release.

- **If there are pending changesets**, the action runs `pnpm release:version` to generate the synchronized versions and changelogs in a single "Version Packages" PR.
- **On the next manual run after that PR is merged**, the action tags and pushes `v<version>`, then explicitly dispatches `.github/workflows/release.yml` on that tag. Checkout uses the workflow token, whose tag pushes do not trigger another workflow. An existing tag without a release run is recovered; an existing run for its commit is not submitted again.
- The release workflow builds all platform binaries, creates the GitHub Release with the assets, and only **after** that succeeds publishes to npm, crates.io, and GHCR. The `publish-*` jobs in `release.yml` have `needs: [plan, publish-github]` — so npm never has a version that lacks a GitHub Release.

## What changed vs the old flow

We used to run `pnpm version patch` locally. That tagged immediately and pushed, opening a window where `package.json` on `main` had a version with no corresponding GitHub Release — the `postinstall` of `@reddb-io/sdk` would `404` until the release workflow finished. Changesets eliminates that: the version bump and the release happen atomically in CI.

## Reference

- Tool: <https://github.com/changesets/changesets>
- Config: [`config.json`](./config.json) (`fixed` array enforces the four-package lock-step)
- Release runbook: [`../docs/legacy/release-runbook.md`](../docs/legacy/release-runbook.md)
