import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";

const repoRoot = path.resolve(import.meta.dirname, "..");

function read(relativePath) {
  // Compare text against Git's LF representation on Windows checkouts with autocrlf.
  const text = fs.readFileSync(path.join(repoRoot, relativePath), "utf8");
  return process.platform === "win32" ? text.replaceAll("\r\n", "\n") : text;
}

test("gRPC uses a single upstream runtime and fixed compression bindings", () => {
  for (const lockfile of ["Cargo.lock", "drivers/node/Cargo.lock", "drivers/python/Cargo.lock"]) {
    const packages = read(lockfile).split("[[package]]");
    for (const name of ["tonic", "tonic-prost"]) {
      const matches = packages.filter(entry => entry.includes(`name = "${name}"\n`));
      assert.equal(matches.length, 1, `${lockfile} must resolve one ${name}`);
      assert.match(matches[0], /^source = "registry\+/m);
    }
    assert.doesNotMatch(read(lockfile), /^name = "reddb-io-tonic(-prost)?"$/m);
    for (const entry of packages) {
      if (/^name = "zstd"$/m.test(entry)) assert.match(entry, /^version = "0\.14\.3"$/m);
      if (/^name = "zstd-safe"$/m.test(entry)) assert.match(entry, /^version = "8\.2\.0"$/m);
    }
  }
});

test("the release site builds the caller's artifacts with read-only runner access", () => {
  const release = read(".github/workflows/release.yml");
  const site = read(".github/workflows/release-site.yml");
  const caller = workflowJob(release, "documentation");
  assert.match(caller, /uses: reddb-io\/reddb\/\.github\/workflows\/release-site\.yml@main/);
  assert.match(caller, /needs: \[plan, browser\]/);
  assert.match(caller, /permissions: \{contents: read\}/);
  assert.match(site, /workflow_call:/);
  assert.doesNotMatch(site, /secrets:|: write|^\s+ref:/m);
  assert.match(site, /github\.actor == 'github-actions\[bot\]'/);
  assert.match(site, /vars\.RELEASE_WORKERS == 'live'/);
  assert.match(site, /'reddb-release-linux-x64' \|\| 'ubuntu-latest'/);
  assert.match(site, /git merge-base --is-ancestor "\$GITHUB_SHA" refs\/remotes\/origin\/main/);
  assert.match(site, /name: docs-site/);
  assert.match(workflowJob(release, "publish-github"), /needs\.documentation\.result == 'success'/);
});

test("the MCU package is versioned, qualified and published after its engine dependencies", () => {
  const release = read(".github/workflows/release.yml");
  const enginePublish = release.indexOf("publish_one reddb-io-engine");
  const mcuPublish = release.indexOf("publish_one reddb-io-mcu");
  assert.notEqual(enginePublish, -1);
  assert.ok(enginePublish < mcuPublish, "the engine must reach crates.io before the MCU package");

  const sync = read("scripts/sync-version.js");
  assert.match(sync, /crates\/reddb-mcu\/Cargo\.toml/);
  assert.match(sync, /'reddb-io-mcu'/);
  assert.match(read("scripts/check-versions.sh"), /Cargo\.lock reddb-io-mcu/);
  assert.match(
    read(".github/workflows/ci.yml"),
    /reddb-io-mcu --features host-flash-model/,
  );
  assert.doesNotMatch(read("crates/reddb-mcu/Cargo.toml"), /^publish = false$/m);
});

test("Nano ESP32 firmware ships the canonical version from the locked project", () => {
  const dir = "crates/reddb-mcu/firmware/nano-esp32";
  const version = JSON.parse(read("package.json")).version;
  const sync = read("scripts/sync-version.js");
  for (const file of ["Cargo.toml", "Cargo.lock"]) {
    assert.ok(sync.includes(`'${dir}/${file}'`), `version commit must stage ${file}`);
  }
  assert.equal(read(`${dir}/Cargo.toml`).match(/^version = "(.+)"$/m)?.[1], version);
  const entries = read(`${dir}/Cargo.lock`).split("[[package]]");
  for (const name of ["reddb-mcu-nano-esp32", "reddb-io-mcu", "reddb-io-engine", "reddb-io-file", "reddb-io-rql", "reddb-io-types"]) {
    const entry = entries.find(block => block.includes(`name = "${name}"`));
    assert.equal(entry?.match(/^version = "(.+)"$/m)?.[1], version, name);
  }
  const workflow = read(".github/actions/nano-release/action.yml");
  assert.ok(workflow.includes(`working-directory: ${dir}`));
  assert.match(workflow, /cargo \+esp build --locked --release/);
  assert.match(workflow, /--chip esp32s3 --partition-table partitions\.csv/);
  assert.match(workflow, /reddb-nano-esp32-\$VERSION\.tar\.gz/);
  assert.match(workflow, /if-no-files-found: error/);
});

/**
 * Regex source matching `uses: <repo>@<tag>` in either of the forms the
 * workflows may use: the bare tag, or a commit SHA pinned with the tag kept in
 * a trailing comment (`@<sha> # <tag>`). Actions are SHA-pinned so a
 * retagged release cannot swap the code a workflow runs; Dependabot keeps the
 * SHA and the comment in step. The assertions below care about *which*
 * release is used, not how it is spelled.
 */
function actionRef(repo, tag) {
  const r = repo.replace(/[.*+?^${}()|[\]\\/]/g, "\\$&");
  const t = tag.replace(/[.*+?^${}()|[\]\\/]/g, "\\$&");
  return `${r}@(?:${t}|[0-9a-f]{40} # ${t})`;
}

function workflowJob(workflow, name) {
  const job = workflow.match(new RegExp(`\\n  ${name}:[\\s\\S]*?(?=\\n  [a-zA-Z0-9_-]+:|\\n$)`));
  return job?.[0] ?? "";
}

test("Python driver CI reports the mirrored lockfile remediation before locked builds", () => {
  const workflow = read(".github/workflows/ci.yml");
  const pythonDriver = workflowJob(workflow, "drivers-python-build");
  const lockGuard = pythonDriver.indexOf("name: Verify drivers/python/Cargo.lock is current");
  const firstLockedBuild = pythonDriver.indexOf("run: cargo check --locked");

  assert.ok(lockGuard >= 0, "Python driver CI must check its mirrored lockfile explicitly");
  assert.ok(lockGuard < firstLockedBuild, "the lockfile guard must run before either locked build");
  assert.match(
    pythonDriver,
    /if ! cargo metadata --locked --format-version 1 > \/dev\/null 2>&1; then/,
  );
  assert.match(
    pythonDriver,
    /echo "::error::drivers\/python\/Cargo\.lock is stale; regenerate with: cd drivers\/python && cargo check"/,
  );
  assert.match(
    pythonDriver,
    /# Regenerate the intentionally separate lockfile with: cd drivers\/python && cargo check/,
  );
});

test("red_client size guard is wired to a documented local and CI budget check", () => {
  const budget = read("crates/reddb-client/SIZE_BUDGET").trim();
  const sizeScript = read("scripts/check-red-client-size.sh");
  const ciWorkflow = read(".github/workflows/ci.yml");
  const clientReadme = read("crates/reddb-client/README.md");

  assert.match(budget, /^[0-9]+$/);
  assert.match(sizeScript, /cargo build --locked --release --bin "\$BIN_NAME" -p reddb-io-client --no-default-features/);
  assert.match(sizeScript, /strip -s "\$stripped"/);
  assert.match(sizeScript, /size > budget/);
  assert.match(ciWorkflow, /red_client size budget[\s\S]*run: \.\/scripts\/check-red-client-size\.sh/);
  assert.match(clientReadme, /SIZE_BUDGET[\s\S]*scripts\/check-red-client-size\.sh/);
});

test("red_client container release contract uses the thin client Dockerfile and package", () => {
  const dockerfile = read("Dockerfile.client");
  const releaseWorkflow = read(".github/workflows/release.yml");
  const adr = read(".red/adr/0004-red-client-container-image.md");

  assert.match(dockerfile, /--bin red_client -p reddb-io-client\s+--no-default-features/);
  assert.match(dockerfile, /FROM gcr\.io\/distroless\/static-debian13:nonroot@sha256:[a-f0-9]{64} AS runtime/);
  assert.match(dockerfile, /ENTRYPOINT \["\/red_client"\]/);
  assert.match(releaseWorkflow, /publish-client-image:/);
  assert.match(releaseWorkflow, /readelf --program-headers --dynamic/);
  assert.match(releaseWorkflow, /file: docker\/Dockerfile\.client\.release/);
  assert.match(releaseWorkflow, /ghcr\.io\/\$\{\{ github\.repository \}\}-client/);
  assert.match(adr, /ghcr\.io\/reddb-io\/reddb-client:<version>/);
  assert.match(adr, /Target size: < 10 MB/);
});

test("release images keep executable ownership separate from writable state", () => {
  for (const name of ["Dockerfile", "Dockerfile.client", "docker/Dockerfile.release",
    "docker/Dockerfile.client.release", "docker/Dockerfile.musl"]) {
    const file = read(name);
    for (const line of file.match(/^FROM .+$/gm)) {
      assert.match(line, /@sha256:[a-f0-9]{64}( |$)/, name);
    }
    assert.match(file, /^COPY .*--chown=0:0 --chmod=0555 .*\/red(_client)?$/m, name);
    assert.match(file, /^USER nonroot:nonroot$/m, name);
    if (!name.includes("client")) {
      assert.match(file, /--chown=nonroot:nonroot .* \/data/);
      assert.match(file, /--chown=nonroot:nonroot .* \/etc\/reddb/);
    }
  }
  assert.match(read("docker/Dockerfile.release"), /distroless\/cc-debian13:/);
  const musl = read("docker/Dockerfile.musl");
  assert.match(musl, /distroless\/static-debian13:/);
  assert.match(musl, /docker-bin\/\$\{TARGETARCH\}\/red-static /);
  assert.doesNotMatch(musl, /cargo build/);
  assert.match(read("docker/Dockerfile.client.release"), /distroless\/static-debian13:/);
});

test("Docker release images publish from GitHub Actions under reddb-io GHCR only", () => {
  const releaseWorkflow = read(".github/workflows/release.yml");
  const serverDockerfile = read("docker/Dockerfile.musl");
  const dockerHubHost = new RegExp(["docker", "io"].join("\\."));
  const dockerHubSecretPrefix = new RegExp(["DOCKER", "HUB_"].join(""));
  const legacyPersonalGhcrNamespace = new RegExp(["ghcr\\.io/[^\\s'\"]*foratt", "ini"].join(""), "i");

  assert.match(releaseWorkflow, /publish-docker:/);
  assert.match(releaseWorkflow, /ghcr\.io\/\$\{\{ github\.repository \}\}/);
  assert.match(releaseWorkflow, /ghcr\.io\/\$\{\{ github\.repository \}\}-client/);
  assert.match(serverDockerfile, /COPY .*docker-bin\/\$\{TARGETARCH\}\/red-static \/usr\/local\/bin\/red/);
  assert.doesNotMatch(serverDockerfile, /cargo build/);
  assert.doesNotMatch(releaseWorkflow, dockerHubHost);
  assert.doesNotMatch(releaseWorkflow, dockerHubSecretPrefix);
  assert.doesNotMatch(releaseWorkflow, legacyPersonalGhcrNamespace);

  const jobBlock = (name) => releaseWorkflow.match(new RegExp(`\\n  ${name}:\\n[\\s\\S]*?(?=\\n  [a-z][a-z-]*:\\n)`))?.[0] ?? "";
  const buildServer = jobBlock("build-server-image");
  const buildClient = jobBlock("build-client-image");
  for (const [job, binary] of [[buildServer, "red"], [buildClient, "red_client"]]) {
    assert.match(job, new RegExp(`uses: ${actionRef("actions/download-artifact", "v8")}`));
    for (const cpu of ["x86_64", "aarch64"]) {
      assert.ok(job.includes(`name: linux-${cpu}-static\n`));
      assert.ok(job.includes(`/${binary}-linux-${cpu}-static docker-bin/`));
    }
  }
  assert.doesNotMatch(releaseWorkflow, /run: make artifact-size/);
  assert.ok(releaseWorkflow.includes("scripts/artifact-size.sh binary release/red-linux-x86_64-static"));
  for (const job of ["build-server-image", "build-client-image"]) {
    assert.ok(releaseWorkflow.includes("@" + "${{ needs." + job + ".outputs.digest }}"));
  }
  assert.match(buildServer, /file: docker\/Dockerfile\.musl/);
  assert.match(releaseWorkflow, /cosign sign --yes "\$\{IMAGE\}@\$\{DIGEST\}"/);

  for (const [jobName, build, imagePattern] of [
    ["publish-docker", buildServer, /IMAGE: ghcr\.io\/\$\{\{ github\.repository \}\}\n/],
    ["publish-client-image", buildClient, /IMAGE: ghcr\.io\/\$\{\{ github\.repository \}\}-client\n/],
  ]) {
    const publish = jobBlock(jobName);
    assert.match(build, new RegExp(`id: build[\\s\\S]*uses: ${actionRef("docker/build-push-action", "v7")}`), `${jobName} promotes a built digest`);
    assert.match(publish, /id-token: write/, `${jobName} must allow keyless signing`);
    assert.match(publish, new RegExp(`uses: ${actionRef("sigstore/cosign-installer", "v4.1.2")}`), `${jobName} installs Cosign`);
    assert.match(publish, imagePattern, `${jobName} signs the expected GHCR image`);
    assert.match(publish, /^      - [&*]promote-image$/m, `${jobName} signs and promotes the checked digest`);
  }
});

test("release workflow uses runnable toolchain and pack commands", () => {
  const releaseWorkflow = read(".github/workflows/release.yml");

  assert.doesNotMatch(releaseWorkflow, /1\.100\.0/);
  assert.doesNotMatch(releaseWorkflow, /pnpm pack --dry-run/);
  assert.match(releaseWorkflow, /pnpm pack --pack-destination "\$RUNNER_TEMP"/);
});

test("Docker and CI build with the Rust version pinned in rust-toolchain.toml", () => {
  const pin = read("rust-toolchain.toml").match(/^channel = "(\d+\.\d+\.\d+)"$/m)[1];

  assert.equal(read("Dockerfile").match(/^FROM rust:([\d.]+)-/m)[1], pin);
  assert.equal(read("bench/lab/run.py").match(/^RUST = "rust:([\d.]+)-/m)[1], pin);
  assert.match(read("Dockerfile.client"), /COPY rust-toolchain\.toml/);
  for (const dir of [".github/workflows", ".github/actions"]) {
    for (const file of fs.readdirSync(path.join(repoRoot, dir), { recursive: true })) {
      if (!/\.ya?ml$/.test(file)) continue;
      for (const line of read(path.join(dir, file)).split("\n")) {
        // Only the fuzz job, on nightly, installs Rust another way.
        if (/rust-toolchain@/.test(line)) assert.match(line, /# nightly$/, `${file}: ${line}`);
        assert.doesNotMatch(line, /(?:toolchain install|rustup run|cargo \+|rustc \+|rust[-:]) ?1\.\d/, file);
      }
    }
  }
});

test("main Docker image builds from files present in the repository", () => {
  const dockerfile = read("Dockerfile");
  const compose = read("testdata/compose/replica.yml");

  assert.match(dockerfile, /COPY crates\/ crates\//);
  for (const file of [dockerfile, read("Dockerfile.client")]) {
    assert.match(file, /--mount=type=cache,target=\/usr\/local\/cargo\/registry/);
    assert.match(file, /--mount=type=cache,target=\/app\/target/);
    assert.doesNotMatch(file, /COPY --from=builder .*\/app\/target\//);
  }
  assert.match(dockerfile, /cargo build --release --locked --bin red/);
  assert.doesNotMatch(dockerfile, /echo 'fn main\(\) \{\}'/);
  assert.doesNotMatch(dockerfile, /COPY proto\//);
  assert.doesNotMatch(dockerfile, /COPY benches\//);
  assert.match(compose, /context: \.\.\/\.\./);
});

test("verify-release-assets gates every npm publish on the binary contract (#418)", () => {
  const script = read("scripts/verify-release-assets.sh");
  const workflow = read(".github/workflows/release.yml");
  const runbook = read("docs/legacy/release-runbook.md");
  const assetName = read("packages/internal-asset-fetcher/src/asset-name.js");

  for (const suffix of [
    "linux-x86_64",
    "linux-aarch64",
    "windows-x86_64.exe",
  ]) {
    assert.ok(script.includes(suffix), `verify script lists ${suffix}`);
    assert.ok(assetName.includes(suffix), `asset-name.js still maps to ${suffix}`);
  }
  for (const suffix of ["macos-aarch64"]) {
    assert.ok(assetName.includes(suffix), `asset-name.js still maps optional ${suffix}`);
  }
  for (const suffix of ["linux-armv7", "macos-x86_64"]) {
    assert.ok(!script.includes(suffix), `verify script must not require retired ${suffix}`);
    assert.ok(!assetName.includes(suffix), `asset-name.js must not map retired ${suffix}`);
  }
  assert.match(script, /BINS=\(red red_client\)/);
  assert.match(
    script,
    /EXTRA_ASSETS=\(\s+checksums\.txt\s+SHA256SUMS\s+"reddb-io-browser-\$\{TAG#v\}\.tgz"\s+"reddb-docs-\$\{TAG#v\}\.tar\.gz"\s+"red-\$\{TAG\}\.spdx\.json"\s+"red-\$\{TAG\}\.cyclonedx\.json"\s+\)/,
  );
  assert.match(script, /gh release view "\$TAG" --repo "\$REPO" --json assets/);

  assert.match(workflow, /verify-release-assets:/);
  assert.match(workflow, /-name 'reddb-io-browser-\*\.tgz'/);
  assert.doesNotMatch(script, /reddb-nano-esp32/);
  assert.match(workflow, /gh release upload "\$TAG".*"\$archive" "\$archive.sha256"/);
  assert.match(workflow, /-name 'reddb-docs-\*\.tar\.gz'/);
  assert.match(workflow, /bash scripts\/verify-release-assets\.sh "\$RELEASE_TAG"/);
  for (const job of [
    "publish-npm",
    "publish-js-driver",
    "publish-js-client",
    "publish-bun-client",
    "publish-browser",
  ]) {
    const re = new RegExp(`${job}:[\\s\\S]*?needs: \\[plan, publish-github, verify-release-assets(, publish-(npm-platforms|js-client))?\\]`);
    assert.match(workflow, re, `${job} must depend on verify-release-assets`);
  }

  assert.match(runbook, /Release asset contract/);
  assert.match(runbook, /checksums\.txt/);
  assert.match(runbook, /verify-release-assets\.sh/);
});

test("npm platform packages publish before cli/sdk and no package runs an install script", () => {
  const workflow = read(".github/workflows/release.yml");
  const rc = workflowJob(workflow, "rc-publish-npm");

  assert.match(workflow, /publish-npm-platforms:[\s\S]*?needs: \[plan, publish-github, verify-release-assets\]/);
  for (const job of ["publish-npm", "publish-js-driver"]) {
    assert.match(
      workflow,
      new RegExp(`  ${job}:[\\s\\S]*?needs: \\[plan, publish-github, verify-release-assets, publish-npm-platforms\\]`),
      `${job} must wait for the platform packages it depends on`,
    );
  }
  assert.match(workflow, /npm-platform-packages\.mjs inject --version "[^"]+" package\.json/);
  assert.match(workflow, /npm-platform-packages\.mjs inject --version "[^"]+" drivers\/js\/package\.json/);
  assert.match(rc, /npm-platform-packages\.mjs build --allow-missing/);
  assert.match(rc, /npm-platform-packages\.mjs inject/);

  for (const manifest of ["package.json", "drivers/js/package.json", "drivers/js-client/package.json"]) {
    const scripts = JSON.parse(read(manifest)).scripts ?? {};
    for (const hook of ["preinstall", "install", "postinstall"]) {
      assert.equal(scripts[hook], undefined, `${manifest} must not define ${hook}`);
    }
  }
});

test("each enabled native Node addon must load before publication and after npm installation", () => {
  const workflow = read(".github/workflows/release.yml");
  const addon = workflowJob(workflow, "build-addon");
  const check = workflowJob(workflow, "verify-native-sdk");
  assert.match(addon, /matrix: .*outputs\.matrix_native/, "only native targets build the addon");
  assert.match(addon, /set -euo pipefail/);
  assert.match(addon, /cargo build --locked --release --target \$\{\{ matrix\.target \}\}/);
  assert.match(addon, /Engine\.open\(\)/, "the addon must be loaded and opened before it ships");
  assert.match(addon, /reddb-node-\$\{\{ matrix\.asset_name \}\}\.node\*/);
  assert.match(check, /needs: \[platforms, build, build-addon\]/);
  assert.match(check, /REDDB_BINARY_PATH=.*native-engine\.e2e\.test\.mjs/);
  assert.match(workflowJob(workflow, "publish-github"), /needs\['verify-native-sdk'\]\.result == 'success'/);
  assert.match(workflow, /-name 'reddb-node-\*'/, "the addon must be in SHA256SUMS so the platform package can verify it");
  const npmJob = workflow.slice(workflow.indexOf("\n  publish-npm-platforms:\n"), workflow.indexOf("\n  publish-npm:\n"));
  assert.match(npmJob, /gh release download[^\n]*\n[^\n]*--pattern 'reddb-node-\*\.node'/, "the npm builder must receive the released addon");
  assert.match(read("scripts/verify-release-assets.sh"), /reddb-node-\$\{suffix\}\.node/);
  const postPublishJob = workflow.slice(workflow.indexOf("\n  verify-published-sdk:\n"), workflow.indexOf("\n  publish-js-client:\n"));
  assert.match(postPublishJob, /needs: \[plan, platforms, publish-js-driver\]/);
  assert.match(postPublishJob, /wait-for-npm-package\.sh "\$VERSION" @reddb-io\/sdk "\$platform_package"/);
  assert.match(postPublishJob, /test-published-sdk\.mjs/);
});

test("the shared embedded ABI is loaded, packaged and release-blocking", () => {
  const workflow = read(".github/workflows/release.yml");
  const verifier = read("scripts/verify-release-assets.sh");
  const runbook = read("docs/legacy/release-runbook.md");
  const buildJob = workflow.slice(workflow.indexOf("\n  build:\n"), workflow.indexOf("\n  artifact-sizes:\n"));

  assert.match(buildJob, /cargo build --locked --release --target \$\{\{ matrix\.target \}\} -p reddb-io-ffi/);
  assert.match(buildJob, /name: Package shared embedded ABI[\s\S]*reddb_abi_version[\s\S]*reddb_open/);
  assert.match(buildJob, /reddb-ffi-\$\{\{ matrix\.asset_name \}\}\*/);
  assert.match(workflow, /-name 'reddb-ffi-\*'/);
  assert.match(verifier, /NATIVE_SUFFIXES=\(\)/);
  assert.match(verifier, /reddb-ffi-\$\{suffix\}\.tar\.gz/);
  assert.match(runbook, /shared embedded ABI archive/);
});

test("stable and RC releases publish aggregate checksum manifests for installers", () => {
  const release = read(".github/workflows/release.yml");

  for (const name of ["publish-github", "rc-publish-github"]) {
    const workflow = workflowJob(release, name);
    assert.match(workflow, /name: Generate checksum manifest/);
    assert.match(workflow, new RegExp(`uses: ${actionRef("anchore/sbom-action/download-syft", "v0.24.3")}`));
    assert.match(workflow, /syft-version: v1\.46\.0/);
    assert.match(workflow, /name: Generate source SBOMs/);
    assert.match(workflow, /--exclude '\.\/\.git\/\*\*'/);
    assert.match(workflow, /--exclude '\.\/release\/\*\*'/);
    assert.match(workflow, /--exclude '\.\/release-sbom\/\*\*'/);
    assert.match(workflow, /--source-name RedDB\s+--source-version "\$\{VERSION\}"/);
    assert.match(workflow, /red-\$\{RELEASE_TAG\}\.spdx\.json/);
    assert.match(workflow, /red-\$\{RELEASE_TAG\}\.cyclonedx\.json/);
    assert.match(workflow, /name: Add SBOMs to release assets/);
    assert.match(workflow, /cp release-sbom\/\* release\//);
    assert.match(workflow, /find \. -maxdepth 1 -type f/);
    assert.match(workflow, /-name 'red-\*'/);
    assert.match(workflow, /-name 'red_client-\*'/);
    assert.match(workflow, /! -name '\*\.sha256'/);
    assert.match(workflow, /sort -z/);
    assert.match(workflow, /sha256sum/);
    assert.match(workflow, /> release\/checksums\.txt/);
    assert.match(workflow, /test -s release\/checksums\.txt/);
    assert.match(workflow, /cp release\/checksums\.txt release\/SHA256SUMS/);
    assert.match(workflow, /files: release\/\*/);
    assert.match(workflow, /releases\/download\/.+\/SHA256SUMS/);
    assert.match(workflow, /grep -E '  \(red\|red_client\)-linux-x86_64\$' SHA256SUMS \| sha256sum -c -/);
  }
});

test("local DR drill uses the current shell and public make target", () => {
  const makefile = read("Makefile");
  const script = read("scripts/drill-nightly.sh");

  assert.match(makefile, /\ndrill-nightly:\n\t@\.\/scripts\/drill-nightly\.sh/);
  assert.match(script, /CMD="cargo test --locked --test grouped_chaos_drill_persistence --no-fail-fast drill_"/);
  assert.match(script, /mktemp -t drill-nightly\.XXXXXX\.log/);
  assert.doesNotMatch(script, /mktemp -t reddb-drill-nightly/);
  assert.match(script, /eval "\$CMD" >"\$LOG" 2>&1/);
  assert.doesNotMatch(script, /bash -lc "\$CMD"/);
  assert.match(script, /issue #116/);
});

test("changesets checkout uses the default token before release PAT handoff", () => {
  const workflow = read(".github/workflows/changesets.yml");
  const checkoutStep = workflow.match(new RegExp(`- uses: actions/checkout@(?:v\\d+|[0-9a-f]{40} # v\\d+)[\\s\\S]*?(?=\\n\\n      - uses: pnpm/action-setup@(?:v[\\d.]+|[0-9a-f]{40} # v[\\d.]+))`))?.[0] ?? "";

  assert.match(checkoutStep, /fetch-depth: 0/);
  assert.match(checkoutStep, /token: \$\{\{ github\.token \}\}/);
  assert.match(workflow, /GITHUB_TOKEN: \$\{\{ secrets\.RELEASE_PAT \|\| secrets\.GITHUB_TOKEN \}\}/);
});

test("local coverage gates enforce the line floor and propagate failures", () => {
  const checks = read("scripts/local-checks.mk");
  for (const crate of ["crypto", "types", "file", "wire", "rql"]) {
    const command = checks.match(new RegExp("^coverage-.*\\b" + crate + "\\b.*:\\n\\t(.+)$", "m"))?.[1];
    assert.match(command, /^cargo llvm-cov .*--fail-under-lines 90$/);
  }
});

test("manual CI uses read-only repository permissions", () => {
  assert.match(read(".github/workflows/ci.yml"), /\npermissions:\n  contents: read\n\n/);
});

test("protoc downloads retry transient transport failures", () => {
  const action = read(".github/actions/install-protoc/action.yml");
  assert.match(action, /--retry 5/);
  assert.match(action, /--retry-all-errors/);
  assert.match(action, /--connect-timeout 20/);
  assert.match(action, /--max-time 300/);
});

test("on-demand parser fuzz runs as one bounded smoke check", () => {
  const workflow = read(".github/workflows/ci.yml");
  const fuzzParsers = workflowJob(workflow, "fuzz-parsers");

  assert.equal(workflowJob(workflow, "fuzz-targets"), "", "fuzz smoke must not fan out into separate runners");
  assert.match(fuzzParsers, /name: Fuzz Parsers/);
  assert.match(fuzzParsers, /needs:\s*\n\s*- gate\s*\n\s*- platforms\b/);
  assert.match(fuzzParsers, /needs\.platforms\.outputs\.linux_x64 == 'true'/);
  // The job also sits behind the `run_heavy` gate; the contract this test
  // pins is that it stays dispatch-only and opt-in, not the exact prefix.
  assert.match(
    fuzzParsers,
    /if:[^\n]*github\.event_name == 'workflow_dispatch' && inputs\.full_ci/,
  );
  assert.match(fuzzParsers, /timeout-minutes: 15/);
  assert.match(fuzzParsers, /FUZZ_PR_TIME_SECONDS: 30/);
  assert.match(fuzzParsers, /shared-key: ubuntu-fuzz-pr-smoke/);
  assert.match(fuzzParsers, /cargo \+nightly fuzz build --dev/);
  for (const target of ["sql_parser", "migration_parser", "conn_string_parser", "query_with_params"]) {
    assert.match(fuzzParsers, new RegExp(`for target in[\\s\\S]*${target}`));
  }
  assert.match(
    fuzzParsers,
    /cargo \+nightly fuzz run --dev "\$target" -- -max_total_time="\$\{FUZZ_PR_TIME_SECONDS\}" -rss_limit_mb=4096 -malloc_limit_mb=2048/,
  );
});

test("local fuzzing seeds and bounds all parser targets", () => {
  const checks = read("scripts/local-checks.mk");
  assert.match(checks, /FUZZ_SECONDS \?= 2700/);
  assert.match(checks, /python3 scripts\/seed-parser-fuzz-corpus.py/);
  assert.match(checks, /for target in sql_parser migration_parser conn_string_parser query_with_params/);
  assert.match(checks, /cargo \+nightly fuzz run "\$\$target" -- -max_total_time="\$\(FUZZ_SECONDS\)"/);
  assert.match(checks, /-rss_limit_mb=4096 -malloc_limit_mb=2048/);
});

test("vendored asset-fetcher copies match the source package byte for byte", () => {
  // `packages/internal-asset-fetcher` is workspace-private, so each
  // publishable package carries its own copy. Nothing enforced that they
  // stayed in sync, and this is the code that downloads a binary which
  // postinstall then executes — a copy missing a hardening change is a copy
  // that installs an unverified binary. Compare rather than trust.
  const sourceDir = "packages/internal-asset-fetcher/src";
  const vendored = [
    "drivers/js/src/internal/asset-fetcher",
    "packages/mcp/src/internal/asset-fetcher",
  ];
  const files = ["index.js", "download.js", "checksum.js", "asset-name.js"];

  for (const dir of vendored) {
    for (const file of files) {
      const vendoredPath = path.join(repoRoot, dir, file);
      if (!fs.existsSync(vendoredPath)) continue;
      assert.deepEqual(
        fs.readFileSync(vendoredPath),
        fs.readFileSync(path.join(repoRoot, sourceDir, file)),
        `${dir}/${file} has drifted from ${sourceDir}/${file}`,
      );
    }
  }
});


test("the Helm chart's appVersion is synced, not hand-maintained", () => {
  // `appVersion` is the image tag `helm install` pulls. It was absent from
  // sync-version.js and had drifted to 0.1.2 — a tag that does not exist on
  // ghcr — so a fresh install pulled a missing image or silently fell back to
  // `latest`. Bumping it once only resets the clock; being a sync target is
  // what stops it drifting again.
  const sync = read("scripts/sync-version.js");
  assert.match(sync, /charts\/reddb\/Chart\.yaml/, "the chart must be a sync target");
  assert.match(sync, /type: 'helm-chart'/, "the chart needs its own target type");
  assert.match(sync, /\^appVersion: "/, "the helm-chart type must rewrite appVersion");

  const chart = read("charts/reddb/Chart.yaml");
  const workspace = read("Cargo.toml");
  const appVersion = chart.match(/^appVersion: "(.+?)"/m)?.[1];
  const version = workspace.match(/^version = "(.+?)"/m)?.[1];
  assert.ok(appVersion, "Chart.yaml must declare appVersion");
  assert.equal(
    appVersion,
    version,
    "Chart.yaml appVersion must match the workspace version, or helm pulls a tag that was never published",
  );
});

test("wait-for-npm-package tolerates npm CDN propagation lag and isolates per-attempt cache", () => {
  const script = read("scripts/wait-for-npm-package.sh");
  const workflow = read(".github/workflows/release.yml");
  const verifyJob = workflowJob(workflow, "verify-published-sdk");

  // Regression guard for v1.55.0 release run 48960562965 where npm CDN took
  // slightly over 2 minutes to propagate freshly published packages and the
  // old 12x10s (110s) budget timed out on client-bun and verify-published-sdk.
  const defaultAttempts = Number(script.match(/WAIT_NPM_MAX_ATTEMPTS:-(\d+)/)?.[1] ?? "0");
  assert.ok(
    defaultAttempts >= 30,
    `wait-for-npm-package.sh must allow >= 30 attempts (~5+ min) for npm CDN propagation, got ${defaultAttempts}`,
  );
  assert.match(script, /--cache "\$attempt_cache"/, "each poll must use an isolated cache dir");
  assert.match(verifyJob, /timeout-minutes:\s*12/, "verify-published-sdk needs headroom for CDN propagation");
  assert.match(verifyJob, /SECONDS >= 600/, "metadata and tarball retries must fit the verification job");

  // Behavioral test: execute the script with a fake `npm` binary in PATH.
  // Skip only if bash is unavailable on the host.
  const bashCheck = spawnSync("bash", ["--version"], { encoding: "utf8" });
  if (bashCheck.status !== 0) {
    return;
  }
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "wait-npm-test-"));
  try {
    const fakeBin = path.join(tmpDir, "bin");
    fs.mkdirSync(fakeBin, { recursive: true });
    const counterFile = path.join(tmpDir, "calls.txt");
    const fakeNpm = path.join(fakeBin, "npm");
    fs.writeFileSync(
      fakeNpm,
      [
        "#!/usr/bin/env bash",
        'set -euo pipefail',
        'count=0',
        'if [[ -f "$FAKE_NPM_COUNTER" ]]; then count="$(cat "$FAKE_NPM_COUNTER")"; fi',
        'count=$((count + 1))',
        'printf "%s" "$count" > "$FAKE_NPM_COUNTER"',
        'if (( count < FAKE_NPM_READY_AT )); then',
        '  exit 1',
        'fi',
        'printf "%s\\n" "$FAKE_NPM_RETURN_VERSION"',
      ].join("\n") + "\n",
      { mode: 0o755 },
    );

    const envBase = {
      ...process.env,
      PATH: `${fakeBin}${path.delimiter}${process.env.PATH ?? ""}`,
      FAKE_NPM_COUNTER: counterFile,
      WAIT_NPM_MAX_ATTEMPTS: "5",
      WAIT_NPM_SLEEP_SECS: "0",
    };

    // Case 1: package appears on attempt 3 -> must succeed.
    fs.rmSync(counterFile, { force: true });
    const okRes = spawnSync(
      "bash",
      [path.join(repoRoot, "scripts/wait-for-npm-package.sh"), "1.56.0", "@reddb-io/client"],
      {
        encoding: "utf8",
        env: { ...envBase, FAKE_NPM_READY_AT: "3", FAKE_NPM_RETURN_VERSION: "1.56.0" },
      },
    );
    assert.equal(okRes.status, 0, `expected wait-for-npm-package.sh to succeed on attempt 3: ${okRes.stderr}`);
    assert.equal(fs.readFileSync(counterFile, "utf8").trim(), "3");

    // Case 2: registry keeps serving stale version -> must fail cleanly after max attempts.
    fs.rmSync(counterFile, { force: true });
    const failRes = spawnSync(
      "bash",
      [path.join(repoRoot, "scripts/wait-for-npm-package.sh"), "1.56.0", "@reddb-io/client"],
      {
        encoding: "utf8",
        env: { ...envBase, FAKE_NPM_READY_AT: "1", FAKE_NPM_RETURN_VERSION: "1.55.0" },
      },
    );
    assert.equal(failRes.status, 1, "expected non-zero exit when version never matches");
    assert.match(failRes.stderr, /after 5 checks/);
    assert.equal(fs.readFileSync(counterFile, "utf8").trim(), "5");
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
