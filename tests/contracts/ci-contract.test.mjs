import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";
const repoRoot = path.resolve(import.meta.dirname, "../..");
const read = (rel) => fs.readFileSync(path.join(repoRoot, rel), "utf8").replace(/\r\n/g, "\n");
const MANIFEST = ".github/required-status-checks.json";
const CI = ".github/workflows/ci.yml";
const TESTS = ".github/workflows/tests.yml";
function jobNames(yaml) {
  return [...yaml.matchAll(/^ {4}name: (.+)$/gm)].map((m) => m[1].trim());
}
function jobBlocks(yaml) {
  const jobs = yaml.slice(yaml.indexOf("\njobs:\n") + "\njobs:\n".length);
  const starts = [...jobs.matchAll(/^ {2}([a-zA-Z0-9_-]+):$/gm)];
  return new Map(starts.map((match, index) => {
    const end = starts[index + 1]?.index ?? jobs.length;
    return [match[1], jobs.slice(match.index, end)];
  }));
}
const manifest = JSON.parse(read(MANIFEST));
const required = manifest.required_contexts;
test("manifest is a well-formed, unique, non-empty list of context strings", () => {
  assert.ok(Array.isArray(required) && required.length > 0);
  for (const ctx of required) {
    assert.equal(typeof ctx, "string");
    assert.ok(ctx.length > 0);
  }
  assert.equal(new Set(required).size, required.length, "duplicate contexts in manifest");
});
test("the nightly CI manifest covers all 24 expected contexts", () => {
  assert.equal(required.length, 24);
});
test("every required context is actually produced by ci.yml (manifest reflects reality)", () => {
  const ci = read(CI);
  const ciNames = jobNames(ci);
  const featureLabels = ["no-default", "otel", "backend-s3", "backend-turso", "backend-d1", "all-features"];
  for (const ctx of required) {
    const fm = ctx.match(/^Feature Matrix \((.+)\)$/);
    if (fm) {
      assert.ok(ciNames.includes("Feature Matrix (${{ matrix.features.label }})"),
        "ci.yml lost the Feature Matrix job");
      assert.ok(featureLabels.includes(fm[1]), `unknown Feature Matrix label: ${fm[1]}`);
      assert.match(ci, new RegExp(`label: ${fm[1]}\\b`),
        `ci.yml feature-matrix is missing label: ${fm[1]}`);
      continue;
    }
    assert.ok(ciNames.includes(ctx), `ci.yml no longer produces required context: ${ctx}`);
  }
});
test("core CI runs nightly or on request, never on the PR or release path", () => {
  const ciTriggers = read(CI).match(/^on:\n([\s\S]*?)(?=^[^\s#])/m)?.[1];
  assert.ok(ciTriggers, `${CI} must define triggers`);
  assert.match(ciTriggers, /^  workflow_dispatch:/m);
  assert.match(ciTriggers, /^  schedule:\n    - cron: '23 5 \* \* \*'$/m);
  assert.doesNotMatch(ciTriggers, /^  (merge_group|push|pull_request|workflow_run):/m);
  const quick = read(".github/workflows/quick-checks.yml");
  for (const event of ["pull_request", "push", "merge_group"]) {
    assert.match(quick, new RegExp(`^  ${event}:`, "m"));
  }
});
test("a pull request runs the tests of the night and has one check for them", () => {
  const jobs = jobBlocks(read(".github/workflows/quick-checks.yml"));
  assert.match(jobs.get("test-suite"), /^ {4}uses: \.\/\.github\/workflows\/tests\.yml$/m);
  const check = jobs.get("tests");
  assert.match(check, /pull_request\.draft && 'Tests \(when ready\)'\n/);
  assert.match(check, /!inputs\.tests && github\.ref_name != 'changeset-release\/main' && 'Tests \(not run\)'\n {6}\|\| 'Tests' \}\}$/m);
  assert.match(check, /^ {4}if: always\(\)$/m);
  assert.match(check, /needs\.quick-checks\.outputs\.tests/);
});
test("the nightly report waits for every job of the night", () => {
  const jobs = jobBlocks(read(CI));
  const waits = jobs.get("nightly-report").match(/^    needs: \[(.+)\]$/m)[1].split(", ");
  for (const [id, block] of jobs) {
    const condition = block.match(/^    if: (.+)$/m)?.[1] ?? "";
    const other = id === "nightly-report" || id === "server-libc"
      || /inputs\.component == '(browser|drivers|images|release-behaviour)'/.test(condition)
      || (condition.includes("full_ci") && !condition.includes("'schedule'"));
    assert.equal(waits.includes(id), !other, id);
  }
});
test("platform selection precedes the suite", () => {
  const ci = read(CI);
  const jobs = jobBlocks(ci);
  const platforms = jobs.get("platforms");
  assert.ok(platforms.includes("inputs.preview_platforms || github.event_name == 'schedule' || (!inputs.server_libc && inputs.component == 'none')"));
  assert.match(platforms, /^    timeout-minutes: 3$/m);
  assert.match(platforms, /^    permissions: \{\}$/m);
  assert.doesNotMatch(platforms, /actions\/checkout/);
  const gate = jobs.get("gate");
  assert.match(gate, /needs:\n\s+- platforms/);
  assert.match(gate, /run_heavy: \$\{\{ steps\.classify\.outputs\.run_heavy \}\}/);
  assert.match(gate, /echo "run_heavy=true" >> "\$GITHUB_OUTPUT"/);
  assert.doesNotMatch(gate, /actions\/checkout|merge_group|pull_request/);
});
test("CI jobs require the suite gate or an explicit standalone selection", () => {
  const jobs = jobBlocks(read(CI));
  assert.match(jobs.get("server-libc"), /^    if: inputs\.server_libc && !inputs\.preview_platforms$/m);
  jobs.delete("server-libc");
  for (const component of ["browser", "drivers", "images", "release-behaviour"]) {
    const id = "standalone-" + component;
    const condition = "if: inputs.component == '" + component + "' && !inputs.server_libc && !inputs.preview_platforms";
    assert.ok(jobs.get(id).includes(condition), id);
    jobs.delete(id);
  }
  assert.match(jobs.get("nightly-report"), /^    if: \$\{\{ always\(\) && github\.event_name == 'schedule' \}\}$/m);
  jobs.delete("nightly-report");
  jobs.delete("gate");
  jobs.delete("platforms");
  assert.match(jobs.get("nano"), /!inputs\.preview_platforms && \(inputs\.nano_only \|\| inputs\.full_ci\)/);
  jobs.delete("nano");
  assert.ok(jobs.size > 0);
  for (const [jobId, block] of jobs) {
    assert.ok(block.includes("needs.gate.outputs.run_heavy == 'true'"),
      `${jobId} is not guarded by the suite gate`);
  }
});
test("Test Suite keeps integration shards hosted and reports one failure-propagating required context", () => {
  const jobs = jobBlocks(read(CI));
  const suite = jobBlocks(read(TESTS));
  const build = suite.get("build-unit");
  const aggregate = jobs.get("tests");
  assert.match(jobs.get("test-shards"), /^ {4}uses: \.\/\.github\/workflows\/tests\.yml$/m);
  assert.match(build, /cargo nextest archive --workspace --lib --bins --locked --profile ci/);
  const shards = suite.get("shards");
  assert.match(shards, /cargo build --locked --bin red_client .* --no-default-features/);
  assert.match(shards, /integration_shard\.py "\$SHARD" 4/);
  assert.match(shards, /save-if: .*matrix\.part == 1/);
  assert.doesNotMatch(shards, /download-artifact|nextest archive/);
  assert.match(suite.get("units"), /SHARD: unit-\$\{\{ matrix\.part \}\}/);
  assert.match(suite.get("shards"), /SHARD: \$\{\{ matrix\.part \}\}/);
  const report = suite.get("report");
  assert.match(report, /test_suite_report\.py test-results unit-1 unit-2 unit-3 unit-4 unit-5 unit-6 1 2 3 4$/m);
  for (const job of ["units", "shards", "extra"]) {
    assert.ok(report.includes("needs." + job + ".result"));
  }
  const extra = suite.get("extra");
  assert.match(extra, /cargo test --workspace --locked --doc/);
  assert.match(extra, /cargo test --locked --test grouped_general_multimodel integration_persistent_multimodel -- --ignored/);
  assert.ok(aggregate, "ci.yml must preserve a Test Suite aggregate job");
  assert.match(aggregate, /^ {4}name: Test Suite$/m);
  assert.match(aggregate, /^ {4}runs-on: \*nightly$/m);
  assert.match(aggregate, /needs:\n\s+- gate\n\s+- test-shards\n\s+- client-size-budget\n\s+- platforms/);
  assert.match(aggregate, /always\(\).*needs\.gate\.outputs\.run_heavy == 'true'/);
  assert.match(aggregate, /needs\.test-shards\.result.*success/,
    "the required Test Suite context must fail when any shard fails");
  assert.match(aggregate, /needs\.client-size-budget\.result.*success/,
    "the required Test Suite context must fail when the client-size gate fails");
  const clientSize = jobs.get("client-size-budget");
  assert.ok(clientSize, "the release-size build must have a separate runner");
  assert.match(clientSize, /run: \.\/scripts\/ci\/check-red-client-size\.sh/);
  assert.doesNotMatch(read(TESTS), /check-red-client-size\.sh/,
    "release artifacts must not fill the integration runner's disk");
  const cacheKey = (block) => block.match(/shared-key: (.+)/)?.[1];
  assert.ok(cacheKey(clientSize));
  assert.ok(cacheKey(build));
  assert.equal(cacheKey(shards), cacheKey(build));
  assert.notEqual(cacheKey(clientSize), cacheKey(build),
    "test shards must not restore a cache containing the release-size build");
});
test("Bun lanes install the linked workspace client before running tests", () => {
  const jobs = jobBlocks(read(CI));
  for (const jobId of ["driver-wire-conformance", "driver-runnable-examples"]) {
    const block = jobs.get(jobId);
    assert.ok(block, `ci.yml must define ${jobId}`);
    const setupNode = block.indexOf("uses: actions/setup-node@");
    const install = block.indexOf("name: Install Bun workspace dependencies");
    const setupBun = block.indexOf("uses: oven-sh/setup-bun@");
    const bunTests = block.indexOf("name: Bun ");
    assert.ok(setupNode >= 0 && setupNode < install, `${jobId} must set up Node before pnpm`);
    assert.ok(install < setupBun && setupBun < bunTests,
      `${jobId} must install the workspace before running Bun tests`);
    assert.match(block,
      /pnpm install --frozen-lockfile --ignore-scripts --filter @reddb-io\/client-bun\.\.\./);
  }
});
test("a failed test does not hide the checks after it", () => {
  const jobs = jobBlocks(read(CI));
  const stepsOf = (block) => block.split(/^ {6}- /m).slice(1);
  const steps = (id) => stepsOf(jobs.get(id));
  const always = (step) => /^ {8}if: \$\{\{ !cancelled\(\)/m.test(step);
  const extra = stepsOf(jobBlocks(read(TESTS)).get("extra"));
  for (const name of ["Qualify bounded MCU flash profiles", "Doctests", "Run persistent multimodel layer"]) {
    const step = extra.find((text) => text.startsWith("name: " + name));
    assert.ok(step, `the additional checks lost the step ${name}`);
    assert.ok(always(step), `${name} is skipped when a test before it fails`);
  }
  for (const [id, first] of [
    ["driver-param-conformance", "JS RedWire parameter fixtures"],
    ["driver-runnable-examples", "Bun SDK and actual RedWire client regressions"],
  ]) {
    const all = steps(id);
    const start = all.findIndex((text) => text.startsWith("name: " + first));
    assert.ok(start >= 0, `${id} lost the step ${first}`);
    for (const step of all.slice(start)) {
      assert.ok(always(step), `${id} skips "${step.split("\n")[0]}" when a step before it fails`);
    }
  }
  for (const id of ["chaos", "chaos-floci"]) {
    assert.match(jobs.get(id), /^ {4}if: \$\{\{ !cancelled\(\) && /m,
      `${id} is skipped when a test in the suite fails`);
  }
});
test("curated modules exist and test files have one harness owner", () => {
  const manifest = fs.readFileSync(path.join(repoRoot, "Cargo.toml"), "utf8");
  const targets = new Map([...manifest.matchAll(/\[\[test\]\]\s*name\s*=\s*"([^"]+)"\s*path\s*=\s*"([^"]+)"/g)]
    .map((hit) => [hit[1], path.join(repoRoot, hit[2])]));
  const owners = new Map();
  const modules = new Map();
  const visit = (file, owner, seen) => {
    if (seen.has(file)) return;
    seen.add(file);
    const source = fs.readFileSync(file, "utf8");
    if (/#\[(?:tokio::)?test(?:\s*\(|\s*\])/.test(source)) {
      const previous = owners.get(file);
      assert(!previous || previous === owner, `${file} included by ${previous} and ${owner}`);
      owners.set(file, owner);
    }
    for (const hit of source.matchAll(/#\[path\s*=\s*"([^"]+)"\]\s*mod\s+(\w+);/g)) {
      const child = path.resolve(path.dirname(file), hit[1]);
      modules.get(owner).add(hit[2]);
      visit(child, owner, seen);
    }
  };
  for (const [owner, file] of targets) {
    modules.set(owner, new Set());
    visit(file, owner, new Set());
  }
  const pending = [path.join(repoRoot, "tests")];
  while (pending.length > 0) {
    const entry = pending.pop();
    for (const dirent of fs.readdirSync(entry, { withFileTypes: true })) {
      const file = path.join(entry, dirent.name);
      if (dirent.isDirectory()) {
        // The primitive compatibility tests have their own Cargo workspace and targets.
        if (file !== path.join(repoRoot, "tests/primitive_compat")) pending.push(file);
      } else if (file.endsWith(".rs")) {
        const source = fs.readFileSync(file, "utf8");
        if (/#\[(?:tokio::)?test(?:\s*\(|\s*\])/.test(source)) {
          assert(owners.has(file), `${file} is not included by a declared test harness`);
        }
      }
    }
  }
  const runner = fs.readFileSync(path.join(repoRoot, "scripts/test-fast.sh"), "utf8");
  const curated = runner.match(/FAST_TESTS=\(([\s\S]*?)\)/)[1]
    .replace(/#[^\n]*/g, "")
    .trim()
    .split(/\s+/);
  for (const entry of curated) {
    const [target, module] = entry.split(":");
    assert(targets.has(target), `unknown target ${target}`);
    assert(modules.get(target).has(module), `missing ${module} in ${target}`);
  }
  const external = read("scripts/test-environment.sh").match(
    /--test (\w+) integration_external_env:: -- --ignored\b/,
  );
  assert(external, "test-env must select the ignored external environment suite");
  assert(modules.get(external[1])?.has("integration_external_env"),
    `missing integration_external_env in ${external[1]}`);
});
test("AGENTS.md and tests/README.md stay aligned with workspace crates and grouped harnesses", () => {
  const manifest = read("Cargo.toml");
  const serverManifest = read("crates/reddb-server/Cargo.toml");
  const agents = read("AGENTS.md");
  const serverAgents = read("crates/reddb-server/AGENTS.md");
  const testGuide = read("tests/README.md");
  const membersBlock = manifest.match(/\[workspace\]\s*members\s*=\s*\[([\s\S]*?)\]/)?.[1];
  assert.ok(membersBlock, "Cargo.toml must declare [workspace] members");
  const members = [...membersBlock.matchAll(/"(crates\/[^"]+)"/g)].map((m) => m[1]);
  assert.ok(members.length > 0, "workspace must have crate members");
  for (const member of members) {
    assert.ok(agents.includes(`\`${member}\``),
      `AGENTS.md must document workspace crate ${member}`);
  }
  const groupedTargets = [...manifest.matchAll(/\[\[test\]\]\s*name\s*=\s*"(grouped_[^"]+)"/g)]
    .map((m) => m[1]);
  assert.ok(groupedTargets.length > 0, "Cargo.toml must declare grouped_* test targets");
  for (const target of groupedTargets) {
    assert.ok(testGuide.includes(`\`${target}\``),
      `tests/README.md must list grouped test target ${target}`);
  }
  const serverTargets = [...serverManifest.matchAll(/\[\[test\]\]\s*name\s*=\s*"(server_[^"]+)"/g)]
    .map((m) => m[1]);
  assert.ok(serverTargets.length > 0, "crates/reddb-server/Cargo.toml must declare server_* test targets");
  for (const target of serverTargets) {
    assert.ok(testGuide.includes(`\`${target}\``),
      `tests/README.md must list server test target ${target}`);
    assert.ok(serverAgents.includes(`\`${target}\``),
      `crates/reddb-server/AGENTS.md must list server test target ${target}`);
  }
});
test("reddb-server test files have one declared harness owner", () => {
  const crateDir = path.join(repoRoot, "crates/reddb-server");
  const manifest = read("crates/reddb-server/Cargo.toml");
  assert.match(manifest, /^autotests\s*=\s*false$/m,
    "crates/reddb-server/Cargo.toml must set autotests = false");
  const targets = new Map([...manifest.matchAll(/\[\[test\]\]\s*name\s*=\s*"([^"]+)"\s*path\s*=\s*"([^"]+)"/g)]
    .map((hit) => [hit[1], path.join(crateDir, hit[2])]));
  assert.ok(targets.size > 0);
  const owners = new Map();
  const visit = (file, owner, seen) => {
    if (seen.has(file) || !fs.existsSync(file)) return;
    seen.add(file);
    const source = fs.readFileSync(file, "utf8");
    if (/#\[(?:tokio::)?test(?:\s*\(|\s*\])/.test(source)
      && file.startsWith(path.join(crateDir, "tests"))
      && !file.startsWith(path.join(crateDir, "tests/support"))) {
      const previous = owners.get(file);
      assert(!previous || previous === owner, `${file} included by ${previous} and ${owner}`);
      owners.set(file, owner);
    }
    for (const hit of source.matchAll(/#\[path\s*=\s*"([^"]+)"\]\s*(?:pub\s+)?mod\s+(\w+);/g)) {
      const child = path.resolve(path.dirname(file), hit[1]);
      visit(child, owner, seen);
    }
  };
  for (const [owner, file] of targets) {
    visit(file, owner, new Set());
  }
  const pending = [path.join(crateDir, "tests")];
  while (pending.length > 0) {
    const entry = pending.pop();
    for (const dirent of fs.readdirSync(entry, { withFileTypes: true })) {
      const file = path.join(entry, dirent.name);
      if (dirent.isDirectory()) {
        if (file !== path.join(crateDir, "tests/support")) pending.push(file);
      } else if (file.endsWith(".rs")) {
        const source = fs.readFileSync(file, "utf8");
        if (/#\[(?:tokio::)?test(?:\s*\(|\s*\])/.test(source)) {
          assert(owners.has(file), `${file} is not included by a declared reddb-server test harness`);
        }
      }
    }
  }
});
