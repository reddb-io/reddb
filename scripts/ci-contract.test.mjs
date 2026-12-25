// Keep the on-demand CI context names aligned with ADR 0059.
// Core CI runs nightly. The full cross-platform suite remains manual.

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";

const repoRoot = path.resolve(import.meta.dirname, "..");
const read = (rel) => fs.readFileSync(path.join(repoRoot, rel), "utf8").replace(/\r\n/g, "\n");

const MANIFEST = ".github/required-status-checks.json";
const CI = ".github/workflows/ci.yml";
const TESTS = ".github/workflows/tests.yml";

// Job-level `name:` lines are indented exactly four spaces (jobs: 0, job-key: 2,
// name: 4). Step names sit deeper (>=6) and the workflow name at 0, so this
// regex isolates job display names == status-check contexts.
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

test("manifest matches the 25 required contexts recorded in ADR 0059", () => {
  // ADR 0059 fixes the gate at 25 contexts. Locking the count makes any silent
  // expansion/contraction of the manifest a test failure, not a surprise.
  assert.equal(required.length, 25);
});

test("every required context is actually produced by ci.yml (manifest reflects reality)", () => {
  const ci = read(CI);
  const ciNames = jobNames(ci);
  const featureLabels = ["no-default", "otel", "backend-s3", "backend-turso", "backend-d1", "all-features"];

  for (const ctx of required) {
    const fm = ctx.match(/^Feature Matrix \((.+)\)$/);
    if (fm) {
      // ci.yml renders this context via the matrix template
      // `Feature Matrix (${{ matrix.features.label }})`.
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
  // A draft reports another name. Its check would count as passed for the same
  // commit once the draft is ready, before the tests have run.
  assert.match(check, /pull_request\.draft && 'Tests \(when ready\)'\n/);
  // Neither may a manual run without the tests count for a pull request.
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
      || /inputs\.component == '(browser|drivers|images)'/.test(condition)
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
  for (const component of ["browser", "drivers", "images"]) {
    const id = "standalone-" + component;
    const condition = "if: inputs.component == '" + component + "' && !inputs.server_libc && !inputs.preview_platforms";
    assert.ok(jobs.get(id).includes(condition), id);
    jobs.delete(id);
  }
  // The nightly run has the speed comparison as well.
  assert.ok(jobs.get("standalone-speed").includes(
    "if: (github.event_name == 'schedule' || inputs.component == 'speed') && !inputs.server_libc && !inputs.preview_platforms"));
  jobs.delete("standalone-speed");
  // It has to speak up when the gate itself is red.
  assert.match(jobs.get("nightly-report"), /^    if: \$\{\{ always\(\) && github\.event_name == 'schedule' \}\}$/m);
  jobs.delete("nightly-report");
  jobs.delete("gate");
  jobs.delete("platforms");
  // Nano can run independently of the full suite via the nano_only input.
  assert.match(jobs.get("nano"), /!inputs\.preview_platforms && \(inputs\.nano_only \|\| inputs\.full_ci\)/);
  jobs.delete("nano");
  assert.ok(jobs.size > 0);
  for (const [jobId, block] of jobs) {
    assert.ok(block.includes("needs.gate.outputs.run_heavy == 'true'"),
      `${jobId} is not guarded by the suite gate`);
  }
});

test("Test Suite shards on free runners and reports one failure-propagating required context", () => {
  const jobs = jobBlocks(read(CI));
  const shards = jobBlocks(read(TESTS)).get("shards");
  const aggregate = jobs.get("tests");

  assert.match(jobs.get("test-shards"), /^ {4}uses: \.\/\.github\/workflows\/tests\.yml$/m);
  assert.ok(shards, "tests.yml must define the matrix job");
  assert.ok(shards.includes(
    "name: ${{ startsWith(matrix.shard, 'unit') && matrix.shard || format('shard ({0}/4)', matrix.shard) }}",
  ));
  assert.match(shards, /^ {4}runs-on: ubuntu-24\.04$/m,
    "test shards must use free GitHub-hosted public runners");
  assert.match(shards, /shard: \[unit-1, unit-2, unit-3, 1, 2, 3, 4\]/);
  assert.match(shards, /name: Run non-integration test layer\n\s+if: startsWith\(matrix\.shard, 'unit'\)/);
  assert.match(shards, /--partition "count:\$\{SHARD#unit-\}\/3"/);
  assert.match(read(TESTS), /test_suite_report\.py test-results unit-1 unit-2 unit-3 1 2 3 4$/m);
  assert.match(shards, /name: Run integration-test shard\n\s+if: \$\{\{ !startsWith\(matrix\.shard, 'unit'\) \}\}/);
  assert.match(shards, /scripts\/nextest-e2e-shard\.sh "\$\{\{ matrix\.shard \}\}" 4/);

  assert.ok(aggregate, "ci.yml must preserve a Test Suite aggregate job");
  assert.match(aggregate, /^ {4}name: Test Suite$/m);
  assert.match(aggregate, /^ {4}runs-on: ubuntu-latest$/m,
    "the required-context aggregate must use a free GitHub-hosted public runner");
  assert.match(aggregate, /needs:\n\s+- gate\n\s+- test-shards\n\s+- client-size-budget\n\s+- platforms/);
  assert.match(aggregate, /always\(\).*needs\.gate\.outputs\.run_heavy == 'true'/);
  assert.match(aggregate, /needs\.test-shards\.result.*success/,
    "the required Test Suite context must fail when any shard fails");
  assert.match(aggregate, /needs\.client-size-budget\.result.*success/,
    "the required Test Suite context must fail when the client-size gate fails");

  const clientSize = jobs.get("client-size-budget");
  assert.ok(clientSize, "the release-size build must have a separate runner");
  assert.match(clientSize, /run: \.\/scripts\/check-red-client-size\.sh/);
  assert.doesNotMatch(shards, /check-red-client-size\.sh/,
    "release artifacts must not fill the integration runner's disk");
  const cacheKey = (block) => block.match(/shared-key: (.+)/)?.[1];
  assert.ok(cacheKey(clientSize));
  assert.ok(cacheKey(shards));
  assert.notEqual(cacheKey(clientSize), cacheKey(shards),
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

  const shards = stepsOf(jobBlocks(read(TESTS)).get("shards"));
  for (const name of ["Qualify bounded MCU flash profiles", "Doctests", "Run persistent multimodel layer"]) {
    const step = shards.find((text) => text.startsWith("name: " + name));
    assert.ok(step, `the test shards lost the step ${name}`);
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
