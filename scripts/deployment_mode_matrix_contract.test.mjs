import assert from "node:assert/strict";
import fs from "node:fs";
import { spawnSync } from "node:child_process";
import test from "node:test";

const read = (file) => fs.readFileSync(file, "utf8");

test("deployment-mode matrix is structurally valid and evidence-backed", () => {
  const result = spawnSync(process.execPath, ["scripts/verify-deployment-mode-matrix.mjs"], {
    encoding: "utf8",
  });
  assert.equal(result.status, 0, `${result.stdout}\n${result.stderr}`);
  assert.match(result.stdout, /every official facade accounts for all four modes/);
});

test("every official language facade has an executable PoC", () => {
  const result = spawnSync(process.execPath, ["scripts/verify-driver-pocs.mjs"], {
    encoding: "utf8",
  });
  assert.equal(result.status, 0, `${result.stdout}\n${result.stderr}`);
  assert.match(result.stdout, /11 official language facades/);
});

test("embedded evidence belongs to the correct facade", () => {
  const matrix = JSON.parse(read("docs/legacy/conformance/deployment-mode-matrix.json"));
  const nativeAbiDrivers = new Map([
    ["go", "drivers/go/embedded_test.go"],
    ["dotnet", "drivers/dotnet/tests/Reddb.Tests/EmbeddedTests.cs"],
    ["java", "drivers/java/src/test/java/dev/reddb/EmbeddedTest.java"],
    ["kotlin", "drivers/kotlin/src/test/kotlin/dev/reddb/EmbeddedTest.kt"],
    ["php", "drivers/php/tests/EmbeddedTest.php"],
    ["dart", "drivers/dart/test/embedded_test.dart"],
  ]);
  const zig = matrix.drivers.find((driver) => driver.id === "zig");
  for (const [id, evidence] of nativeAbiDrivers) {
    const driver = matrix.drivers.find((candidate) => candidate.id === id);
    assert.equal(driver.modes.embedded.status, "qualified", id);
    assert.deepEqual(driver.modes.embedded.tests, [evidence], id);
  }
  assert.equal(zig.modes.embedded.status, "qualified");
  assert.deepEqual(zig.modes.embedded.tests, ["drivers/zig/tests/embedded_test.zig"]);
});

test("CI and release both enforce the four-mode contract", () => {
  const ci = read(".github/workflows/ci.yml");
  const release = read(".github/workflows/release.yml");
  assert.match(ci, /node scripts\/verify-deployment-mode-matrix\.mjs/);
  assert.match(release, /node scripts\/verify-deployment-mode-matrix\.mjs/);
  assert.match(ci, /test\/native-engine\.e2e\.test\.mjs/);
  assert.match(ci, /tests\/test_smoke\.py/);
  assert.match(ci, /cargo test --locked -p reddb-io-ffi/);
  const native = read(".github/actions/test-native-drivers/action.yml");
  assert.match(ci, /uses: \.\/\.github\/actions\/test-native-drivers/);
  assert.match(release, /uses: \.\/\.github\/actions\/driver-release-tests/);
  assert.match(native, /Go embedded single-file journey[\s\S]*TestEmbeddedNativeABI/);
  assert.match(native, /\.NET embedded single-file journey[\s\S]*EmbeddedTests/);
  assert.match(native, /Java embedded single-file journey[\s\S]*dev\.reddb\.EmbeddedTest/);
  assert.match(native, /Kotlin embedded single-file journey[\s\S]*dev\.reddb\.EmbeddedTest/);
  assert.match(native, /Dart embedded single-file journey[\s\S]*embedded_test\.dart/);
  assert.match(native, /PHP embedded single-file journey[\s\S]*EmbeddedTest/);
  assert.match(native, /C\+\+ embedded single-file journey[\s\S]*embedded_test/);
  assert.match(native, /Zig connection routing contract[\s\S]*connect-contract/);
  assert.match(native, /Zig embedded single-file journey[\s\S]*embedded-test/);
  assert.match(release, /Package shared embedded ABI[\s\S]*reddb_abi_version/);
});

test("only the release workflow can tolerate the Java embedded smoke failing", () => {
  const ci = read(".github/workflows/ci.yml");
  const drivers = read(".github/actions/driver-release-tests/action.yml");
  const native = read(".github/actions/test-native-drivers/action.yml");
  assert.doesNotMatch(ci, /java-optional:/);
  assert.match(drivers, /uses: \.\/\.github\/actions\/test-native-drivers\s+(?:if: .+\s+)?with:\s+java-optional: 'true'/);
  assert.match(native, /java-optional:\s+description: .+\s+default: 'false'/);
  const java = native.split("- name: Java embedded single-file journey")[1].split("- name:")[0];
  assert.match(java, /continue-on-error: \$\{\{ inputs\.java-optional == 'true' \}\}/);
  assert.match(java, /gradlew .*\btest --tests dev\.reddb\.EmbeddedTest/);
  assert.equal(native.match(/continue-on-error:/g)?.length, 1);
  assert.match(native, /steps\.java\.outcome == 'failure'[\s\S]*::warning::/);
});

test("the contract points at the shared native ABI", () => {
  const adr = read(".red/adr/0081-four-deployment-mode-driver-contract.md");
  const header = read("crates/reddb-ffi/include/reddb.h");
  const drivers = read("docs/legacy/clients/drivers.md");
  assert.match(adr, /serverless[\s\S]*embedded[\s\S]*server with read replicas[\s\S]*cluster/);
  assert.match(adr, /canonical durable database artifact is one `\.rdb` file/);
  assert.match(header, /reddb_open\(/);
  assert.match(header, /#define REDDB_ABI_VERSION 1u/);
  assert.match(header, /reddb_call\(/);
  assert.match(header, /reddb_invoke\(/);
  assert.match(header, /reddb_close\(/);
  assert.match(drivers, /deployment-mode-matrix\.json/);
});
