"""Exercise the workflow cost boundary and the real release plan/conditions."""
from contextlib import chdir
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / ".github/scripts"))
import stage_nano
from integration_shard import shard_targets
from stage_nano import stage

RELEASE = yaml.safe_load((ROOT / '.github/workflows/release.yml').read_text())

class RunnerPolicy(unittest.TestCase):
    def test_release_builds_only_save_rust_caches_on_main(self):
        for job in ('build', 'build-static', 'build-addon', 'verify-cargo-packages'):
            with self.subTest(job=job):
                cache, = (step for step in RELEASE['jobs'][job]['steps']
                          if step.get('uses', '').startswith('Swatinem/rust-cache@'))
                self.assertEqual(cache['with'].get('save-if'), "${{ github.ref == 'refs/heads/main' }}")
                self.assertNotIn('github.ref', cache.get('if', ''))

    def test_pr_compilers_read_shared_cache_without_writing_private_copies(self):
        suite = yaml.safe_load((ROOT / '.github/workflows/tests.yml').read_text())
        mode = suite['env'].get('SCCACHE_GHA_RW_MODE')
        self.assertEqual(mode, "${{ github.event_name == 'pull_request' && 'READ_ONLY' || 'READ_WRITE' }}")
        for key in ('build-unit', 'shards', 'extra'):
            env = suite['jobs'][key]['env']
            self.assertEqual(env['SCCACHE_GHA_ENABLED'], 'true')
            self.assertEqual(env['RUSTC_WRAPPER'], 'sccache')
            self.assertNotIn('SCCACHE_GHA_RW_MODE', env)

    def test_nightly_clippy_precedes_native_and_feature_tests(self):
        ci = yaml.safe_load((ROOT / '.github/workflows/ci.yml').read_text())
        steps = ci['jobs']['quality']['steps']
        commands = [step.get('run', '') for step in steps]
        lint = 'cargo clippy --locked --all -- -D warnings'
        self.assertEqual(commands.count(lint), 1)
        first_test = next(i for i, command in enumerate(commands) if 'cargo test ' in command)
        self.assertLess(commands.index(lint), first_test)

    def check_workflow(self, workflow, name='fixture.yml'):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workflows = root / '.github/workflows'
            workflows.mkdir(parents=True)
            (workflows / name).write_text(yaml.safe_dump(workflow))
            return subprocess.run([sys.executable, str(ROOT / '.github/scripts/quick-check.py')],
                                  cwd=root, text=True, capture_output=True)

    def test_only_core_ci_can_run_nightly(self):
        workflow = {'on': {'schedule': [{'cron': '23 5 * * *'}]},
                    'jobs': {'build': {'runs-on': 'ubuntu-latest'}}}
        self.assertEqual(self.check_workflow(workflow, 'ci.yml').returncode, 0)
        self.assertNotEqual(self.check_workflow(workflow, 'release.yml').returncode, 0)
        workflow['on']['schedule'][0]['cron'] = '* * * * *'
        self.assertNotEqual(self.check_workflow(workflow, 'ci.yml').returncode, 0)

    def test_only_the_version_workflow_follows_main(self):
        workflow = {'on': {'push': {'branches': ['main']}}, 'jobs': {'build': {'runs-on': 'ubuntu-latest'}}}
        self.assertEqual(self.check_workflow(workflow, 'changesets.yml').returncode, 0)
        self.assertNotEqual(self.check_workflow(workflow, 'release.yml').returncode, 0)
        workflow['on']['push']['branches'] = ['**']
        self.assertNotEqual(self.check_workflow(workflow, 'changesets.yml').returncode, 0)

    def test_manual_release_recovers_when_only_empty_changesets_remain(self):
        job = yaml.safe_load((ROOT / '.github/workflows/changesets.yml').read_text())['jobs']['changesets']
        steps = job['steps']
        action = next(i for i, step in enumerate(steps) if step.get('id') == 'changesets')
        publisher = steps[action]['with']['publish']
        self.assertEqual(publisher, 'bash scripts/release/changesets-tag-release.sh')
        recovery, = (step for step in steps[action + 1:] if step.get('run') == publisher)
        self.assertEqual(recovery['env']['GH_TOKEN'], "${{ github.token }}")
        script = r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const [job, step] = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
function recover(hasChangesets, pullRequestNumber, mode = 'pause', event = 'workflow_dispatch', ref = 'refs/heads/main') {
  const ctx = {github: {event_name: event, ref}, vars: {AUTOMATIC_RELEASES: mode},
               steps: {changesets: {outputs: {hasChangesets, pullRequestNumber}}}};
  return vm.runInNewContext(job, ctx) && vm.runInNewContext(step, ctx);
}
assert.equal(recover('true', ''), true);
assert.equal(recover('true', '', ''), true);
assert.equal(recover('true', '4470'), false);
assert.equal(recover('false', ''), false);
assert.equal(recover('', ''), false);
assert.equal(recover('true', '', 'on'), false);
assert.equal(recover('true', '', 'pause', 'push'), false);
assert.equal(recover('true', '', 'pause', 'workflow_dispatch', 'refs/heads/topic'), false);
"""
        subprocess.run(['node', '-e', script], input=json.dumps([job['if'], recovery['if']]), text=True, check=True)

    def test_release_behaviour_is_an_isolated_ci_component(self):
        workflows = ROOT / '.github/workflows'
        self.assertFalse((workflows / 'release-behaviour.yml').exists())
        ci = yaml.safe_load((workflows / 'ci.yml').read_text())
        inputs = ci[True]['workflow_dispatch']['inputs']
        self.assertIn('release-behaviour', inputs['component']['options'])
        self.assertEqual(inputs['component']['default'], 'none')
        for name in ('tag', 'run', 'only'):
            self.assertEqual(inputs[name]['default'], '')
        jobs = ci['jobs']
        check = jobs['standalone-release-behaviour']
        self.assertEqual(check['permissions'], {'actions': 'read', 'contents': 'read'})
        self.assertEqual(check['runs-on'], 'ubuntu-latest')
        self.assertFalse(check['steps'][0]['with']['persist-credentials'])
        script = r"""
const vm = require('node:vm');
const assert = require('node:assert/strict');
const {jobs, concurrency} = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
const evaluate = (expr, inputs, event_name) =>
  vm.runInNewContext(expr.replace(/^\$\{\{|\}\}$/g, ''), {inputs, github: {event_name}});
const selected = (inputs, event = 'workflow_dispatch') =>
  Object.keys(jobs).filter(id => !jobs[id].needs && evaluate(jobs[id].if, inputs, event));
const component = 'release-behaviour';
assert.deepEqual(selected({}, 'schedule'), ['platforms']);
assert.deepEqual(selected({component: 'none'}), ['platforms']);
assert.deepEqual(selected({component, tag: 'v1.2.3'}), ['standalone-release-behaviour']);
assert.deepEqual(selected({component, run: '123', only: 'restart'}), ['standalone-release-behaviour']);
assert.deepEqual(selected({component, preview_platforms: true}), ['platforms']);
assert.deepEqual(selected({component, server_libc: true}), ['server-libc']);
const mode = concurrency.group.match(/\$\{\{ inputs\..*?\}\}/)[0];
for (const flags of [{}, {full_ci: true}, {nano_only: true}])
  assert.equal(evaluate(mode, {component, ...flags}), component);
"""
        subprocess.run(['node', '-e', script], input=json.dumps(ci), text=True, check=True)

    def test_company_workers_only_receive_small_main_jobs(self):
        routes = {}
        for workflow in ('ci', 'tests'):
            jobs = yaml.safe_load((ROOT / f'.github/workflows/{workflow}.yml').read_text())['jobs']
            routes.update({name: job['runs-on'] for name, job in jobs.items()
                           if 'reddb-public-linux-x64' in job.get('runs-on', '')})
        self.assertEqual(set(routes), {
            'platforms', 'gate', 'serialization-lint', 'version-integrity', 'contract-matrix',
            'docs-matrix', 'helm-chart', 'tests', 'build-unit', 'units', 'report',
        })
        self.assertNotIn('reddb-public-linux-x64', json.dumps(RELEASE))
        script = r"""
const vm = require('node:vm');
const assert = require('node:assert/strict');
const repo = 'reddb-io/reddb', main = 'refs/heads/main';
const ci = repo + '/.github/workflows/ci.yml@' + main;
for (const [job, route] of Object.entries(JSON.parse(require('node:fs').readFileSync(0, 'utf8')))) {
  const run = (event_name, setting, options = {}) => vm.runInNewContext(route.slice(3, -2), {
    github: {repository: repo, ref: main, workflow_ref: ci, event_name, ...options.github},
    vars: {REDDB_NIGHTLY_RUNNERS: setting, REDDB_USE_PUBLIC_RUNNERS: options.contracts},
  });
  const company = 'reddb-public-linux-x64';
  const hosted = ['platforms', 'build-unit', 'units'].includes(job) ? 'ubuntu-24.04' : 'ubuntu-latest';
  assert.equal(run('schedule', 'true'), company, job);
  assert.equal(run('workflow_dispatch', 'trial'), company, job);
  assert.equal(run('schedule', 'trial'), hosted, job);
  assert.equal(run('workflow_dispatch', 'true'), hosted, job);
  assert.equal(run('schedule', ''), hosted, job);
  for (const event of ['pull_request', 'merge_group', 'push'])
    assert.equal(run(event, 'true'), hosted, job);
  for (const github of [{repository:'other/reddb'}, {ref:'refs/pull/1/merge'}, {ref:'refs/tags/v1.2.3'}])
    assert.equal(run('schedule', 'true', {github, contracts:'true'}), hosted, job);
  if (['build-unit', 'units', 'report'].includes(job))
    assert.equal(run('workflow_dispatch', 'trial', {github:{workflow_ref:ci.replace('ci.yml','quick-checks.yml')}}), hosted);
  assert.equal(run('workflow_dispatch', '', {contracts:'true'}),
    ['contract-matrix', 'docs-matrix'].includes(job) ? company : hosted, job);
}
"""
        subprocess.run(['node', '-e', script], input=json.dumps(routes), text=True, check=True)

    def test_one_build_supplies_all_unit_partitions(self):
        workflow = yaml.safe_load((ROOT / '.github/workflows/tests.yml').read_text())
        self.assertEqual(workflow['permissions'], {'contents': 'read'})
        jobs = workflow['jobs']
        for name in ('shards', 'extra'):
            self.assertEqual(jobs[name]['runs-on'], 'ubuntu-24.04')
            self.assertNotIn('needs', jobs[name])
        self.assertEqual(jobs['shards']['strategy']['matrix'], {'part': [1, 2, 3, 4]})
        build, run = jobs['build-unit'], jobs['units']
        self.assertNotIn('needs', build)
        self.assertNotIn('strategy', build)
        self.assertEqual(build['runs-on'], run['runs-on'])
        self.assertEqual(run['needs'], 'build-unit')
        self.assertEqual(run['strategy']['matrix'], {'part': [1, 2, 3, 4, 5, 6]})
        self.assertEqual(run['env']['PARTITION'], 'count:${{ matrix.part }}/6')
        self.assertEqual(build['outputs']['archive'], '${{ steps.bundle.outputs.artifact-id }}')
        self.assertEqual(run['env']['ARCHIVE_ID'], '${{ needs.build-unit.outputs.archive }}')
        download = next(s for s in run['steps'] if 'actions/download-artifact@' in s.get('uses', ''))
        self.assertEqual(download['with']['artifact-ids'], '${{ env.ARCHIVE_ID }}')
        self.assertNotIn('run-id', download['with'])
        commands = '\n'.join(step.get('run', '') for step in run['steps'])
        self.assertNotRegex(commands, r'cargo (build|test|nextest archive)\b')
        self.assertIn('cargo nextest run --archive-file', commands)
        self.assertIn('--profile ci --partition "$PARTITION"', commands)
        self.assertLess(commands.index('sha256sum --check'), commands.index('cargo nextest run'))
        self.assertEqual(run['env']['RUST_MIN_STACK'], '8388608')
        self.assertEqual(set(jobs['report']['needs']), {'units', 'shards', 'extra'})
        self.assertEqual(jobs['report']['if'], 'always()')

    def test_shards_cover_enabled_workspace_test_names_exactly_once(self):
        def target(name, features=(), kind='test', test=True):
            return {'name': name, 'kind': [kind], 'test': test, 'required-features': features}

        metadata = {
            'workspace_members': ['pkg', 'other'],
            'packages': [
                {'id': 'pkg', 'features': {'on': [], 'off': []}, 'targets': [
                    target('shared'), target('enabled', ['on']), target('disabled', ['off']),
                    target('library', kind='lib'), target('manual', test=False), target('plain'),
                ]},
                {'id': 'other', 'features': {}, 'targets': [target('shared'), target('last')]},
                {'id': 'external', 'targets': [target('outside')]},
            ],
            'resolve': {'nodes': [{'id': 'pkg', 'features': ['on']}, {'id': 'other', 'features': []}]},
        }
        names = [name for part in range(1, 5) for name in shard_targets(metadata, part, 4)]
        self.assertCountEqual(names, ['shared', 'enabled', 'plain', 'last'])
        for part, total in [(0, 4), (5, 4), (5, 5)]:
            with self.assertRaises(ValueError):
                shard_targets(metadata, part, total)
        metadata['packages'][0]['targets'].append(target('special', ['dep/feature']))
        with self.assertRaises(ValueError):
            shard_targets(metadata, 1, 4)

    def test_native_runner_only_measures_unpublished_main_builds(self):
        jobs = RELEASE['jobs']
        build = jobs['build']
        self.assertEqual(build['permissions'], {'contents': 'read', 'actions': 'read'})
        self.assertFalse(build['steps'][0]['with']['persist-credentials'])
        self.assertEqual([name for name, job in jobs.items() if 'reddb-release-linux-x64' in
                          job.get('runs-on', '')], ['build'])
        script = r"""
const vm = require('node:vm');
const assert = require('node:assert/strict');
const {plan, build, qualification} = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
const run = (expr, ctx) => vm.runInNewContext(
  expr.trim().slice(3, -2).replace(/needs\.([\w-]+)/g, 'needs["$1"]'), ctx);
const route = (github = {}, inputs = {}, mode = 'native-qualify', target = 'x86_64-unknown-linux-gnu', part = 'server') => {
  const trial = run(plan.outputs.native_trial, {
    github: {repository: 'reddb-io/reddb', ref: 'refs/heads/main', event_name: 'workflow_dispatch', ...github},
    inputs: {build_only: true, channel: 'stable', version: '', ...inputs},
    vars: {RELEASE_WORKERS: mode},
  });
  const needs = {plan: {outputs: {native_trial: trial}}};
  return run(build['runs-on'], {needs, matrix: {target, part, os: 'hosted'}});
};
assert.equal(route(), 'reddb-release-linux-x64');
assert.equal(route({}, {}, 'native-qualify', 'x86_64-unknown-linux-gnu', 'ffi'), 'hosted');
for (const github of [{repository:'other/reddb'}, {ref:'refs/tags/v1.2.3'}, {ref:'refs/heads/topic'},
                      {ref:'refs/pull/1/merge'}, {event_name:'push'}]) assert.equal(route(github), 'hosted');
for (const inputs of [{build_only:false}, {channel:'rc'}, {version:'1.2.3'}])
  assert.equal(route({}, inputs), 'hosted');
for (const mode of ['', 'qualify', 'live']) assert.equal(route({}, {}, mode), 'hosted');
for (const target of ['aarch64-unknown-linux-gnu', 'x86_64-pc-windows-msvc', 'aarch64-apple-darwin'])
  assert.equal(route({}, {}, 'native-qualify', target), 'hosted');
for (const trial of ['true', 'false']) {
  const needs = Object.fromEntries(qualification.needs.map(n => [n, {result:'success', outputs:{native_trial:trial}}]));
  assert.equal(run(qualification.if, {needs, inputs:{build_only:true}, cancelled:()=>false}), trial === 'false');
}
"""
        subprocess.run(['node', '-e', script], input=json.dumps(jobs), text=True, check=True)

    @unittest.skipUnless(sys.platform == 'linux' and os.uname().machine == 'x86_64',
                         'Exercise GNU ELF packaging on Linux x64')
    def test_strip_preserves_linux_loader_metadata(self):
        jobs = RELEASE['jobs']
        native = next(s['run'] for s in jobs['build']['steps'] if s.get('name') == 'Strip (Linux native)')
        addon = next(s['run'] for s in jobs['build-addon']['steps'] if s.get('name', '').startswith('Build Node addon'))
        addon_strip, = (line for line in addon.splitlines() if line.strip().startswith('strip '))
        target = 'x86_64-unknown-linux-gnu'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            release = root / 'target' / target / 'release'
            release.mkdir(parents=True)
            module = root / 'fixture.node'
            for path in (release / 'red', release / 'red_client', module):
                flags = ['-shared', '-fPIC'] if path == module else []
                subprocess.run(['cc', *flags, '-Wl,-z,ibt,-z,relro,--build-id', '-x', 'c', '-', '-o', path],
                               input='int main(void) { return 0; }', text=True, check=True)
            subprocess.run(['bash', '-ec', native.replace('${{ matrix.target }}', target)], cwd=root, check=True)
            subprocess.run(['bash', '-ec', addon_strip], cwd=root, env={**os.environ, 'OUT': str(module)}, check=True)
            for path in (release / 'red', release / 'red_client', module):
                with self.subTest(binary=path.name):
                    headers = subprocess.check_output(['readelf', '-WlnS', path], text=True)
                    self.assertIn('NT_GNU_PROPERTY_TYPE_0', headers)
                    self.assertIn('GNU_RELRO', headers)
                    self.assertNotIn('.symtab', headers)
                    if path != module:
                        subprocess.run([path], check=True)

    def test_trial_checks_both_server_copies_around_stripping(self):
        steps = RELEASE['jobs']['build']['steps']
        names = [step.get('name') for step in steps]
        before = names.index('Check trial server before stripping')
        after = names.index('Check packaged trial server')
        self.assertLess(names.index('Build'), before)
        self.assertLess(before, names.index('Strip (Linux native)'))
        self.assertLess(names.index('Package assets'), after)
        self.assertLess(after, names.index('Smoke test'))
        for step in (steps[before], steps[after]):
            self.assertEqual(step['if'], "runner.environment == 'self-hosted' && needs.plan.outputs.native_trial == 'true'")
            self.assertIn('cmp ', step['run'])
            self.assertIn('readelf ', step['run'])
            self.assertIn(' version', step['run'])

    def test_native_dependency_cache_is_scoped_to_gnu_trial_servers(self):
        job = RELEASE['jobs']['build']
        cache, = (s for s in job['steps'] if 'Swatinem/rust-cache@' in s.get('uses', ''))
        self.assertNotIn('cache-workspace-crates', cache['with'])
        self.assertEqual(cache['with']['workspaces'].strip(), '. -> target')
        script = r"""
const vm = require('node:vm');
const assert = require('node:assert/strict');
const [job, cache] = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
for (const trial of ['true', 'false', '']) {
  for (const part of ['server', 'ffi', '']) {
    for (const target of ['x86_64-unknown-linux-gnu', 'aarch64-unknown-linux-gnu', 'x86_64-pc-windows-msvc', 'aarch64-apple-darwin']) {
      const ctx = {matrix:{target, part}, runner:{os:'Linux'}, needs:{plan:{outputs:{native_trial:trial}}}};
      const render = text => text.replace(/\$\{\{([\s\S]*?)\}\}/g, (_, expr) => vm.runInNewContext(expr, ctx));
      ctx.env = {CACHE_PGO_DEPS:render(job.env.CACHE_PGO_DEPS)};
      const enabled = trial === 'true' && part === 'server' && target.endsWith('-linux-gnu');
      assert.equal(ctx.env.CACHE_PGO_DEPS, String(enabled));
      const normal = 'release-Linux-' + target + (trial === 'true' && part ? '-trial-' + part : '');
      assert.equal(render(cache['shared-key']), enabled ? 'release-Linux-' + target + '-trial-pgo' : normal);
      assert.equal(render(cache['cache-on-failure']), String(!enabled));
    }
  }
}
"""
        subprocess.run(['node', '-e', script], input=json.dumps([job, cache['with']]), text=True, check=True)

    def test_native_build_reuses_dependencies_but_retrains_and_rebuilds(self):
        steps = RELEASE['jobs']['build']['steps']
        build = next(s['run'] for s in steps if s.get('name') == 'Build')
        cleanup = next(s for s in steps if 'discard profile-dependent' in s.get('name', ''))
        self.assertEqual(cleanup['if'], "env.CACHE_PGO_DEPS == 'true' && needs.plan.outputs.archives == ''")
        target = 'x86_64-unknown-linux-gnu'
        fixture = r"""
set -euo pipefail
export RUNNER_TEMP="$PWD/temp" GITHUB_STEP_SUMMARY="$PWD/summary" NATIVE_CACHE_HIT=false
mkdir -p temp sysroot/lib/rustlib
printf '%s\n' '#!/bin/bash' 'cp "$4" "$3"' > sysroot/lib/rustlib/llvm-profdata
chmod +x sysroot/lib/rustlib/llvm-profdata
rustup() { :; }
rustc() { echo "$PWD/sysroot"; }
cargo() {
  case "$*" in
    *--bin\ red_client*|*reddb-io-ffi*) return 0 ;;
  esac
  bash fake-cargo "$@"
}
python3() {
  if [[ "$1" == scripts/ci/pgo-train.py ]]; then
    test -f "$2"
    test "$5" == --require-profraw
    test -z "$(ls -A "$4")"
    echo "$RUN" > "$4/new.profraw"
  else
    test "$1" == .github/scripts/measure_pgo.py
    test "$2" == cargo
    shift 2
    python "$METER" bash fake-cargo "$@"
  fi
}
"""
        fake_cargo = r"""
set -euo pipefail
if [[ "$1 $2 $3" == "build --locked --release" ]]; then
  out="$CARGO_TARGET_DIR/$TARGET/release"
  mkdir -p "$out"
  fresh=false
  if [[ -e "$out/dependency" ]]; then fresh=true; fi
  touch "$out/dependency" "$out/red"
else
  test "$1 $2 $3 $4" == 'build --locked --profile release-pgo'
  out="target/$TARGET/release-pgo"
  test ! -f "$out/red"
  mkdir -p "$out"
  cp "${CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS##*-Cprofile-use=}" "$out/red"
  fresh=false
fi
echo "{\"reason\":\"compiler-artifact\",\"fresh\":$fresh}"
"""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'fake-cargo').write_text(fake_cargo, newline='\n')
            for run, trial in [('cold', True), ('warm', True), ('ordinary', False)]:
                script = build.replace('${{ matrix.part }}', 'server' if trial else '')
                if trial:
                    script += '\n' + cleanup['run']
                script = script.replace('${{ matrix.target }}', target).replace('${{ matrix.asset_name }}', 'linux-x86_64')
                subprocess.run(['bash', '-ec', fixture + script], cwd=root, check=True,
                               env={**os.environ, 'TARGET': target, 'RUN': run, 'CACHE_PGO_DEPS': str(trial).lower(),
                                    'METER': str(ROOT / '.github/scripts/measure_pgo.py')})
                self.assertEqual((root / 'target' / target / 'release/red').read_text().strip(), run)
                self.assertFalse((root / 'temp/pgo-data-linux-x86_64').exists())
                self.assertFalse((root / 'temp/pgo-gen-target-linux-x86_64').exists())
            summary = (root / 'summary').read_text()
            self.assertEqual(summary.count('Instrumented build'), 2)
            self.assertEqual(summary.count('Optimized build'), 2)
            self.assertEqual(summary.count('reused 1, built 0'), 1)

    def test_native_build_measurement_preserves_cargo_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            summary = Path(directory) / 'summary'
            proc = subprocess.run([sys.executable, ROOT / '.github/scripts/measure_pgo.py',
                                   sys.executable, '-c', 'raise SystemExit(101)'],
                                  env={**os.environ, 'GITHUB_STEP_SUMMARY': str(summary)},
                                  cwd=directory, stdout=subprocess.PIPE, text=True)
            self.assertEqual(proc.returncode, 101)
            self.assertGreaterEqual(proc.stdout.count('disk sample'), 2)
            self.assertFalse(summary.exists())

    def test_only_arm_static_trial_keeps_pgo_dependencies(self):
        job = RELEASE['jobs']['build-static']
        cache = next(s['with'] for s in job['steps'] if 'Swatinem/rust-cache@' in s.get('uses', ''))
        self.assertNotIn('cache-workspace-crates', cache)
        script = r"""
const vm = require('node:vm');
const assert = require('node:assert/strict');
const [job, cache] = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
for (const trial of ['true', 'false', '']) {
  for (const target of ['aarch64-unknown-linux-musl', 'x86_64-unknown-linux-musl']) {
    const ctx = {matrix:{target}, needs:{plan:{outputs:{native_trial:trial}}}};
    const render = text => text.replace(/\$\{\{(.*?)\}\}/g, (_, expr) => vm.runInNewContext(expr, ctx));
    ctx.env = {CACHE_PGO_DEPS:render(job.env.CACHE_PGO_DEPS)};
    const enabled = trial === 'true' && target.startsWith('aarch64');
    assert.equal(ctx.env.CACHE_PGO_DEPS, String(enabled));
    assert.equal(render(cache['shared-key']), (enabled ? 'trial-pgo-musl-' : 'release-musl-') + target);
    assert.equal(render(cache['cache-on-failure']), String(!enabled));
  }
}
"""
        subprocess.run(['node', '-e', script], input=json.dumps([job, cache]), text=True, check=True)

    def test_parallel_native_builds_and_async_docs(self):
        jobs = RELEASE['jobs']
        self.assertEqual(jobs['build']['needs'], jobs['build-addon']['needs'])
        self.assertEqual(jobs['build']['if'], jobs['build-addon']['if'])
        self.assertEqual(jobs['build-addon']['strategy']['matrix'], jobs['verify-native-sdk']['strategy']['matrix'])
        for job in ('build-addon', 'verify-native-sdk'):
            node = next(step for step in jobs[job]['steps'] if step.get('uses', '').startswith('actions/setup-node@'))
            self.assertEqual(node['with']['node-version'], '22')
        self.assertIn('verify-native-sdk', jobs['publish-github']['needs'])
        docs = jobs['publish-docs']['steps'][0]['run']
        self.assertIn('docs.yml/dispatches', docs)
        self.assertIn('GITHUB_STEP_SUMMARY', docs)
        self.assertNotIn('sleep', docs)

    def test_native_builds_split_only_selected_targets_and_keep_their_checks(self):
        jobs = RELEASE['jobs']
        select = jobs['platforms']['steps'][0]
        defaults = json.loads(select['env']['PLATFORM_DEFAULTS'])
        flags = {'ENABLE_' + key.upper(): str(value).lower() for key, value in defaults.items()}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'outputs'
            subprocess.run([sys.executable, '-c', select['run']], check=True, cwd=directory,
                           env={**os.environ, **select['env'], **flags, 'GITHUB_OUTPUT': str(path),
                                'GITHUB_STEP_SUMMARY': str(path.with_name('summary'))})
            outputs = dict(line.split('=', 1) for line in path.read_text().splitlines())
        script = r"""
const vm = require('node:vm');
const assert = require('node:assert/strict');
const [build, outputs] = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
const normal = JSON.parse(outputs.matrix_native).include;
assert.deepEqual(normal.map(row => row.asset_name).sort(), ['linux-aarch64', 'linux-x86_64', 'windows-x86_64']);
for (const [native_trial, ref, build_only, archives, mode] of [
  ['true', 'refs/heads/main', true, '', 'trial'],
  ['false', 'refs/tags/v1.65.1', false, '', 'gnu'],
  ['false', 'refs/tags/v1.65.1', false, 'approved', 'bundled'],
  ['false', 'refs/tags/v1.65.1', true, '', 'bundled'],
  ['false', 'refs/heads/main', true, '', 'bundled'],
  ['', 'refs/heads/main', false, '', 'bundled'],
]) {
  const needs = {plan: {outputs: {native_trial, archives}}, platforms: {outputs}};
  const run = (expr, matrix) => vm.runInNewContext(expr, {
    needs, matrix, github: {ref}, inputs: {build_only}, fromJSON: JSON.parse,
    startsWith: (value, prefix) => value.startsWith(prefix),
  });
  const rows = run(build.strategy.matrix.trim().slice(3, -2), {}).include;
  const expected = normal.flatMap(row =>
    mode === 'trial' || (mode === 'gnu' && row.target.endsWith('-linux-gnu'))
      ? ['server', 'ffi'].map(part => ({...row, part})) : [row]);
  assert.deepEqual(rows, expected);
  for (const matrix of rows) {
    if (mode !== 'trial') assert.equal(run(build['runs-on'].trim().slice(3, -2), matrix), matrix.os);
    const enabled = name => {
      const step = build.steps.find(s => s.name === name);
      return !step.if || run(step.if, matrix);
    };
    assert.equal(enabled('Package assets'), !archives && matrix.part !== 'ffi');
    assert.equal(enabled('Smoke test'), matrix.part !== 'ffi');
    assert.equal(enabled('Package shared embedded ABI'), !archives && matrix.part !== 'server');
    const render = text => text.replace(/\$\{\{(.*?)\}\}/g, (_, expr) => run(expr, matrix));
    const name = render(build.steps.at(-1).with.name);
    assert.equal(name, (matrix.part === 'ffi' ? 'ffi-' : '') + matrix.asset_name);
  }
}
"""
        subprocess.run(['node', '-e', script], input=json.dumps([jobs['build'], outputs]), text=True, check=True)

    def test_windows_trial_preserves_the_separate_cargo_feature_sets(self):
        step = next(s for s in RELEASE['jobs']['build']['steps'] if s.get('name') == 'Build')
        target = 'x86_64-pc-windows-msvc'
        script = step['run'].replace('${{ matrix.target }}', target)
        script = script.replace('${{ matrix.asset_name }}', 'windows-x86_64')
        build = f'build --locked --release --target {target}'
        client = f'{build} --bin red_client -p reddb-io-client --no-default-features'
        server = f'build --locked --profile release-pgo --target {target} --bin red'
        fake_cargo = (
            'cargo() {\n'
            '  echo "$*"\n'
            '  if [[ "$*" == *"--profile release-pgo"* ]]; then\n'
            f'    mkdir -p "target/{target}/release-pgo"\n'
            f'    printf stub > "target/{target}/release-pgo/red.exe"\n'
            '  fi\n'
            '}\n'
        )
        for part, expected in [('ffi', [f'{build} -p reddb-io-ffi']),
                               ('server', [client, server]),
                               ('', [f'{build} -p reddb-io-ffi', client, server])]:
            with self.subTest(part=part), tempfile.TemporaryDirectory() as directory:
                commands = script.replace('${{ matrix.part }}', part)
                result = subprocess.run(['bash'], cwd=directory, text=True, capture_output=True,
                                        input=fake_cargo + commands, check=True)
                self.assertEqual(result.stdout.splitlines(), expected)
                if part != 'ffi':
                    self.assertTrue((Path(directory) / 'target' / target / 'release' / 'red.exe').is_file())

    def test_native_promotion_skips_compilation_but_keeps_smoke_and_upload(self):
        jobs = RELEASE['jobs']
        self.assertIn('inputs.build_only', jobs['qualification']['if'])
        self.assertIn('verify-native-sdk', jobs['qualification']['needs'])
        for job, smoke in [('build', 'Smoke test'), ('build-static', 'Verify static linkage for distroless'),
                           ('build-addon', 'Smoke-test Node addon')]:
            steps = jobs[job]['steps']
            restores = [s for s in steps if 'release_artifacts.py restore' in s.get('run', '')]
            self.assertEqual(len(restores), 1)
            self.assertEqual(restores[0]['if'], "needs.plan.outputs.archives != ''")
            builds = [s for s in steps if 'cargo build' in s.get('run', '')]
            self.assertTrue(builds)
            for step in builds:
                self.assertEqual(step['if'], "needs.plan.outputs.archives == ''")
            check = next(s for s in steps if s.get('name') == smoke)
            if job == 'build':
                self.assertEqual(check['if'], "matrix.part != 'ffi'")
            else:
                self.assertNotIn('if', check)
            self.assertTrue(steps[-1]['uses'].startswith('actions/upload-artifact@'))
            self.assertNotIn('if', steps[-1])

    def test_standard_native_arm_runner_is_accepted(self):
        workflow = {'on': {'workflow_dispatch': {}}, 'jobs': {'build': {'runs-on': 'ubuntu-24.04-arm'}}}
        self.assertEqual(self.check_workflow(workflow).returncode, 0)

    def test_paid_labels_are_rejected_in_jobs_and_embedded_platform_matrices(self):
        for job in [{'runs-on': 'blacksmith-8vcpu-ubuntu-2404'},
                    {'runs-on': '${{ matrix.os }}', 'env': {'PLATFORM_MATRICES': json.dumps({
                        'build': [{'row': {'os': 'blacksmith-8vcpu-ubuntu-2404-arm'}}]})}}]:
            with self.subTest(job=job):
                result = self.check_workflow({'on': {'workflow_dispatch': {}}, 'jobs': {'build': job}})
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('standard GitHub-hosted runners', result.stderr)

    def test_testbox_filename_no_longer_allows_paid_runners(self):
        workflow = {'on': {'workflow_dispatch': {'inputs': {'testbox_id': {'required': True}}}},
                    'jobs': {'build': {'runs-on': 'blacksmith-2vcpu-ubuntu-2404'}}}
        result = self.check_workflow(workflow, 'blacksmith-testbox.yml')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('standard GitHub-hosted runners', result.stderr)

    def plan(self, build_only, channel='stable', version=''):
        step = next(s for s in RELEASE['jobs']['plan']['steps'] if s.get('id') == 'plan')
        script = step['run']
        for expression, value in {
            "${{ github.event_name }}": 'workflow_dispatch',
            "${{ github.ref }}": 'refs/heads/qualification',
            "${{ github.event.inputs.channel || 'stable' }}": channel,
            "${{ github.event.inputs.version || '' }}": version,
            "${{ github.event.inputs.publish_cargo || 'false' }}": 'true',
        }.items():
            script = script.replace(expression, value)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'package.json').write_text('{"version":"1.2.3"}')
            output = root / 'output'
            result = subprocess.run(['bash', '-c', script], cwd=root, capture_output=True, text=True,
                                    env={**os.environ, 'BUILD_ONLY': str(build_only).lower(),
                                         'GITHUB_OUTPUT': str(output), 'GITHUB_RUN_NUMBER': '1',
                                         'HEAD_COMMIT_MESSAGE': ''})
            values = dict(line.split('=', 1) for line in output.read_text().splitlines()) if output.exists() else {}
            return result, values

    def test_build_only_plan_uses_checked_out_version_and_disables_cargo_publication(self):
        result, output = self.plan(True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(output['package_version'], '1.2.3')
        self.assertEqual(output['release_channel'], 'stable')
        self.assertEqual(output['should_skip'], 'false')
        self.assertEqual(output['publish_cargo'], 'false')

    def test_only_native_trial_package_verification_uses_a_unique_patch(self):
        for job in ('verify-cargo-packages', 'build', 'build-static', 'build-addon'):
            sync, = (s for s in RELEASE['jobs'][job]['steps'] if s.get('name') == 'Sync release version')
            for trial in ('true', 'false', ''):
                with self.subTest(job=job, trial=trial), tempfile.TemporaryDirectory() as tmp:
                    root = Path(tmp)
                    (root / 'package.json').write_text('{"version":"1.64.1"}')
                    (root / 'scripts/release').mkdir(parents=True)
                    for name in ('sync-version.js', 'check-versions.sh'):
                        (root / 'scripts/release' / name).touch()
                    script = sync['run'].replace('${{ needs.plan.outputs.package_version }}', '1.64.1')
                    script = script.replace('${{ needs.plan.outputs.native_trial }}', trial)
                    subprocess.run(['bash', '-ec', script], cwd=root, check=True,
                                   env={**os.environ, 'GITHUB_JOB': job, 'GITHUB_RUN_ID': '52704433321'})
                    isolated = job == 'verify-cargo-packages' and trial == 'true'
                    self.assertEqual(json.loads((root / 'package.json').read_text())['version'],
                                     '1.64.52704433321' if isolated else '1.64.1')

    def test_normal_manual_release_still_requires_a_version(self):
        self.assertNotEqual(self.plan(False)[0].returncode, 0)
        result, output = self.plan(False, version='1.2.4')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(output['package_version'], '1.2.4')
        self.assertEqual(output['publish_cargo'], 'true')
        self.assertNotEqual(self.plan(True, channel='next')[0].returncode, 0)

    def test_build_only_blocks_every_publisher_even_when_all_dependencies_succeed(self):
        script = r"""
const fs = require('node:fs');
const vm = require('node:vm');
const jobs = JSON.parse(fs.readFileSync(0, 'utf8'));
const outputs = {artifact:'123', should_skip:'false', release_channel:'stable', enabled_build:'true', publish_cargo:'true', linux_x64:'true', docker_platforms:'linux/amd64,linux/arm64'};
const needs = Object.fromEntries(Object.keys(jobs).map(name => [name, {result:'success', outputs}]));
const results = {};
for (const build_only of [false, true]) {
  results[build_only] = {};
  for (const [name, job] of Object.entries(jobs)) {
    if (!/^publish-|^build-(server|client)-image$/.test(name) && name !== 'verify-release-assets') continue;
    const condition = job.if ? job.if.replace(/^\s*\$\{\{/, '').replace(/\}\}\s*$/, '') : 'true';
    results[build_only][name] = vm.runInNewContext(condition, {inputs:{build_only, preview_platforms:false}, needs, always:()=>true, cancelled:()=>false});
  }
}
needs.documentation.result = 'failure';
results.failedDocs = vm.runInNewContext(jobs['publish-github'].if.slice(3, -2),
  {inputs:{build_only:false, preview_platforms:false}, needs, always:()=>true, cancelled:()=>false});
needs.documentation.result = 'success';
needs.nano.result = 'failure';
needs.nano.outputs.artifact = '';
results.missingFirmware = vm.runInNewContext(jobs['publish-nano'].if.slice(3, -2),
  {inputs:{build_only:false}, needs});
results.failedNano = vm.runInNewContext(jobs['publish-github'].if.slice(3, -2),
  {inputs:{build_only:false, preview_platforms:false}, needs, always:()=>true, cancelled:()=>false});
needs.nano.result = 'success';
needs['wasm-cluster'].result = 'failure';
results.failedCluster = vm.runInNewContext(jobs['publish-github'].if.slice(3, -2),
  {inputs:{build_only:false, preview_platforms:false}, needs, always:()=>true, cancelled:()=>false});
needs['wasm-cluster'].result = 'success';
results.failedScan = {};
for (const [check, publisher] of [['check-server-image', 'publish-docker'], ['check-client-image', 'publish-client-image']]) {
  needs[check].result = 'failure';
  results.failedScan[publisher] = vm.runInNewContext(jobs[publisher].if.slice(3, -2),
    {inputs:{build_only:false, preview_platforms:false}, needs});
  needs[check].result = 'success';
}
results.unpublishedImages = [true, false].map(build_only => vm.runInNewContext(
  jobs['check-unpublished-images'].if.slice(3, -2), {inputs:{build_only, preview_platforms:false}, needs}));
process.stdout.write(JSON.stringify(results));
"""
        result = subprocess.run(['node', '-e', script], input=json.dumps(RELEASE['jobs']),
                                text=True, capture_output=True, check=True)
        modes = json.loads(result.stdout)
        self.assertGreater(len(modes['true']), 10)
        self.assertFalse(any(modes['true'].values()), modes['true'])
        self.assertTrue(modes['false']['publish-github'])
        self.assertTrue(modes['false']['publish-browser'])
        self.assertTrue(modes['false']['publish-docs'])
        self.assertFalse(modes['failedDocs'])
        self.assertTrue(modes['failedNano'])
        self.assertFalse(modes['missingFirmware'])
        self.assertTrue(modes['false']['publish-nano'])
        self.assertFalse(modes['failedCluster'])
        for job in ('build-server-image', 'publish-docker', 'build-client-image', 'publish-client-image'):
            self.assertTrue(modes['false'][job], job)
        self.assertEqual(modes['failedScan'], {'publish-docker': False, 'publish-client-image': False})
        self.assertEqual(modes['unpublishedImages'], [True, False])
        self.assertTrue(modes['false']['publish-cargo'])
        self.assertFalse(modes['false']['publish-python-wheels'])

    def test_a_tag_push_starts_and_shares_its_queue_with_a_manual_release(self):
        script = r"""
const vm = require('node:vm');
const assert = require('node:assert/strict');
const {group, 'cancel-in-progress': cancel} = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
function start(inputs, ref = 'refs/tags/v1.2.3') {
  const run = expression => vm.runInNewContext(expression, {inputs, github: {ref}});
  return {group: group.replace(/\$\{\{(.*?)\}\}/g, (_, expression) => run(expression) ?? ''),
          cancel: run(cancel.slice(3, -2))};
}
const manual = {channel: 'stable', version: '1.2.3', publish_cargo: true};
const tag = start({});
// GitHub ends the run before its first job unless this is a boolean.
assert.equal(tag.cancel, false);
// Two publishers of one tag run one after the other, and none stops the other.
assert.deepEqual(start({...manual, preview_platforms: false, build_only: false}), tag);
// The older of two versions must not move `latest` last.
assert.deepEqual(start({}, 'refs/tags/v1.2.4'), tag);
for (const channel of ['rc', 'next', 'staging']) {
  assert.notEqual(start({channel}, 'refs/heads/one').group, start({channel}, 'refs/heads/two').group);
}
for (const flag of ['preview_platforms', 'build_only']) {
  const check = start({...manual, preview_platforms: false, build_only: false, [flag]: true});
  assert.equal(check.cancel, true);
  assert.notEqual(check.group, tag.group);
}
"""
        subprocess.run(['node', '-e', script], input=json.dumps(RELEASE['concurrency']), text=True, check=True)

    def test_candidate_channels_are_manual_and_isolated(self):
        jobs = RELEASE['jobs']
        roots = {key: job['if'] for key, job in jobs.items() if 'needs' not in job}
        self.assertEqual(set(roots), {'platforms', 'rc-plan', 'staging-image'})
        script = r"""
const roots = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
const vm = require('node:vm');
function selected(event_name, channel, flags = {}) {
  const context = {github: {event_name, actor: "maintainer"}, inputs: {channel, ...flags}};
  return Object.keys(roots).filter(job => vm.runInNewContext(roots[job], context));
}
const assert = require('node:assert/strict');
assert.deepEqual(selected('push', ''), ['platforms']);
for (const [channel, root] of Object.entries({
  stable: 'platforms', next: 'platforms', rc: 'rc-plan', staging: 'staging-image',
})) {
  assert.deepEqual(selected('workflow_dispatch', channel), [root]);
  assert.deepEqual(selected('workflow_dispatch', channel, {preview_platforms: true}), ['platforms']);
  assert.deepEqual(selected('workflow_dispatch', channel, {build_only: true}), ['platforms']);
}
"""
        subprocess.run(['node', '-e', script], input=json.dumps(roots), text=True, check=True)
        for channel in ('rc', 'staging'):
            self.assertNotEqual(self.plan(True, channel=channel)[0].returncode, 0)
        self.assertEqual(jobs['rc-build-linux']['needs'], ['rc-plan'])
        self.assertEqual(jobs['rc-publish-github']['needs'], ['rc-plan', 'rc-build-linux'])
        self.assertEqual(jobs['rc-publish-npm']['needs'], ['rc-plan', 'rc-publish-github'])
        for image, builder in [('server', 'build-server-image'), ('client', 'build-client-image'),
                               ('staging', 'staging-image')]:
            check = jobs[f'check-{image}-image']
            self.assertEqual(check['needs'], builder)
            self.assertEqual(check['permissions'], {'contents': 'read'})
            step = check['steps'][-1]
            self.assertEqual(step['uses'], './.github/actions/check-images')
            self.assertIn(f'needs.{builder}.outputs.digest', step['with']['image'])

    def test_release_image_tags_wait_for_the_scan(self):
        jobs = RELEASE['jobs']
        for image, publisher, suffix in [('server', 'publish-docker', ''),
                                         ('client', 'publish-client-image', '-client')]:
            with self.subTest(image=image):
                build, publish = jobs[f'build-{image}-image'], jobs[publisher]
                push = next(s for s in build['steps'] if s.get('id') == 'build')
                self.assertEqual(push['with']['tags'],
                                 'ghcr.io/${{ github.repository }}%s:candidate-${{ github.sha }}' % suffix)
                self.assertNotIn('id-token', build['permissions'])
                self.assertTrue({f'build-{image}-image', f'check-{image}-image'} <= set(publish['needs']))
                self.assertEqual(publish['env']['DIGEST'], '${{ needs.build-%s-image.outputs.digest }}' % image)
                self.assertEqual(publish['env']['TAGS'], '${{ needs.build-%s-image.outputs.tags }}' % image)

    def test_build_only_checks_the_release_images_without_a_registry(self):
        jobs = RELEASE['jobs']
        job = jobs['check-unpublished-images']
        self.assertEqual(job['needs'], ['platforms', 'build-static'])
        self.assertEqual(job['permissions'], {'contents': 'read'})
        self.assertNotRegex(json.dumps(job), r'login-action|build-push-action|ghcr\.io|secrets\.|--push|type=registry')
        steps = {step.get('name'): step.get('run', '') for step in job['steps']}
        for image in ('server', 'client'):
            push = next(s for s in jobs[f'build-{image}-image']['steps'] if s.get('id') == 'build')
            self.assertIn(f"{image}:{push['with']['file'].removeprefix('docker/')}", steps['Build the images to local files'])
        self.assertIn('scripts/ci/check_images.py', steps['Scan every image with the release rule'])
        self.assertFalse([step for step in job['steps'] if step.get('continue-on-error')])

    @unittest.skipIf(os.name == 'nt', 'The release step runs in Linux Bash')
    def test_promotion_signs_first_and_rejects_a_moved_digest(self):
        step = RELEASE['jobs']['publish-docker']['steps'][-1]['run']
        self.assertEqual(step, RELEASE['jobs']['publish-client-image']['steps'][-1]['run'])
        fake = '#!/bin/bash\necho "$(basename "$0") $*" >> "$LOG"\n'
        inspect = '[[ "$*" != *inspect* ]] || printf %s "$PUBLISHED"\n'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name, body in [('cosign', 'exit "${COSIGN_EXIT:-0}"\n'), ('docker', inspect)]:
                (root / name).write_text(fake + body)
                (root / name).chmod(0o755)
            log = root / 'log'

            def promote(**env):
                log.write_text('')
                result = subprocess.run(['bash', '-e', '-c', step], text=True, capture_output=True, env={
                    **os.environ, 'PATH': f'{root}:{os.environ["PATH"]}', 'LOG': str(log),
                    'IMAGE': 'r/i', 'DIGEST': 'sha256:a', 'TAGS': 'r/i:v1\nr/i:latest', 'PUBLISHED': 'sha256:a', **env})
                return result.returncode, log.read_text().splitlines()

            code, calls = promote()
            self.assertEqual(code, 0)
            self.assertEqual(calls[:2], [
                'cosign sign --yes r/i@sha256:a',
                'docker buildx imagetools create --tag r/i:v1 --tag r/i:latest r/i@sha256:a'])
            self.assertEqual([call.split()[-1] for call in calls[2:]], ['r/i:v1', 'r/i:latest'])
            self.assertNotEqual(promote(PUBLISHED='sha256:b')[0], 0)
            code, calls = promote(COSIGN_EXIT='1')
            self.assertNotEqual(code, 0)
            self.assertEqual(len(calls), 1)

    def test_sdk_retries_unavailable_tarballs_and_incomplete_optional_installs(self):
        step = RELEASE['jobs']['verify-published-sdk']['steps'][-1]['run']
        install = step[step.index('for ((install_attempt'):step.index('cp tests/system/test-published-sdk')]
        fake_npm = r"""
set -eu
VERSION=1.2.3
platform_package=@reddb-io/red-win32-x64
addon_package=@reddb-io/red-addon-win32-x64
sleep() { SECONDS=$((SECONDS + $1)); }
npm() {
  echo "$consumer" >> attempts
  if (( install_attempt <= 3 )); then
    echo "npm error 404 Not Found - GET sdk-$VERSION.tgz" >&2
    return 1
  fi
  # npm can report success while omitting optional platform or addon packages.
  if (( install_attempt >= 5 )); then
    mkdir -p "$consumer/node_modules/$addon_package"
    touch "$consumer/node_modules/$addon_package/reddb.node"
  fi
  if (( install_attempt == 6 )); then
    mkdir -p "$consumer/node_modules/$platform_package"
    touch "$consumer/node_modules/$platform_package/package.json"
  fi
}
"""
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(['bash', '-c', fake_npm + install], cwd=directory,
                                    env={**os.environ, 'TMPDIR': '.'}, text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            attempts = (Path(directory) / 'attempts').read_text().splitlines()
            self.assertEqual(len(attempts), 6)
            self.assertEqual(len(set(attempts)), 6)

            expired = subprocess.run(['bash', '-c', fake_npm + 'SECONDS=600\n' + install],
                                     cwd=directory, env={**os.environ, 'TMPDIR': '.'},
                                     text=True, capture_output=True)
            self.assertNotEqual(expired.returncode, 0)
            self.assertIn('Failed to install @reddb-io/sdk@1.2.3', expired.stderr)

    def test_pages_accepts_only_the_verified_latest_site(self):
        docs = yaml.safe_load((ROOT / '.github/workflows/docs.yml').read_text())
        self.assertEqual(docs['jobs']['deploy']['if'], "github.ref == 'refs/heads/main'")
        step = next(s for s in docs['jobs']['build']['steps'] if 'SHA256SUMS' in s.get('run', ''))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'index.html').write_text('release site')
            archive = 'reddb-docs-1.2.3.tar.gz'
            subprocess.run(['tar', '-czf', archive, 'index.html'], cwd=root, check=True)
            digest = hashlib.sha256((root / archive).read_bytes()).hexdigest()
            (root / 'SHA256SUMS').write_bytes(f'{digest}  {archive}\n'.encode())

            def git(*args):
                return subprocess.check_output(['git', '-c', 'user.name=Test', '-c', 'user.email=test@example.org',
                                                *args], cwd=root, text=True).strip()

            git('init', '--quiet')
            git('add', 'index.html')
            tree = git('write-tree')
            release = git('commit-tree', tree, '-m', 'Version packages')
            merged = git('commit-tree', tree, '-p', release, '-m', 'Merge version PR')
            (root / 'index.html').write_text('newer site')
            git('add', 'index.html')
            newer = git('commit-tree', git('write-tree'), '-p', merged, '-m', 'Update docs')

            def prepare(tag, sha=release):
                mock = """gh() {
  if [[ "$2" != */commits/* ]]; then echo v1.2.3
  elif [[ "$4" == .commit.tree.sha ]]; then git rev-parse "$TAG_SHA^{tree}"
  else echo "$TAG_SHA"; fi
}
"""
                return subprocess.run(['bash', '-ec', mock + step['run']],
                                      cwd=root, text=True, capture_output=True,
                                      env={**os.environ, 'GITHUB_REPOSITORY': 'test/repo', 'RELEASE_TAG': tag,
                                           'TAG_SHA': release, 'GITHUB_SHA': sha, 'GITHUB_ENV': 'env', 'GITHUB_OUTPUT': 'outputs'})

            result = prepare('')
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('rebuild=true', (root / 'outputs').read_text())
            (root / 'outputs').unlink()
            (root / 'env').unlink()
            page = root / 'dist/docs/index.html'
            for commit in (release, merged):
                result = prepare('v1.2.3', sha=commit)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(page.read_text(), 'release site')
                page.unlink()
            result = prepare('v1.2.3', sha=newer)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(page.exists())
            self.assertIn('rebuild=true', (root / 'outputs').read_text())
            self.assertIn('REDDB_SERVER_VERSION=1.2.3', (root / 'env').read_text())
            self.assertNotEqual(prepare('v1.2.2', sha=newer).returncode, 0)
            (root / 'SHA256SUMS').write_text('0' * 64 + '  ' + archive + '\n')
            self.assertNotEqual(prepare('v1.2.3', sha=merged).returncode, 0)
            self.assertFalse(page.exists())

    def test_nano_pages_only_stages_a_matching_verified_image(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / 'reddb-nano-esp32-1.2.3.tar.gz'
            checksum = root / (archive.name + '.sha256')
            image = bytearray(16 * 1024 * 1024)
            for offset in (0, 0x10000):
                image[offset] = 0xe9
                image[offset + 12] = 9
            stamp = b'REDB_MCU_VERSION 1.2.3\n'
            image[0x10100:0x10100 + len(stamp)] = stamp
            with tarfile.open(archive, 'w:gz') as package:
                entry = tarfile.TarInfo('build/reddb-mcu-nano-esp32.bin')
                entry.size = len(image)
                package.addfile(entry, io.BytesIO(image))
            checksum.write_text('bad digest')
            with self.assertRaisesRegex(ValueError, 'checksum'):
                stage(archive, '1.2.3', root)
            checksum.write_text(f'{hashlib.sha256(archive.read_bytes()).hexdigest()}  {archive.name}\n')
            with self.assertRaisesRegex(ValueError, 'version'):
                stage(archive, '1.2.30', root)
            self.assertFalse(list(root.glob('*.bin')))
            self.assertEqual(stage(archive, '1.2.3', root)['sha256'], hashlib.sha256(image).hexdigest())
            self.assertEqual((root / '1.2.3.bin').read_bytes(), image)

            dest = root / 'dist/docs/guide/nano-esp32'
            dest.mkdir(parents=True)
            (dest / 'index.html').touch()
            release = {'tag_name': 'v1.2.3', 'draft': False, 'prerelease': False,
                       'assets': [{'name': archive.name}, {'name': 'SHA256SUMS'}]}

            def download(command, **kwargs):
                self.assertEqual(command[-4:], ['-p', archive.name, '-p', 'SHA256SUMS'])
                tmp = Path(command[command.index('-D') + 1])
                (tmp / archive.name).write_bytes(archive.read_bytes())
                (tmp / 'SHA256SUMS').write_text('0' * 64 + '  other.tar.gz\n' + checksum.read_text())

            with chdir(root), patch.dict(os.environ, GITHUB_REPOSITORY='test/repo'), \
                    patch('subprocess.check_output', return_value=json.dumps([release])), \
                    patch('subprocess.run', side_effect=download):
                stage_nano.main()
                self.assertEqual(json.loads((dest / 'firmware.json').read_text())[0]['version'], '1.2.3')
                checksum.write_text(f'{hashlib.sha256(image).hexdigest()}  {archive.name}\n')
                stage_nano.main()
                self.assertEqual(json.loads((dest / 'firmware.json').read_text()), [])

    def test_nano_checks_are_advisory_only_for_release_builds(self):
        ci = yaml.safe_load((ROOT / '.github/workflows/ci.yml').read_text())
        firmware = yaml.safe_load((ROOT / '.github/actions/nano-release/action.yml').read_text())
        docs = yaml.safe_load((ROOT / '.github/actions/build-docs/action.yml').read_text())
        release = "${{ inputs.version != '' }}"
        self.assertNotIn('continue-on-error', ci['jobs']['nano'])
        nano = RELEASE['jobs']['nano']
        self.assertTrue(nano['continue-on-error'])
        self.assertEqual(nano['outputs']['artifact'], '${{ steps.firmware.outputs.artifact }}')
        self.assertEqual(nano['steps'][-1]['id'], 'firmware')
        self.assertEqual(firmware['outputs']['artifact']['value'], '${{ steps.upload.outputs.artifact-id }}')
        checks = docs['runs']['steps']
        self.assertTrue(any("--test-skip-pattern='^Nano installer'" in step.get('run', '') for step in checks))
        installer = next(s for s in checks if "--test-name-pattern='^Nano installer'" in s.get('run', ''))
        self.assertEqual(installer['continue-on-error'], release)

    def test_driver_and_addon_builds_gate_every_registry(self):
        jobs = RELEASE['jobs']
        github = jobs['publish-github']
        self.assertIn('browser', github['needs'])
        self.assertIn("needs.browser.result == 'success'", github['if'])
        self.assertNotIn('nano', github['needs'])
        self.assertNotIn('needs.nano', github['if'])
        self.assertIn('!nano-esp32-firmware', [s.get('with', {}).get('pattern') for s in github['steps']])
        self.assertEqual(jobs['publish-nano']['needs'], ['plan', 'publish-github', 'nano'])
        self.assertTrue(jobs['publish-nano']['continue-on-error'])
        for job, policy in jobs.items():
            self.assertNotIn('publish-nano', policy.get('needs', []), job)
        self.assertIn('documentation', github['needs'])
        self.assertEqual(jobs['documentation']['needs'], ['plan', 'browser'])
        self.assertTrue({'publish-browser', 'publish-docker', 'publish-bun-client',
                         'verify-published-sdk'} <= set(jobs['publish-docs']['needs']))
        for job, action in [('driver-tests', 'driver-release-tests'), ('browser', 'browser-release'),
                            ('nano', 'nano-release')]:
            checkout, run = jobs[job]['steps']
            self.assertTrue(checkout['uses'].startswith('actions/checkout@'))
            self.assertEqual(run['uses'], f'./.github/actions/{action}')
            self.assertEqual(run['with']['version'], '${{ needs.plan.outputs.package_version }}')
        self.assertIn('driver-tests', github['needs'])
        self.assertIn("needs['driver-tests'].result == 'success'", github['if'])
        self.assertIn("needs.build.result == 'success'", github['if'])
        for publisher in ('publish-cargo', 'build-server-image', 'publish-docker',
                          'build-client-image', 'publish-client-image',
                          'publish-npm-platforms', 'publish-browser', 'publish-python-wheels'):
            with self.subTest(publisher=publisher):
                self.assertIn('publish-github', jobs[publisher]['needs'])
        self.assertIn('publish-js-driver', jobs['verify-published-sdk']['needs'])
        self.assertIn('publish-js-client', jobs['publish-bun-client']['needs'])

if __name__ == '__main__':
    unittest.main()
