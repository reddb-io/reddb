"""Verify the checked-in KV and query benchmark results from the repository root."""
import hashlib
import json
from pathlib import Path


def verify_files(directory, checksums):
    for name, expected in checksums.items():
        relative = Path(name)
        assert not relative.is_absolute() and '..' not in relative.parts
        path = (directory / relative).resolve()
        assert path.is_relative_to(directory.resolve())
        assert hashlib.sha256(path.read_bytes()).hexdigest() == expected, path
    print(f'{directory}: {len(checksums)} artifacts verified')


results = Path('bench/results')
for summary in results.glob('kv-compare-*/summary.json'):
    checksums = json.loads(summary.read_text())['artifact_sha256']
    for name in checksums:
        assert '/' not in name and '\\' not in name
    verify_files(summary.parent, checksums)

summaries = [*results.glob('query-projection-*/**/summary.json'),
             *results.glob('kv-architecture-*/**/summary.json')]
for summary in sorted(summaries):
    evidence = json.loads(summary.read_text())
    assert evidence['status'] in ('valid-diagnostic', 'completed-with-orchestration-repair')
    assert len(evidence['measurements']) == 32
    assert all(cell['status'] == 'valid-diagnostic' for cell in evidence['measurements'])
    assert len(evidence['comparisons']) == 8
    manifest = json.loads((summary.parent / 'manifest.json').read_text())
    assert len(manifest['runs']) == 4
    for run in manifest['runs']:
        assert run['recovery_complete']
        directory = summary.parent / run['label']
        assert json.loads((directory / 'sql-recovery.json').read_text())['status'] == 'verified'
        kv = json.loads((directory / 'kv-recovery.json').read_text())
        assert kv['status'] == 'valid-diagnostic' and kv['verification']['keys_checked'] == 10000
    verify_files(summary.parent, evidence['artifact_sha256'])

for checksum_file in results.glob('kv-architecture-*/evidence-sha256.json'):
    verify_files(checksum_file.parent, json.loads(checksum_file.read_text()))
    for profile in checksum_file.parent.rglob('write-profile.json'):
        result = json.loads(profile.read_text())
        assert result['status'] == 'valid-diagnostic', profile
        assert len(result['phases']) == 3
        for phase in result['phases']:
            assert phase['operations'] == 64
            assert all(call['returned'] == 0 for call in phase['calls'])
            if phase['name'].startswith('trace-put'):
                assert phase['recovery'] == 'verified'
            else:
                assert phase['sync_calls'] == 0
