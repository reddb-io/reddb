import json
import gzip
import hashlib
import itertools
import os
from pathlib import Path
import subprocess
import sys

label, revision = sys.argv[1:]
directory = Path(__file__).resolve().parent
out = Path(os.environ['RUNNER_TEMP']) / 'fourth-proof' / label
out.mkdir(parents=True, exist_ok=True)
(out / 'revision.txt').write_text(revision + '\n')
print('REVISION', label, revision, flush=True)
manifest=json.loads((directory/'manifest.json').read_text())
assert revision==manifest['base']
expected_state=manifest['sides'][label]
def git(*args):
    return subprocess.check_output(['git',*args])
git('restore','--source='+revision,'--worktree','--staged','--','.')
delta=directory/'cleanup.patch'
delta.write_bytes(gzip.decompress((directory/'cleanup.patch.gz').read_bytes()))
assert hashlib.sha256(delta.read_bytes()).hexdigest()==manifest['sha256']
if label=='candidate':
    git('apply','--index','--whitespace=error',str(delta))
assert set(git('diff','--cached','--name-only',revision).decode().splitlines())==({p for p,v in expected_state['blobs'].items() if manifest['sides']['base']['blobs'][p]!=v})
git('diff','--exit-code')
tree=git('write-tree').decode().strip()
state={'tree':tree,'blobs':{}}
for path in expected_state['blobs']:
    details=git('ls-tree',tree,'--',path).decode().split()
    state['blobs'][path]=details[2] if details else None
print('BEFORE_INSTRUMENTATION',json.dumps(state),flush=True)
(out/'tree.json').write_text(json.dumps(state,indent=2)+'\n')
assert state==expected_state
patch = directory / (label+'.patch')
additions=b'\n'.join(l for l in patch.read_bytes().splitlines() if l.startswith(b'+') and not l.startswith(b'+++'))
assert hashlib.sha256(additions).hexdigest() == 'b20816cbe191ed81bebd066badfacdf0a2cee156bbb37f811a1ca5537ac13d1b'
subprocess.run(['git', 'apply', '--whitespace=error', '--unidiff-zero',str(patch)],check=True)
subprocess.run(['git','diff','--stat',tree,'--','crates'],check=True)
build=['cargo','test','--locked','-p','reddb-io-server','--lib','--']
expected={'fanout_fourth_'+order+'_third_'+third+'_fourth_'+fourth for order,third,fourth in itertools.product(
    ('forward','reverse'),('g1','g2'),('g1','g3'))}
(out/'expected.txt').write_text('\n'.join(sorted(expected))+'\n')
with (out/'tests.txt').open('w') as listing:
    rc=subprocess.run(build+['--list','fanout_fourth_'],stdout=listing).returncode
if rc:
    print('BUILD_FAILED',label,rc,flush=True)
    sys.exit(rc)
names=[line[:-6] for line in (out/'tests.txt').read_text().splitlines() if line.endswith(': test')]
assert len(names)==8 and {n.split('::')[-1] for n in names}==expected, names
failed=0
for name in sorted(names):
    case=name.split('::')[-1]
    folder=out/case
    folder.mkdir()
    print('CASE_BEGIN',label,case,flush=True)
    try:
        run=subprocess.run(build+['--exact',name,'--nocapture','--test-threads=1'],
            env={**os.environ,'ACK_SPOOL_DIR':str(folder/'entries')},
            stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=120)
        log=run.stdout
        status=run.returncode
    except subprocess.TimeoutExpired as error:
        log=error.output or b''
        status=124
    (folder/'test.log').write_bytes(log)
    text=log.decode('utf8','replace')
    valid=('running 1 test' in text and 'test result:' in text)
    print(text,flush=True)
    print('CASE_END',label,case,'status='+str(status),'complete='+str(valid),flush=True)
    with (out/'outcomes.tsv').open('a') as summary:
        summary.write(f'{case}\t{status}\t{valid}\n')
    failed+=int(status!=0 or not valid)
print('SIDE_END',label,'cases='+str(len(names)),'failed='+str(failed),flush=True)
sys.exit(int(failed>0))
