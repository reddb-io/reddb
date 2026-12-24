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
out = Path(os.environ['RUNNER_TEMP']) / 'restore-proof' / label
out.mkdir(parents=True, exist_ok=True)
(out / 'revision.txt').write_text(revision + '\n')
print('REVISION', label, revision, flush=True)
manifest=json.loads((directory/'manifest.json').read_text())
assert revision==manifest['base']
expected_state=manifest['sides'][label]
def git(*args):
    return subprocess.check_output(['git',*args])
git('restore','--source='+revision,'--worktree','--staged','--','.')
delta=directory/'restore.patch'
delta.write_bytes(gzip.decompress((directory/'restore.patch.gz').read_bytes()))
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
build=['cargo','test','--locked','-p','reddb-io-server','--lib','--']
def listing(filename):
    with (out/filename).open('w') as log:
        rc=subprocess.run(build+['--list'],stdout=log).returncode
    if rc:
        print('BUILD_FAILED',label,rc,filename,flush=True)
        sys.exit(rc)
    return [l[:-6] for l in (out/filename).read_text().splitlines() if l.endswith(': test')]
def select(names, suffix):
    candidates=[n for n in names if n.split('::')[-1]==suffix]
    assert len(candidates)==1,(suffix,candidates)
    return candidates[0]
def execute(name,where):
    where.mkdir(parents=True,exist_ok=True)
    try:
        run=subprocess.run(build+['--exact',name,'--nocapture','--test-threads=1'],
            env={**os.environ,'ACK_SPOOL_DIR':str(where/'entries')},
            stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=120)
        log=run.stdout
        status=run.returncode
    except subprocess.TimeoutExpired as error:
        log=error.output or b''
        status=124
    (where/'test.log').write_bytes(log)
    text=log.decode('utf8','replace')
    valid='running 1 test' in text and 'test result:' in text
    print(text,flush=True)
    return status,valid,text
failed=0
control=['prepared_publication_failure_restores_every_accepted_request',
         'rejected_preparation_does_not_abort_valid_publications',
         'prepared_publications_obey_byte_limit_and_recover']
if label=='candidate':
    control+=['split_failure_discards_both_plans_before_preparing_the_next_request',
              'failed_volatile_fanout_ack_preserves_live_handles_and_the_gap']
normal=listing('plain-list.txt')
for case in control:
    name=select(normal,case)
    status,complete,detail=execute(name,out/'controls'/case)
    ok=complete and status==0
    failed+=int(not ok)
    with (out/'controls.tsv').open('a') as results:
        results.write(f'{name}\t{status}\t{complete}\t{ok}\n')
    print('PLAIN_CONTROL',label,case,status,ok,flush=True)
git('diff','--exit-code','--','crates','Cargo.toml','Cargo.lock')
patch = directory / (label+'.patch')
additions=b'\n'.join(l for l in patch.read_bytes().splitlines() if l.startswith(b'+') and not l.startswith(b'+++'))
assert hashlib.sha256(additions).hexdigest() == '1833df0935678090a4d0d7702a5df86b127e371881749ecb74a97e53b6306ec2'
subprocess.run(['git', 'apply', '--whitespace=error', '--unidiff-zero',str(patch)],check=True)
subprocess.run(['git','diff','--stat',tree,'--','crates'],check=True)
expected={'fanout_fourth_'+order+'_third_'+third+'_fourth_'+fourth for order,third,fourth in itertools.product(
    ('forward','reverse'),('g1','g2'),('g1','g3'))}
(out/'expected.txt').write_text('\n'.join(sorted(expected))+'\n')
all_names=listing('tests.txt')
direct='fanout_reentrant_direct_failure_preserves_delivery'
direct_status,complete,detail=execute(select(all_names,direct),out/'direct')
seen=[l for l in detail.splitlines() if 'ACK_DIRECT id=' in l]
direct_ok=complete and 'ACK_DIRECT_PATH fenced=true' in detail and len(seen)==2
if label=='base':
    direct_ok &= direct_status==101 and 'direct volatile leases not preserved' in detail and all('identical=false' in l for l in seen)
else:
    direct_ok &= direct_status==0 and all('identical=true' in l for l in seen)
print('DIRECT_CONTROL',label,direct_status,direct_ok,flush=True)
(out/'direct.tsv').write_text(f'{direct}\t{direct_status}\t{complete}\t{direct_ok}\n')
failed+=int(not direct_ok)
names=[n for n in all_names if n.split('::')[-1].startswith('fanout_fourth_')]
assert len(names)==8 and {n.split('::')[-1] for n in names}==expected, names
import re
for name in sorted(names):
    case=name.split('::')[-1]
    print('CASE_BEGIN',label,case,flush=True)
    status,valid,text=execute(name,out/case)
    try:
        lines=text.splitlines()
        markers=lambda k:[l[l.index(k):] for l in lines if k+' ' in l]
        control_failure=case.endswith('third_g1_fourth_g1')
        writers=markers('ACK_WRITERS')[0]
        plans=markers('ACK_PLANNED')
        seeded=markers('ACK_RESEEDED')
        assert len(plans)==len(seeded)==6 and 'fenced=true' in seeded[4]
        rowids=[re.search(r'inserts=\[(\d+)\]',line)[1] for line in plans]
        replies=re.findall(r'\b(Ok|Err)\(',writers.split(' confirmed=')[0])
        assert 'widths=[1, 1, 1]' in writers and writers.count('injected row publication failure')==2
        assert replies==['Ok','Err','Err',('Err' if label=='base' and control_failure else 'Ok')]
        assert 'ACK_DIRECT_PATH' not in text
        result=markers('ACK_RESULT')[0]
        assert 'metadata=true subsequent=true delta=true subsequent_delta=true cold=true delivery=true' in result
        assert len(markers('ACK_READ'))==12 and len(markers('ACK_HANDLE'))==48
        if label=='base':
            assert status==101 and 'volatile lease mismatch after failed publication' in text and 'handles=false' in result
            assert all('live=false' in l for l in markers('ACK_HANDLE') if 'stage=seed' not in l)
            assert rowids[2] in seeded[4] or rowids[3] in seeded[4]
            if control_failure:
                assert 'Entity not found: e'+rowids[2] in writers
        else:
            assert status==0 and 'handles=true' in result
            assert rowids[1] in seeded[4] and all(k not in seeded[4] for k in rowids[2:4])
            assert 'deletes=[]' in plans[4]
        ok=valid
    except Exception as ex:
        import traceback
        traceback.print_exc()
        ok=False
    print('CASE_END',label,case,'status='+str(status),'complete='+str(valid),'expected_outcome='+str(ok),flush=True)
    with (out/'outcomes.tsv').open('a') as summary:
        summary.write(f'{case}\t{status}\t{valid}\n')
    with (out/'expectations.tsv').open('a') as summary:
        summary.write(f'{case}\t{ok}\n')
    failed+=int(not ok)
print('SIDE_END',label,'cases='+str(len(names)),'unexpected='+str(failed),flush=True)
sys.exit(int(failed>0))
