import hashlib
import itertools
import os
from pathlib import Path
import subprocess
import sys

label, revision = sys.argv[1:]
directory = Path(__file__).resolve().parent
out = Path(os.environ['RUNNER_TEMP']) / 'ack-proof' / label
out.mkdir(parents=True, exist_ok=True)
(out / 'revision.txt').write_text(revision + '\n')
print('REVISION', label, revision, flush=True)
subprocess.run(['git', 'restore', '--source='+revision, '--worktree', '--', 'crates'],check=True)
subprocess.run(['git', 'diff', '--exit-code', revision, '--', 'crates', 'Cargo.lock', 'Cargo.toml'],check=True)
patch = directory / (label+'.patch')
additions=b'\n'.join(l for l in patch.read_bytes().splitlines() if l.startswith(b'+') and not l.startswith(b'+++'))
assert hashlib.sha256(additions).hexdigest() == 'd915445a8938e5af102e4d75e069a822ee197e664966939baa2217dd45f4ecde'
subprocess.run(['git', 'apply', '--whitespace=error', '--unidiff-zero',str(patch)],check=True)
subprocess.run(['git','diff','--stat',revision,'--','crates'],check=True)
build=['cargo','test','--locked','-p','reddb-io-server','--lib','--']
expected={'fanout_spool_'+order+'_'+mode+'_third_'+third for order,mode,third in itertools.product(
    ('forward','reverse'),('grouped','split','split_fail'),('none','same','other'))}
(out/'expected.txt').write_text('\n'.join(sorted(expected))+'\n')
with (out/'tests.txt').open('w') as listing:
    rc=subprocess.run(build+['--list','fanout_spool_'],stdout=listing).returncode
if rc:
    print('BUILD_FAILED',label,rc,flush=True)
    sys.exit(rc)
names=[line[:-6] for line in (out/'tests.txt').read_text().splitlines() if line.endswith(': test')]
assert len(names)==18 and {n.split('::')[-1] for n in names}==expected, names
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
