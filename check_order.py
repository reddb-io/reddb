"""Check each process independently. A timeout alone cannot prove the cycle."""
from pathlib import Path
import os, re, signal, subprocess, sys, tempfile, time
PARENT = 'a42d25699c24d2f7f52e230dea7136bda000fb47'
FIXED = 'a30e3e29e2081dec9ac7f8714a9af432d40b5bd4'
SOURCE = 'crates/reddb-server/src/storage/unified/store/checkpoint_cold_append.rs'
TEST = 'storage::unified::store::order_check::sparse_preparation_and_publication_make_progress'
def git(*args):
    return subprocess.check_output(['git', *args])

def instrument(body):
    point = b'            let trees = self.btree_indices.read();\n'
    assert body.count(point) == 1
    return body.replace(point, b'            #[cfg(test)]\n            super::order_check::before_tree_read(self);\n'+point)

def install(which):
    assert git('rev-parse','HEAD^').decode().strip() == FIXED
    assert git('rev-parse','HEAD^^').decode().strip() == PARENT
    assert git('diff','--name-only',PARENT,FIXED).decode().strip() == SOURCE
    assert git('show','HEAD:'+SOURCE) == instrument(git('show',FIXED+':'+SOURCE))
    sha = {'parent':PARENT,'fixed':FIXED}[which]
    Path(SOURCE).write_bytes(instrument(git('show',sha+':'+SOURCE)))
    print('SOURCE',which,sha,git('rev-parse',sha+'^{tree}').decode().strip(),flush=True)

def check(binary, which, directory):
    cmd = [binary,'--exact',TEST,'--test-threads=1','--nocapture']
    env = dict(os.environ, REDDB_ORDER_DB=str(directory/'test.reddb'), RUST_MIN_STACK='16777216')
    env.pop('REDDB_ORDER_REOPEN',None)
    out = directory/'process.log'
    old = which == 'parent'
    started = time.monotonic()
    mark = None
    reason = 'deadline'
    with out.open('wb') as f:
        process = subprocess.Popen(cmd,stdout=f,stderr=subprocess.STDOUT,env=env)
        try:
            while time.monotonic()-started < 240:
                data = out.read_text(errors='replace')
                if process.poll() is not None:
                    reason = 'unexpected exit'
                    break
                if 'READY FOR KILL' in data:
                    reason = 'finished'
                    break
                if 'PUBLISHER versions_busy=' in data:
                    if mark is None:
                        mark = time.monotonic()
                    if old and time.monotonic()-mark >= 8:
                        reason = 'cycle'
                        break
                time.sleep(.1)
        finally:
            process.kill()
            process.wait(timeout=10)
    data = out.read_text(errors='replace')
    print(re.sub(r'ACK [dtu] \d+\r?\n','',data)[-5000:],flush=True)
    acks = re.findall(r'ACK ([dtu]) (\d+)',data)
    print('ROUND',which,'result',reason,'exit',process.returncode,'batches',len(acks),'last',acks[-3:],
          'seconds',round(time.monotonic()-started,2),flush=True)
    n = 44500 if old else 50000
    expected = [(table,str(end)) for end in range(500,n+1,500) for table in 'dtu']
    valid = process.returncode == -signal.SIGKILL and acks == expected and 'panicked' not in data
    valid &= data.count('READER waiting for published trees') == 1
    valid &= data.count('PUBLISHER versions_busy=') == 1
    if old:
        valid &= reason == 'cycle' and 'PUBLISHER versions_busy=true' in data
        valid &= 'READER finished' not in data and 'OVERLAP completed' not in data
    else:
        valid &= reason == 'finished' and 'PUBLISHER versions_busy=false' in data
        valid &= 'READER finished' in data and 'OVERLAP completed' in data
        valid &= all(f'EXACT live {t} {n}' in data for t in 'dtu')
    if acks:
        actual = [int(next((num for name,num in reversed(acks) if name==t),'0')) for t in 'dtu']
        print('REOPEN expected',actual,flush=True)
        again = subprocess.run(cmd,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,env=dict(env, REDDB_ORDER_REOPEN=','.join(map(str,actual))),timeout=180)
        log = again.stdout.decode(errors='replace')
        print(log[-4000:],flush=True)
        valid &= again.returncode == 0 and '1 passed' in log
        valid &= all(f'EXACT reopen {t} {v}' in log for t,v in zip('dtu',actual))
    else:
        valid = False
    assert valid, f'{which} failed proof or recovery'
    print('VERIFIED',which,('blocked' if old else 'completed'),n*3,'acknowledged rows after kill',flush=True)

if __name__ == '__main__':
    mode,which,*args = sys.argv[1:]
    assert which in ('parent','fixed')
    if mode == 'source':
        install(which)
    else:
        assert mode == 'run'
        with tempfile.TemporaryDirectory() as d:
            check(args[0],which,Path(d))
