"""Restore only the pre-fix acquisition order and retain the identical bounded regression test."""
from pathlib import Path
import subprocess
source=Path("crates/reddb-server/src/storage/unified/store/checkpoint_cold_append.rs")
def git(*args):
    return subprocess.check_output(["git",*args])
assert git("rev-parse","HEAD").decode().strip()=="605de9221f4a0f07a402f07374d45fdf608ecc02"
assert git("rev-parse","HEAD^^").decode().strip()=="5133f5b195ee15d577c00c6687ec31fb2448aac6"
before=git("show","HEAD^^:"+str(source)).decode()
new=source.read_text()
begin='            // Match publication'
end='            let versions = self.checkpoint_versions.read();'
prior='            let trees = self.btree_indices.read();\n'
keep='            let trees = self.sparse_delta_trees();\n'
anchor='            let Some(data_tree) = trees\n'
assert new.count(begin)==new.count(end)==new.count(keep)==new.count(anchor)==1
old=new[:new.index(begin)]+new[new.index(end):].replace(anchor,keep+anchor)
def region(s):
    return s[s.index('    pub(super) fn prepare_sparse_cold_delta('):s.index('    pub(super) fn sparse_cold_row_tree(')]
assert region(old).replace(keep,prior)==region(before)
source.write_text(old)
