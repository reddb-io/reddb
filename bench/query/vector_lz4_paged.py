"""Time matched paged SQL readers and writers using the two 128-D audit fixtures."""
import argparse
from collections import Counter
import itertools
import json
from pathlib import Path
import random
import shutil
import struct
import subprocess
import tempfile

from native_type_disk_audit import allocation


def inputs():
    rng = random.Random(5483)
    def f32(x):
        return struct.unpack("<f", struct.pack("<f", x))[0]
    return {
        "repeating": json.dumps([(i % 17 - 8) / 64 for i in range(128)], separators=(",", ":")),
        "irregular": "[" + ",".join(format(f32(rng.uniform(-1, 1)), ".9g") for _ in range(128)) + "]",
    }


def run(exe, action, arm, sample, path):
    result = subprocess.run([exe, action, arm, sample, path], capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(f"{action} {arm}: {result.stderr[-2000:]}")
    return json.loads(result.stdout)

def leaf_cells(path, field_bytes):
    """Count 8-byte row-key slots whose decoded size fits this known fixture."""
    cells = Counter()
    with path.open("rb") as f:
        for page_id, page in enumerate(iter(lambda: f.read(16384), b"")):
            if len(page) != 16384 or page[0] != 1 or struct.unpack_from("<I",page,8)[0] != page_id:
                continue
            for i in range(struct.unpack_from("<H",page,2)[0]):
                at = struct.unpack_from("<H",page,40+2*i)[0]
                key, size = struct.unpack_from("<HH",page,at)
                if key != 8 or size < 5:
                    continue
                offset = at + 4 + key
                flag = page[offset]
                if flag not in (0,2):
                    continue
                decoded = struct.unpack_from("<I",page,offset+1)[0] if flag == 2 else size-1
                if field_bytes+32 <= decoded <= field_bytes+90:
                    cells[(flag,size)] += 1
    return [dict(flag=k[0],size=k[1],count=v) for k,v in sorted(cells.items())]


def trial(root, builds, label, arm, sample, round_no):
    with tempfile.TemporaryDirectory(dir=root) as temp:
        work = Path(temp)
        db = work / "writer" / "data.rdb"
        db.parent.mkdir()
        exe = builds[label]
        kind = "text" if label == "text" else "native"
        item = dict(trial=round_no, pattern=arm, writer=label)
        item.update(run(exe, "write", kind, sample, db))
        item["files"] = {p.relative_to(db.parent).as_posix(): [p.stat().st_size,allocation(p)]
                         for p in db.parent.rglob("*") if p.is_file()}
        if round_no == 1:
            item["cell_slots"] = leaf_cells(db, len(sample) if kind == "text" else 128*4)
        if round_no == 1 and label == "lz4":
            copy = work / "compat"
            shutil.copytree(db.parent,copy)
            run(builds["baseline"],"read",kind,sample,copy / db.name)
        item["read"] = run(exe,"read",kind,sample,db)
        return item


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline",type=Path)
    parser.add_argument("candidate",type=Path)
    parser.add_argument("output",type=Path)
    parser.add_argument("--cycles",type=int,default=2)
    args = parser.parse_args()
    assert args.cycles > 0
    builds = dict(baseline=args.baseline.resolve(),lz4=args.candidate.resolve(),text=args.baseline.resolve())
    samples = inputs()
    with tempfile.TemporaryDirectory() as root,args.output.open("x") as out:
        orders = list(itertools.permutations(builds))
        for i in range(6*args.cycles):
            for arm in (list(samples) if i%2==0 else reversed(samples)):
                for label in orders[i%6]:
                    sample = trial(root,builds,label,arm,samples[arm],i+1)
                    print(json.dumps(sample,separators=(",",":")),file=out,flush=True)
            print(f"finished round {i+1}",flush=True)


if __name__ == "__main__":
    main()
