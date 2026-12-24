"""Adds the names of inlined functions to perf.txt and folds the stacks.   usage: lines.py <red> <folder>"""
import collections, glob, json, os, re, subprocess, sys
red, out = sys.argv[1:3]; stacks = collections.Counter(); block, head = [], None; seen = set()
for l in open(os.path.join(out, "perf.txt"), errors="replace"):
    l = l.rstrip("\n")
    if not l: 
        if head and block: stacks[(head, tuple(block))] += 1
        block, head = [], None
    elif not l.startswith((" ", "\t")) : head = re.sub(r"\s+", " ", l.strip()).rsplit(" ", 1)[0] if not re.search(r"\s\d+\s*$", l) else re.sub(r"\s+", " ", l.strip())
    else:
        a, _, sym = l.strip().partition(" "); 
        if re.fullmatch(r"[0-9a-f]+", a): block.append((int(a, 16), sym)); seen.add(int(a, 16)) if int(a, 16) < 2**47 else None
        else: head = head or l.strip()
if head and block: stacks[(head, tuple(block))] += 1
tool = next((t for t in ("llvm-symbolizer", *sorted(glob.glob("/usr/bin/llvm-symbolizer-*"))[::-1]) if subprocess.run(["which", t], capture_output=True).returncode == 0), None); names = {}
if tool:
    q = sorted(seen); r = subprocess.run([tool, f"--obj={red}", "--inlines", "--demangle", "--output-style=JSON"], input="\n".join(hex(a) for a in q), capture_output=True, text=True)
    for a, l in zip(q, r.stdout.splitlines()):
        try: names[a] = [(s.get("FunctionName", "?"), os.path.basename(s.get("FileName", "")), s.get("Line", 0)) for s in json.loads(l).get("Symbol", [])]
        except ValueError: pass
with open(os.path.join(out, "folded.txt"), "w") as f:
    for (h, b), n in stacks.most_common():
        fr = []
        for k, (a, sym) in enumerate(b):
            # return addresses point behind the call
            got = names.get(a)
            fr += [f"{x[0]} ({x[1]}:{x[2]})" for x in got] if got and got[0][0] not in ("", "??") else [sym or hex(a)]
        f.write(f"{n}\t{h}\t" + "\t".join(fr) + "\n")
print("samples", sum(stacks.values()), "different", len(stacks), "symbolizer", tool)
