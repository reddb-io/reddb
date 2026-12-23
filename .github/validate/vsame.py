# vsame.py WIRE_PORT ROWS OUT   Are the filtered answers right? Compares each with a full comparison in Python, and writes them for a comparison between versions.
import json, os, re, sys
port, rows, out = sys.argv[1], int(sys.argv[2]), sys.argv[3]; sys.argv = ["vload.py", "0", port, "0", "x"]; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import vload
data = [json.loads(vload.vec(i)) for i in range(rows)]; norm = [sum(x * x for x in v) ** .5 for v in data]; w = vload.Wire(); answers, wrong = {}, 0
KEEP = {"": lambda i: True, "filter": lambda i: i % 8 == 3, "keep1": lambda i: i * 37 % 100 == 3, "keep10": lambda i: i * 37 % 100 < 10, "keep90": lambda i: i * 37 % 100 >= 10, "both": lambda i: i % 8 == 3 and i % 4 == 3}
TAIL = {"": "", "filter": " WHERE category = 'cat_3'", **vload.FILTERS}
for name, keep in KEEP.items():
    for q in range(8):
        t = vload.vec(q, 2); v = json.loads(t); n = sum(x * x for x in v) ** .5
        best = sorted((i for i in range(rows) if keep(i)), key=lambda i: -sum(map(float.__mul__, v, data[i])) / (n * norm[i]))[:10]
        got = [int(x) for x in re.findall(rb'"v_(\d+)"', w.ask(f"VECTOR SEARCH v SIMILAR TO {t}{TAIL[name]} LIMIT 10"))]; answers[f"{name}/{q}"] = got; wrong += set(got) != set(best)
        if set(got) != set(best): print("DIFFERENT", name, q, got, best)
json.dump(answers, open(out, "w")); print(f"{len(answers)} answers, {wrong} not equal to the full comparison")
