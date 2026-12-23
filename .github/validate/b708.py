# b708.py RED OUTDIR [NEWER: opens each damaged folder]   B-708: after a kill inside a transaction, does this version find its own later vectors? One version alone, loopback, throwaway data.
import os, sys
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "vproof.py"), encoding="utf8").read()
NEWER = os.path.abspath(sys.argv[3]) if len(sys.argv) > 3 else None; sys.argv = [sys.argv[0], sys.argv[1], sys.argv[1], sys.argv[2]]; exec(src[:src.index("print(subprocess.run([NEW")])
root = tempfile.mkdtemp(prefix="b708."); BASE = 15900
for turn in range(3):
    f = f"{root}/t{turn}"; s = Server(NEW, f); w = s.wire(); w.ask(CREATE); w.ask("SET CONFIG runtime.result_cache.enabled = false")
    for a in range(0, 300, 100): w.ask(insert(range(a, a + 100)))
    for k in range(3): o = s.wire(); o.ask("BEGIN"); o.ask(insert(range(900000 + 100 * k, 900100 + 100 * k)))
    s.kill(); s.start(); w = s.wire()
    for a in (700000, 700100): w.ask(insert(range(a, a + 100)))
    want = set(range(300)) | set(range(700000, 700200))
    for step in ("the same process", "a kill", "a normal stop", "POST /checkpoint, a normal stop", "one more kill"):
        if "checkpoint" in step: assert s.http("POST", "/checkpoint", {})[0] == 200
        if "kill" in step:
            s.kill()
            if step == "a kill": damaged = f"{root}/damaged{turn}"; shutil.copytree(f, damaged)
            s.start()
        elif "stop" in step: s.stop(); s.start()
        w = s.wire(); print(turn, f"after {step}: stored {len(stored(w) & want)}, APPROXIMATE {len(found(w, want))}, EXACT {len(found(w, want, 'EXACT'))} of {len(want)}", flush=True)
    s.kill()
    if NEWER:
        for how in ("kill", "stop"):
            g = f"{root}/n{turn}{how}"; shutil.copytree(damaged, g); n = Server(NEW, g); w = n.wire(); a = len(found(w, want)); getattr(n, how)()
            n = Server(NEWER, g)
            for again in ("first start", "second start"):
                w = n.wire(); print(turn, f"damaged folder ({a} of {len(want)} found by the old version, then {how}), new version, {again}: stored {len(stored(w) & want)}, APPROXIMATE {len(found(w, want))}, EXACT {len(found(w, want, 'EXACT'))}", flush=True); n.kill(); n.start()
            n.kill()
shutil.rmtree(root, ignore_errors=True)
