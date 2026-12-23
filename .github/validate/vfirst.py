# vfirst.py WIRE_PORT   The first approximate search after a start: how many hits?
import os, sys, time
port = sys.argv[1]; sys.argv = ["vload.py", "0", port, "0", "x"]; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import vload
w = vload.Wire(); t = time.time(); b = w.ask(f"VECTOR SEARCH v SIMILAR TO {vload.vec(26000)} MODE APPROXIMATE LIMIT 10"); print("hits=%d query_ms=%.1f" % (b.count(b'"content"'), (time.time() - t) * 1e3))
