# more.py WIRE_PORT KIND FROM TO   Sends the batches FROM..TO of one kind of once.py from one client, without setting anything up.
import os, sys
port, kind, a, b = sys.argv[1:5]; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); sys.argv = ["once.py", "1", port, "x"]; import once, vload
c = vload.Wire()
for j in once.jobs(kind, int(a), int(b), 1):
    for s in j: once.ask(c, s)
