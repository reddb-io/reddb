import socket, sys, time
port, batches = int(sys.argv[1]), int(sys.argv[2]); s = socket.create_connection(("127.0.0.1", port)); s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
def cmd(*a): return b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a)
work = [cmd(b"MSET", *sum(([b"m_%07d" % (b * 100 + i), (b"%08x" % ((b * 100 + i) * 2654435761 % 2**32)) * 32] for i in range(100)), [])) for b in range(batches)]
t = time.perf_counter()
for w in work: s.sendall(w); assert s.recv(100) == b"+OK\r\n"
t = time.perf_counter() - t; print(f"Redis, MSET of 100 pairs, disk write every second: {batches * 100 / t:,.0f} keys/s, {t / batches / 100 * 1e6:.2f} us per key")
