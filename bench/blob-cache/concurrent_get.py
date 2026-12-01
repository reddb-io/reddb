"""Loopback GET benchmark. One persistent connection per client, no pipelining.

Run against a dedicated preconfigured RedDB or disposable Redis instance.
Each payload is key-specific. Every reply is verified in the timed loop.
"""
import argparse
import asyncio
import base64
import json
import math
import random
import time


class Connection:
    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer

    async def http(self, method, path, body=b""):
        self.writer.write(
            f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n\r\n".encode() + body
        )
        await self.writer.drain()
        headers = (await self.reader.readuntil(b"\r\n\r\n")).decode("ascii")
        fields = dict(line.lower().split(": ", 1) for line in headers.splitlines()[1:] if ": " in line)
        data = await self.reader.readexactly(int(fields["content-length"]))
        if headers.split()[1] != "200":
            raise ValueError((headers, data[:200]))
        return data

    async def redis(self, *parts):
        self.writer.write(f"*{len(parts)}\r\n".encode() + b"".join(
            f"${len(p)}\r\n".encode() + p + b"\r\n" for p in parts))
        await self.writer.drain()
        line = await self.reader.readline()
        if line == b"+OK\r\n":
            return None
        if not line.startswith(b"$") or int(line[1:]) < 0:
            raise ValueError(line)
        data = await self.reader.readexactly(int(line[1:]))
        if await self.reader.readexactly(2) != b"\r\n":
            raise ValueError("invalid Redis reply")
        return data

    async def close(self):
        self.writer.close()
        await self.writer.wait_closed()


def payloads(shape, size):
    result = {}
    for i in range(64):
        tag = f"l2-get-{i:02}-".encode()
        repeats = (size + len(tag) - 1) // len(tag)
        value = (tag * repeats)[:size] if shape == "compressible" else random.Random(i).randbytes(size)
        result[f"key{i:02}"] = value
    return result


def capacity_evictions(metrics):
    prefix = 'reddb_cache_blob_evict_total{namespace="__all__",reason="capacity"} '
    return int(next(s[len(prefix):] for s in metrics.splitlines() if s.startswith(prefix)))


async def run(args):
    async def connect():
        return Connection(*await asyncio.open_connection("127.0.0.1", args.port))

    setup = await connect()
    try:
        for shape in args.shapes:
            fixture = payloads(shape, args.bytes)
            prefix = f"/cache/ns/bench-{shape}/"
            for key, value in fixture.items():
                if args.tier == "redis":
                    await setup.redis(b"SET", (shape + key).encode(), value)
                else:
                    body = {"value": base64.b64encode(value).decode()}
                    if args.tier == "l2":
                        body["policy"] = {"l1_admission": "never"}
                    await setup.http("PUT", prefix + key, json.dumps(body).encode())
            for clients in args.clients:
                for pattern in args.patterns:
                    connections = await asyncio.gather(*(connect() for _ in range(clients)))
                    keys = list(fixture)

                    async def lane(lane_id, count, warm=False):
                        conn = connections[lane_id]
                        # Disjoint per-client key sets even when clients run at different rates.
                        choices = keys[lane_id::clients] if pattern == "distinct" else keys[:1]
                        samples = []
                        for i in range(count):
                            key = choices[i % len(choices)]
                            start = time.perf_counter_ns()
                            if args.tier == "redis":
                                data = await conn.redis(b"GET", (shape + key).encode())
                            else:
                                reply = json.loads(await conn.http("GET", prefix + key))
                                data = base64.b64decode(reply["value"], validate=True)
                            if fixture[key] != data:
                                raise ValueError(f"wrong bytes for {key}")
                            if not warm:
                                samples.append(time.perf_counter_ns() - start)
                        return samples

                    try:
                        await asyncio.gather(*(lane(i, 16, True) for i in range(clients)))
                        if args.tier != "redis":
                            initial_evictions = capacity_evictions((await setup.http("GET", "/metrics")).decode())
                        started_unix = time.time()
                        start = time.perf_counter_ns()
                        lanes = await asyncio.gather(*(lane(i, (args.ops + clients - 1 - i) // clients)
                                                      for i in range(clients)))
                        elapsed = time.perf_counter_ns() - start
                    finally:
                        await asyncio.gather(*(c.close() for c in connections))
                    samples = sorted(t for lane_samples in lanes for t in lane_samples)
                    n = len(samples)
                    result = dict(arm=args.arm, tier=args.tier, shape=shape, clients=clients,
                                  pattern=pattern, payload_bytes=args.bytes, verified=n,
                                  started_unix=started_unix, elapsed_ns=elapsed, ops_s=round(n * 1e9 / elapsed, 2),
                                  p99_ms=round(samples[math.ceil(.99 * n) - 1] / 1e6, 4))
                    if args.tier != "redis":
                        metrics = (await setup.http("GET", "/metrics")).decode()
                        result["capacity_evictions"] = capacity_evictions(metrics) - initial_evictions
                        for label in ("l1_entries", "l2_bytes_in_use"):
                            name = 'reddb_cache_blob_' + label + '{namespace="__all__"} '
                            result[label] = int(next(s[len(name):] for s in metrics.splitlines() if s.startswith(name)))
                        if args.tier == "l2" and (result["l1_entries"] or not result["l2_bytes_in_use"]):
                            raise ValueError(("L2 fixture was not cold in L1", result))
                        if args.tier == "l1" and result["l1_entries"] < len(fixture):
                            raise ValueError(("L1 fixture does not fit", result))
                    with open(args.output, "a", encoding="utf-8") as out:
                        out.write(json.dumps(result) + "\n")
                    print(json.dumps(result), flush=True)
    finally:
        await setup.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--tier", choices=("l1", "l2", "redis"), required=True)
    p.add_argument("--arm", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--ops", type=int, default=46000)
    p.add_argument("--bytes", type=int, default=4096)
    p.add_argument("--clients", type=int, nargs="+", default=[1, 8, 32])
    p.add_argument("--shapes", nargs="+", choices=["compressible", "raw"], default=["compressible", "raw"])
    p.add_argument("--patterns", nargs="+", choices=["distinct", "hot"], default=["distinct", "hot"])
    args = p.parse_args()
    if not all(1 <= clients <= 64 for clients in args.clients) or args.ops < max(args.clients):
        p.error("use 1 to 64 clients and at least one operation per client")
    if not 1 <= args.bytes <= 1024 * 1024:
        p.error("the HTTP cache supports values of 1 to 1048576 bytes in this benchmark")
    asyncio.run(run(args))
