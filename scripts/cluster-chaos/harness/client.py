import http.client
import json
import socket
import time

from blake3 import blake3


HOST = "127.0.0.1"


class ServerError(RuntimeError):
    def __init__(self, node, status, reply):
        super().__init__(node, status, reply)
        self.node = node
        self.status = status
        self.reply = reply
        self.code = reply.get("code") if isinstance(reply, dict) else None


def require(condition, *details):
    if not condition:
        raise AssertionError(details)


def wait(reason, probe, seconds=40, interval=0.1):
    end = time.monotonic() + seconds
    error = None
    while time.monotonic() < end:
        try:
            value = probe()
            if value:
                return value
        except (OSError, http.client.HTTPException, RuntimeError) as exc:
            error = exc
        time.sleep(interval)
    raise TimeoutError(reason) from error


def port(stack, host=HOST):
    listener = stack.enter_context(socket.socket())
    listener.bind((host, 0))
    return listener.getsockname()[1]


def hash_slot(key, total_slots=16384):
    return int.from_bytes(blake3(str(key).encode()).digest(length=8), "big") % total_slots


def keys(span, count, *, start=1, limit=10000):
    matches = []
    for key in range(start, limit):
        slot = hash_slot(key)
        if span["slot_start"] <= slot < span["slot_end"]:
            matches.append(key)
        if len(matches) == count:
            return matches
    raise AssertionError(("no keys", span))


def http_request(host, http_port, node, path, sql=None, *, timeout=None):
    effective_timeout = timeout if timeout is not None else (10 if sql else 2)
    con = http.client.HTTPConnection(host, http_port, timeout=effective_timeout)
    try:
        body = json.dumps(dict(query=sql)) if sql else None
        con.request("POST" if sql else "GET", path, body, {"Content-Type": "application/json"})
        response = con.getresponse()
        data = response.read()
        if response.status != 200:
            try:
                decoded = json.loads(data)
            except ValueError:
                decoded = {"raw": data.decode("utf-8", errors="replace")}
            raise ServerError(node, response.status, decoded)
        reply = json.loads(data)
        if sql and (reply.get("error") or reply.get("ok") is False or "result" not in reply):
            raise ServerError(node, response.status, reply)
        return reply
    finally:
        con.close()


class NodeClient:
    """Thin HTTP/SQL/topology client bound to one RedDB node endpoint."""

    def __init__(self, node, http_port, *, host=HOST):
        self.node = node
        self.http_port = http_port
        self.host = host

    def request(self, path, sql=None, *, timeout=None):
        return http_request(self.host, self.http_port, self.node, path, sql=sql, timeout=timeout)

    def sql(self, query, *, timeout=None):
        return self.request("/query", query, timeout=timeout)

    def health_ready(self):
        return self.request("/health/ready")

    def topology(self, table=None, *, cluster_id=None):
        path = f"/cluster/topology?collection={table}" if table else "/cluster/topology"
        state = self.request(path)
        require(state["node_id"] == self.node, self.node, state)
        if cluster_id is not None:
            require(state["cluster_id"] == cluster_id, self.node, state)
        if table is not None:
            state["ranges"] = {
                r["range_id"]: r for r in state["ranges"] if r["collection"] == table
            }
        return state
