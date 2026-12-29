from contextlib import suppress
import select
import socket
import socketserver
import threading
import time

try:
    import psutil
except ImportError:
    psutil = None

from harness.client import HOST, require


class Forward(socketserver.BaseRequestHandler):
    def handle(self):
        gate = self.server
        with gate.lock:
            if gate.blocked or gate.excluded(self.client_address):
                return
            gate.connections[self.request] = self.client_address
        try:
            with socket.create_connection((gate.host, gate.upstream), timeout=2) as upstream:
                upstream.settimeout(None)
                pair = [self.request, upstream]
                while True:
                    ready, _, _ = select.select(pair, [], [], 0.25)
                    if not ready:
                        if self.request.fileno() == -1 or gate.blocked:
                            return
                        continue
                    for source in ready:
                        chunk = source.recv(65536)
                        if not chunk:
                            return
                        if not gate.flow.wait(timeout=gate.flow_timeout):
                            raise RuntimeError("relay was never resumed")
                        if not gate._wait_delay(self.request, self.client_address):
                            return
                        if self.request.fileno() == -1:
                            return
                        if source is upstream and gate.drop_replies:
                            with gate.lock:
                                gate.dropped_reply_chunks += 1
                                gate.dropped_reply_bytes += len(chunk)
                            continue
                        (upstream if source is self.request else self.request).sendall(chunk)
        except (OSError, ValueError):
            return
        finally:
            with gate.lock:
                gate.connections.pop(self.request, None)


class Relay(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(
        self,
        upstream,
        *,
        host=HOST,
        delay_ms=0,
        drop_replies=False,
        flow_timeout=12,
    ):
        if delay_ms < 0:
            raise ValueError(f"delay_ms must be non-negative, got {delay_ms}")
        self.host = host
        self.upstream = upstream
        self.flow_timeout = flow_timeout
        self.lock = threading.Lock()
        self._cond = threading.Condition(self.lock)
        self.connections = {}
        self.failure = None
        self.blocked = False
        self.isolated = None
        self._default_delay_ms = float(delay_ms)
        self._default_drop_replies = bool(drop_replies)
        self.delay_ms = float(delay_ms)
        self.drop_replies = bool(drop_replies)
        self.dropped_reply_chunks = 0
        self.dropped_reply_bytes = 0
        self.flow = threading.Event()
        self.flow.set()
        super().__init__((host, 0), Forward)
        threading.Thread(target=self.serve_forever, args=(0.05,), daemon=True).start()

    def handle_error(self, request, client_address):
        self.failure = client_address
        super().handle_error(request, client_address)

    def excluded(self, address):
        if self.isolated is None:
            return False
        if psutil is None:
            raise RuntimeError("psutil is required for per-PID relay isolation")
        process = psutil.Process(self.isolated)
        tcp = getattr(process, "net_connections", None) or process.connections
        return any(c.laddr == address and c.raddr == self.server_address for c in tcp(kind="tcp"))

    def _wait_delay(self, stream, address):
        with self.lock:
            delay_ms = self.delay_ms
            if delay_ms <= 0:
                return not (stream.fileno() == -1 or self.blocked)
            deadline = time.monotonic() + (delay_ms / 1000.0)
            while True:
                if stream.fileno() == -1 or self.blocked or self.excluded(address):
                    return False
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return True
                self._cond.wait(timeout=remaining)

    def set_delay(self, delay_ms):
        if delay_ms < 0:
            raise ValueError(f"delay_ms must be non-negative, got {delay_ms}")
        with self.lock:
            self.delay_ms = float(delay_ms)
            self._cond.notify_all()

    def set_drop_replies(self, enabled):
        with self.lock:
            self.drop_replies = bool(enabled)
            self._cond.notify_all()

    def pause(self):
        self.flow.clear()

    def resume(self):
        self.flow.set()

    def isolate(self, pid):
        self.cut(isolated=pid)

    def cut(self, isolated=None):
        with self.lock:
            self.blocked = isolated is None
            self.isolated = isolated
            for stream, address in list(self.connections.items()):
                if self.blocked or self.excluded(address):
                    with suppress(OSError):
                        stream.shutdown(socket.SHUT_RDWR)
                    stream.close()
            self.flow.set()
            self._cond.notify_all()

    def heal(self):
        with self.lock:
            self.blocked = False
            self.isolated = None
            self.delay_ms = self._default_delay_ms
            self.drop_replies = self._default_drop_replies
            self.flow.set()
            self._cond.notify_all()

    def close(self):
        self.cut()
        self.shutdown()
        self.server_close()
        require(self.failure is None, "relay handler failed", self.failure)
