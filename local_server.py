import http.client, json, os, pathlib, secrets, socket, struct, subprocess, time

def pick_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]

class Server:
    def __init__(self, binary, root):
        self.binary, self.root, self.process, self.log = pathlib.Path(binary), pathlib.Path(root), None, None
        self.username, self.password = "rc_root", secrets.token_urlsafe(24)

    def boot(self, args=(), extra=None):
        self.root.mkdir(parents=True, exist_ok=True)
        self.port = pick_port()
        env = {k: v for k, v in os.environ.items() if not k.startswith(("REDDB_", "RED_"))}
        env.update({"RED_BACKUP_ON_SHUTDOWN": "0", **(extra or {})})
        self.log = open(self.root / "server.log", "ab")
        self.process = subprocess.Popen([str(self.binary), "server", "--path", str(self.root / "data.rdb"), "--http",
                                         "--http-bind", f"127.0.0.1:{self.port}", *args], cwd=self.root, env=env,
                                        stdin=subprocess.DEVNULL, stdout=self.log, stderr=subprocess.STDOUT)
        end = time.monotonic() + 90
        while time.monotonic() < end:
            if self.process.poll() is not None:
                raise RuntimeError(f"server exited at start ({self.process.returncode}): " + self.tail())
            try:
                if self.request("GET", "/health", timeout=1)[0] in (200, 401, 403):
                    return
            except OSError:
                pass
            time.sleep(0.25)
        raise TimeoutError("server not ready in 90 seconds")

    def tail(self):
        return (self.root / "server.log").read_text(errors="replace")[-600:]

    def alive(self):
        return self.process.poll() is None

    def stop(self):
        if self.process and self.alive():
            self.process.terminate()
            try:
                self.process.wait(10)
            except subprocess.TimeoutExpired:
                self.process.kill(); self.process.wait(10)
        if self.log:
            self.log.close()

    def request(self, method, path, body=None, token=None, timeout=15):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        headers = {"Content-Type": "application/json", "Connection": "close"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        try:
            conn.request(method, path, None if body is None else json.dumps(body).encode(), headers)
            reply = conn.getresponse()
            return reply.status, reply.read(512 * 1024).decode(errors="replace")
        finally:
            conn.close()

    def login(self, username=None, password=None):
        status, text = self.request("POST", "/auth/login", {"username": username or self.username, "password": password or self.password})
        try:
            return status, json.loads(text).get("token")
        except ValueError:
            return status, None

def query(server, sql, token):
    return server.request("POST", "/query", {"query": sql}, token)

def _exact(sock, size):
    data = b""
    while len(data) < size:
        part = sock.recv(size - len(data))
        if not part:
            raise ConnectionError("closed")
        data += part
    return data

def frame(sock, kind, body, correlation):
    body = body if isinstance(body, bytes) else json.dumps(body).encode()
    sock.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, correlation) + body)

def response(sock):
    length, kind, _, _, _ = struct.unpack("<IBBHQ", _exact(sock, 16))
    return kind, _exact(sock, min(length, 1_000_000) - 16)

def grpc(port, method, body, bearer=None):
    """One unary call. `body`: None, a string or JSON for field 1. Returns status, message, reply."""
    from h2.config import H2Configuration
    from h2.connection import H2Connection
    from h2.events import DataReceived, ResponseReceived, StreamEnded, TrailersReceived

    message = b""
    if body is not None:
        data = (body if isinstance(body, str) else json.dumps(body)).encode()
        size, rest = b"", len(data)
        while rest > 127:
            size += bytes([rest & 127 | 128]); rest >>= 7
        message = bytes([10]) + size + bytes([rest]) + data
    with socket.create_connection(("127.0.0.1", port), timeout=15) as sock:
        sock.settimeout(15)
        h2 = H2Connection(config=H2Configuration(client_side=True, header_encoding="utf-8"))
        h2.initiate_connection()
        stream = h2.get_next_available_stream_id()
        headers = [(":method", "POST"), (":scheme", "http"), (":authority", f"127.0.0.1:{port}"),
                   (":path", f"/reddb.v1.RedDb/{method}"), ("content-type", "application/grpc"), ("te", "trailers")]
        if bearer:
            headers.append(("authorization", f"Bearer {bearer}"))
        h2.send_headers(stream, headers)
        h2.send_data(stream, bytes([0]) + struct.pack("!I", len(message)) + message, end_stream=True)
        sock.sendall(h2.data_to_send())
        found, reply, ended = {}, bytearray(), False
        while not ended:
            data = sock.recv(65535)
            if not data:
                raise EOFError("gRPC connection closed")
            for event in h2.receive_data(data):
                if isinstance(event, (ResponseReceived, TrailersReceived)):
                    found.update(event.headers)
                elif isinstance(event, DataReceived):
                    reply.extend(event.data)
                    h2.acknowledge_received_data(event.flow_controlled_length, event.stream_id)
                elif isinstance(event, StreamEnded):
                    ended = True
            sock.sendall(h2.data_to_send())
    return found.get("grpc-status"), found.get("grpc-message", ""), bytes(reply)
