"""Qualify the original NetBird Management against an isolated loopback database.

Pass a Linux red executable with --red or --red-tls, or use --postgres-control. Requires Docker and
Python cryptography. All test identities and database state are disposable.
"""
import argparse
import base64
from contextlib import ExitStack
import ipaddress
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

MANAGEMENT = "netbirdio/management@sha256:608c638914440799bf811bed9642ded3ffbd1f4294b5d70c69e8ac8cf867ef2e"
PYTHON = "python@sha256:c5ba3deef00c7758561a0f03c26f44f10589263d40e732b8748e0d1f38f6dd89"
POSTGRES = "postgres:17.12-trixie"
ISSUER = "http://127.0.0.1:19100"


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def start(stack, *args):
    cid = docker("run", "-d", *args)
    stack.callback(subprocess.run, ["docker", "rm", "-fv", cid],
                   stdout=subprocess.DEVNULL, check=False)
    return cid


def mount(source, target):
    return f"type=bind,src={source},dst={target},readonly"


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def number(n):
    return b64(n.to_bytes((n.bit_length() + 7) // 8, "big"))


def identity(root):
    public = root / "jwks"
    public.mkdir()
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    parts = key.public_key().public_numbers()
    (public / "keys").write_text(json.dumps({"keys": [{
        "kty": "RSA", "kid": "local", "alg": "RS256", "use": "sig",
        "n": number(parts.n), "e": number(parts.e),
    }]}))
    now = int(time.time())
    claims = {"iss": ISSUER, "aud": "probe", "sub": "local-test-user",
              "email": "fixture@example.invalid", "email_verified": True,
              "iat": now - 3, "exp": now + 600}
    header = {"alg": "RS256", "kid": "local"}
    unsigned = b64(json.dumps(header).encode()) + "." + b64(json.dumps(claims).encode())
    signature = key.sign(unsigned.encode(), padding.PKCS1v15(), hashes.SHA256())
    (root / "token").write_text(unsigned + "." + b64(signature))


API = """
import json, time, urllib.error, urllib.request
def request(method, path, data=None):
    req = urllib.request.Request("http://127.0.0.1/api/" + path, method=method,
        data=json.dumps(data).encode() if data else None,
        headers={"Authorization": "Bearer " + open("/token").read(),
                 "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as res:
            body = res.read()
            return json.loads(body) if body else None
    except urllib.error.HTTPError as exc:
        body = exc.read().decode(errors="replace")
        raise RuntimeError(f"{method} /api/{path}: HTTP {exc.code}: {body}") from exc

accounts = request("GET", "accounts")
assert accounts, "expected an account for the signed identity"
assert request("GET", "reverse-proxies/clusters") == [], "expected an empty proxy cluster list"
group = request("POST", "groups", {"name": "RedDB local qualification", "peers": []})
assert any(item["id"] == group["id"] for item in request("GET", "groups"))
request("DELETE", "groups/" + group["id"])
assert all(item["id"] != group["id"] for item in request("GET", "groups")), "deleted group still listed"
networks = request("GET", "networks")
assert isinstance(networks, list), "expected a list of networks"
network = request("POST", "networks", {"name": "RedDB local qualification network"})
network_path = "networks/" + network["id"]
assert request("GET", network_path)["id"] == network["id"], "created network could not be read"
assert any(item["id"] == network["id"] for item in request("GET", "networks"))
request("DELETE", network_path)
print("Management API passed: account read, group CRUD, network listing, creation and read-back")
"""


def tls_credentials(root):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(timezone.utc)
    certificate = (x509.CertificateBuilder().subject_name(subject).issuer_name(subject)
                   .public_key(key.public_key()).serial_number(x509.random_serial_number())
                   .not_valid_before(now - timedelta(minutes=1)).not_valid_after(now + timedelta(days=1))
                   .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
                                  critical=False).sign(key, hashes.SHA256()))
    (root / "root.crt").write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    (root / "server.key").write_bytes(key.private_bytes(serialization.Encoding.PEM,
                                      serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    password = secrets.token_hex(24)
    (root / "database.env").write_text(f"REDDB_USERNAME=wiretest\nREDDB_PASSWORD={password}\n")
    dsn = f"postgres://wiretest:{password}@127.0.0.1:15432/reddb?sslmode=verify-full&sslrootcert=/root.crt&default_query_exec_mode=describe_exec"
    (root / "management.env").write_text(f"NETBIRD_STORE_ENGINE_POSTGRES_DSN={dsn}\n")


def qualify(red, tls=False, *, exercise=API, query_log=None):
    if tls and query_log:
        raise ValueError("SQL tracing requires the disposable plaintext loopback fixture")
    observations = []
    errors = []
    with tempfile.TemporaryDirectory(prefix="reddb-netbird-") as tmp, ExitStack() as stack:
        root = Path(tmp)
        identity(root)
        config = {"Stuns": [], "TURNConfig": {"Turns": []},
                  "Signal": {"Proto": "http", "URI": "127.0.0.1:19090"},
                  "DataDir": "/var/lib/netbird", "StoreConfig": {"Engine": "postgres"},
                  "DataStoreEncryptionKey": base64.b64encode(secrets.token_bytes(32)).decode(),
                  "HttpConfig": {"AuthIssuer": ISSUER, "AuthAudience": "probe",
                                 "AuthKeysLocation": ISSUER + "/keys"}}
        conf = root / "management.json"
        conf.write_text(json.dumps(config))
        server_options = []
        server_auth = ["--no-auth"]
        pg_port = 15433 if query_log else 15432
        dsn = f"postgres://reddb@127.0.0.1:{pg_port}/reddb?sslmode=disable&default_query_exec_mode=describe_exec"
        app_options = ["-e", "NETBIRD_STORE_ENGINE_POSTGRES_DSN=" + dsn]
        if tls:
            tls_credentials(root)
            server_options = ["--env-file", root / "database.env",
                              "-e", "REDDB_BOOTSTRAP_PRESET=production",
                              "-e", "REDDB_PG_AUTH_METHOD=scram-sha-256",
                              "-e", "REDDB_BOOTSTRAP_CERT_OUT=/data/bootstrap.pem",
                              "--mount", mount(root / "root.crt", "/root.crt"),
                              "--mount", mount(root / "server.key", "/server.key")]
            server_auth = ["--role", "primary", "--require-auth",
                           "--wire-tls-cert", "/root.crt", "--wire-tls-key", "/server.key"]
            app_options = ["--env-file", root / "management.env",
                           "--mount", mount(root / "root.crt", "/root.crt")]
        if red:
            # Give the Management query fan-out room to queue on small CI runners.
            db = start(stack, "--network", "none", "--tmpfs", "/data", "-w", "/data",
                       "--mount", mount(red.resolve(strict=True), "/red"), *server_options, "--entrypoint", "/red",
                       POSTGRES, "server", "--pg-bind", "127.0.0.1:15432",
                       "--http-bind", "127.0.0.1:0", "--wire-bind", "127.0.0.1:0",
                       "--grpc-bind", "127.0.0.1:0", "--http-max-handlers", "32",
                       *server_auth, "--no-log-file",
                       "--path", "/data/test.rdb")
        else:
            db = start(stack, "--network", "none", "--tmpfs", "/var/lib/postgresql/data",
                       "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "-e", "POSTGRES_USER=reddb",
                       "-e", "POSTGRES_DB=reddb", POSTGRES,
                       "-p", "15432", "-c", "listen_addresses=127.0.0.1")
        for _ in range(80):
            if subprocess.run(["docker", "exec", db, "pg_isready", "-h", "127.0.0.1",
                               "-p", "15432", "-U", "reddb"], stdout=subprocess.DEVNULL).returncode == 0:
                break
            time.sleep(.25)
        else:
            raise RuntimeError("database did not accept loopback connections")
        network = "container:" + db
        if query_log:
            query_log = query_log.resolve()
            query_log.touch(exist_ok=False)
            start(stack, "--network", network,
                  "--mount", mount(Path(__file__).with_name("proxy.py").resolve(), "/proxy.py"),
                  "--mount", f"type=bind,src={query_log},dst=/queries.jsonl",
                  "--entrypoint", "python", PYTHON, "/proxy.py", "--listen", "127.0.0.1:15433",
                  "--target", "127.0.0.1:15432", "--log", "/queries.jsonl", "--queries-only")
        issuer = start(stack, "--network", network, "--mount", mount(root / "jwks", "/jwks"),
                       "--entrypoint", "python", PYTHON, "-m", "http.server", "19100",
                       "--bind", "127.0.0.1", "--directory", "/jwks")
        # Management reads the signing keys on startup. Its HTTP listener
        # can be ready even if that initial fetch failed.
        check_keys = "from urllib.request import urlopen; urlopen('http://127.0.0.1:19100/keys', timeout=1).read()"
        for _ in range(40):
            ready = subprocess.run(["docker", "exec", issuer, "python", "-c", check_keys],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if ready.returncode == 0:
                break
            time.sleep(.25)
        else:
            raise RuntimeError("NetBird fixture signing keys did not become reachable")
        app = start(stack, "--network", network, "--volume", "/var/lib/netbird",
                    "--mount", mount(conf, "/etc/netbird/management.json"),
                    "-e", "NB_DISABLE_GEOLOCATION=true",
                    *app_options,
                    MANAGEMENT, "--log-file", "console", "--disable-anonymous-metrics",
                    "--disable-legacy-port")
        for restart in (False, True):
            if restart:
                docker("restart", app)
                print("Management restarted against the same database", flush=True)
            for _ in range(360 if tls else 90):
                if docker("inspect", "--format", "{{.State.Running}}", app) != "true":
                    logs = subprocess.run(["docker", "logs", app], stdout=subprocess.PIPE,
                                          stderr=subprocess.STDOUT, text=True).stdout
                    for line in logs.splitlines():
                        if "FATL" in line or "using Postgres store engine" in line:
                            print(line)
                    raise RuntimeError("Management exited during startup")
                check = subprocess.run(["docker", "exec", db, "bash", "-c",
                                        "exec 3<>/dev/tcp/127.0.0.1/80"],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                if check.returncode == 0:
                    break
                time.sleep(.5)
            else:
                subprocess.run(["docker", "logs", "--tail", "80", app], check=False)
                subprocess.run(["docker", "logs", "--tail", "40", db], check=False)
                raise RuntimeError("Management HTTP listener did not start")
            try:
                result = docker("run", "--rm", "--network", network,
                                "-e", "NB_TEST_PHASE=" + ("restart" if restart else "startup"),
                                "--mount", mount(root / "token", "/token"),
                                "--entrypoint", "python", PYTHON, "-c", exercise)
                observations.append(result)
                if exercise == API:
                    print(result)
            except subprocess.CalledProcessError:
                subprocess.run(["docker", "logs", "--tail", "140", app], check=False)
                subprocess.run(["docker", "logs", "--tail", "60", db], check=False)
                raise
        if query_log:
            logs = subprocess.run(["docker", "logs", app], stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, check=True, text=True).stdout
            errors = [line for line in logs.splitlines() if "SQLSTATE" in line]
    return observations, errors


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument("--red", type=Path)
    choice.add_argument("--postgres-control", action="store_true")
    choice.add_argument("--red-tls", type=Path, help="verify TLS and use SCRAM database authentication")
    args = parser.parse_args()
    qualify(args.red or args.red_tls, tls=args.red_tls is not None)
