"""ADR 0089 Step 4 live chaos qualification: mTLS cert rotation + rolling upgrade.

Two production-grade cluster drills:
1. ``step04.mtls_rotation``:
   Generates an ephemeral CA and per-node leaf certificates/keys via ``openssl``,
   boots a 3-node RF=3 cluster with TLS/mTLS listeners and outbound client TLS
   configured, commits baseline data, rotates leaf certificates on disk, sends
   ``SIGHUP`` to all 3 nodes while continuing live writes, injects a leader
   ``SIGKILL`` failover and restart, and verifies zero lost acknowledged writes,
   exact 3-node parity, and linearizability. Skips cleanly with a structured
   ADR 0089 ``EvidenceBundle`` if ``SIGHUP`` or ``openssl`` is unavailable.
2. ``step04.rolling_upgrade``:
   Accepts an optional ``--old-binary`` (via ``REDDB_CHAOS_OLD_BINARY`` or
   ``qualify.py --old-binary``; falls back to an N->N self-upgrade rolling
   restart when unset), boots a 3-node cluster on the starting binary, writes
   baseline rows, upgrades one node at a time (followers first, leader last)
   under continuous concurrent read/write traffic across leader transfer and
   range failover, and verifies exact 3-node parity and linearizability.
"""

from __future__ import annotations

from contextlib import ExitStack
import hashlib
import http.client
import os
from pathlib import Path
import random
import secrets
import shutil
import signal
import socket
import ssl
import subprocess
import threading
import time

from harness.client import HOST, NodeClient, ServerError, keys, port, require, wait
from harness.cluster import NODES, Cluster
from harness.journal import EvidenceBundle
from harness.linearizability import HistoryRecorder, check_linearizability
from harness.runner import Scenario

OLD_BINARY_ENV = "REDDB_CHAOS_OLD_BINARY"
STEP04_MTLS_TABLE = "mtls_rotation_probe"
STEP04_UPGRADE_TABLE = "rolling_upgrade_probe"
UPGRADE_KEY_LABELS = tuple(f"k{i}" for i in range(8))


def supports_sighup() -> bool:
    """Return True when the current platform supports POSIX SIGHUP."""
    return hasattr(signal, "SIGHUP")


def find_openssl() -> str | None:
    """Return the path to the openssl CLI executable, or None if unavailable."""
    return shutil.which("openssl")


def mtls_rotation_skip_reason(
    *,
    has_sighup: bool | None = None,
    openssl_bin: str | None = ...,  # type: ignore[assignment]
) -> str | None:
    """Return a structured skip reason if mTLS rotation prerequisites are absent."""
    sighup_ok = supports_sighup() if has_sighup is None else bool(has_sighup)
    if not sighup_ok:
        return (
            f"step04.mtls_rotation requires POSIX SIGHUP "
            f"(unsupported on platform {os.name!r})"
        )
    resolved_openssl = find_openssl() if openssl_bin is ... else openssl_bin
    if not resolved_openssl:
        return "step04.mtls_rotation requires the openssl CLI on PATH"
    return None


def resolve_old_binary(
    new_binary: Path | str,
    *,
    old_binary: Path | str | None = None,
    environ: dict[str, str] | os._Environ[str] | None = None,
    strict: bool = True,
) -> tuple[Path, bool]:
    """Resolve the starting binary for rolling upgrade and whether it is cross-version.

    Precedence:
      1. Explicit ``old_binary`` parameter
      2. ``REDDB_CHAOS_OLD_BINARY`` environment variable
      3. Fallback to ``new_binary`` (N->N self-upgrade)
    """
    env = os.environ if environ is None else environ
    target = Path(new_binary).resolve(strict=strict)
    raw_old: Path | str | None = old_binary
    if raw_old is None:
        env_val = env.get(OLD_BINARY_ENV, "").strip()
        if env_val:
            raw_old = env_val
    if raw_old is None:
        return target, False
    start = Path(raw_old).resolve(strict=strict)
    return start, start != target


def plan_rolling_upgrade_order(
    nodes: tuple[str, ...] | list[str],
    leader_id: str | None,
) -> tuple[str, ...]:
    """Return one-node-at-a-time upgrade order: followers first, leader last."""
    ordered = list(nodes)
    require(len(ordered) > 0, "rolling upgrade requires at least one node")
    if leader_id in ordered:
        followers = [node for node in ordered if node != leader_id]
        followers.append(leader_id)
        return tuple(followers)
    return tuple(ordered)


def cert_pem_sha256(cert_path: Path) -> str:
    """Compute lowercase SHA-256 hex digest of the leaf certificate in a PEM file."""
    pem_text = Path(cert_path).read_text(encoding="utf-8")
    der = ssl.PEM_cert_to_DER_cert(pem_text)
    return hashlib.sha256(der).hexdigest()


def _run_openssl(openssl_bin: str, args: list[str]) -> None:
    proc = subprocess.run(
        [openssl_bin, *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"openssl {' '.join(args)} failed (rc={proc.returncode}): {proc.stderr.strip()}"
        )


def generate_ephemeral_ca(
    pki_dir: Path,
    *,
    openssl_bin: str = "openssl",
    common_name: str = "reddb-step04-ephemeral-ca",
) -> tuple[Path, Path]:
    """Generate a self-signed ephemeral test CA certificate and private key."""
    pki_dir = Path(pki_dir)
    pki_dir.mkdir(parents=True, exist_ok=True)
    ca_cnf = pki_dir / "ca.cnf"
    ca_cert = pki_dir / "ca.pem"
    ca_key = pki_dir / "ca.key"
    ca_cnf.write_text(
        "[req]\n"
        "distinguished_name = dn\n"
        "x509_extensions = v3_ca\n"
        "prompt = no\n"
        "\n"
        "[dn]\n"
        f"CN = {common_name}\n"
        "\n"
        "[v3_ca]\n"
        "basicConstraints = critical,CA:TRUE\n"
        "keyUsage = critical,keyCertSign,cRLSign\n"
        "subjectKeyIdentifier = hash\n"
        "authorityKeyIdentifier = keyid:always,issuer\n",
        encoding="utf-8",
    )
    _run_openssl(
        openssl_bin,
        [
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(ca_key),
            "-out",
            str(ca_cert),
            "-days",
            "2",
            "-sha256",
            "-config",
            str(ca_cnf),
        ],
    )
    return ca_cert, ca_key


def issue_leaf_cert(
    pki_dir: Path,
    ca_cert: Path,
    ca_key: Path,
    name: str,
    *,
    generation: int = 1,
    dns_names: tuple[str, ...] = (),
    ip_addrs: tuple[str, ...] = ("127.0.0.1",),
    openssl_bin: str = "openssl",
) -> tuple[Path, Path, str]:
    """Issue and atomically install a CA-signed leaf cert + private key on disk."""
    pki_dir = Path(pki_dir)
    pki_dir.mkdir(parents=True, exist_ok=True)
    cert_path = pki_dir / f"{name}.pem"
    key_path = pki_dir / f"{name}.key"
    tmp_cert = pki_dir / f".{name}.gen{generation}.pem.tmp"
    tmp_key = pki_dir / f".{name}.gen{generation}.key.tmp"
    tmp_csr = pki_dir / f".{name}.gen{generation}.csr.tmp"
    leaf_cnf = pki_dir / f".{name}.gen{generation}.cnf"

    dedup_dns: list[str] = []
    for dns in (name, f"{name}.reddb.local", "localhost", *dns_names):
        if dns and dns not in dedup_dns:
            dedup_dns.append(dns)
    dedup_ips: list[str] = []
    for ip in ip_addrs:
        if ip and ip not in dedup_ips:
            dedup_ips.append(ip)

    alt_lines = [f"DNS.{idx} = {dns}" for idx, dns in enumerate(dedup_dns, start=1)]
    alt_lines.extend(f"IP.{idx} = {ip}" for idx, ip in enumerate(dedup_ips, start=1))

    leaf_cnf.write_text(
        "[req]\n"
        "distinguished_name = dn\n"
        "req_extensions = v3_leaf\n"
        "prompt = no\n"
        "\n"
        "[dn]\n"
        f"CN = {name}\n"
        "\n"
        "[v3_leaf]\n"
        "basicConstraints = critical,CA:FALSE\n"
        "keyUsage = critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage = serverAuth,clientAuth\n"
        "subjectAltName = @alt_names\n"
        "\n"
        "[alt_names]\n" + "\n".join(alt_lines) + "\n",
        encoding="utf-8",
    )

    serial_hex = f"0x{secrets.token_hex(12)}"
    try:
        _run_openssl(
            openssl_bin,
            [
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                str(tmp_key),
                "-out",
                str(tmp_csr),
                "-config",
                str(leaf_cnf),
            ],
        )
        _run_openssl(
            openssl_bin,
            [
                "x509",
                "-req",
                "-in",
                str(tmp_csr),
                "-CA",
                str(ca_cert),
                "-CAkey",
                str(ca_key),
                "-set_serial",
                serial_hex,
                "-out",
                str(tmp_cert),
                "-days",
                "2",
                "-sha256",
                "-extfile",
                str(leaf_cnf),
                "-extensions",
                "v3_leaf",
            ],
        )
        os.replace(tmp_key, key_path)
        os.replace(tmp_cert, cert_path)
    finally:
        for leftover in (tmp_csr, tmp_cert, tmp_key, leaf_cnf):
            if leftover.exists():
                leftover.unlink()

    return cert_path, key_path, cert_pem_sha256(cert_path)


def build_mtls_node_env(
    node_id: str,
    *,
    ca_cert: Path,
    node_cert: Path,
    node_key: Path,
    grpc_tls_port: int,
    http_tls_port: int,
    host: str = HOST,
) -> dict[str, str]:
    """Construct per-node TLS/mTLS server and outbound gRPC client environment variables."""
    del node_id
    return {
        "REDDB_GRPC_TLS_BIND": f"{host}:{grpc_tls_port}",
        "REDDB_GRPC_TLS_CERT": str(node_cert),
        "REDDB_GRPC_TLS_KEY": str(node_key),
        "REDDB_GRPC_TLS_CLIENT_CA": str(ca_cert),
        "REDDB_GRPC_CLIENT_CA": str(ca_cert),
        "REDDB_GRPC_CLIENT_CERT": str(node_cert),
        "REDDB_GRPC_CLIENT_KEY": str(node_key),
        "REDDB_GRPC_CLIENT_DOMAIN": "localhost",
        "REDDB_HTTP_TLS_BIND": f"{host}:{http_tls_port}",
        "REDDB_HTTP_TLS_CERT": str(node_cert),
        "REDDB_HTTP_TLS_KEY": str(node_key),
        "REDDB_HTTP_TLS_CLIENT_CA": str(ca_cert),
    }


def probe_mtls_tls_endpoint(
    host: str,
    tls_port: int,
    *,
    ca_cert: Path,
    client_cert: Path,
    client_key: Path,
    server_hostname: str = "localhost",
    timeout: float = 5.0,
) -> str:
    """Complete a live mTLS handshake against (host, tls_port) and return peer cert SHA-256."""
    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=str(ca_cert))
    context.load_cert_chain(certfile=str(client_cert), keyfile=str(client_key))
    with socket.create_connection((host, tls_port), timeout=timeout) as raw_sock:
        with context.wrap_socket(raw_sock, server_hostname=server_hostname) as tls_sock:
            peer_der = tls_sock.getpeercert(binary_form=True)
            require(peer_der is not None and len(peer_der) > 0, "missing server peer cert")
            return hashlib.sha256(peer_der).hexdigest()


def send_sighup(cluster: Cluster, node_id: str, *, journal_lock: threading.Lock | None = None) -> None:
    """Deliver POSIX SIGHUP to a running cluster node and log the event."""
    require(supports_sighup(), "SIGHUP unsupported on this platform")
    child = cluster.children.get(node_id)
    require(child is not None and child.poll() is None, "node not running for SIGHUP", node_id)
    child.send_signal(signal.SIGHUP)
    if journal_lock is not None:
        with journal_lock:
            cluster.journal.event("sighup_sent", node=node_id, pid=getattr(child, "pid", None))
    else:
        cluster.journal.event("sighup_sent", node=node_id, pid=getattr(child, "pid", None))


def _sql_escape(value: str) -> str:
    return value.replace("'", "''")


def _classify_server_error(error: ServerError) -> str:
    if (error.status, error.code) in (
        (503, "cluster_unavailable"),
        (421, "moved"),
    ):
        return "err"
    return "uncertain"


def _recorded_journal_write(
    cluster: Cluster,
    history: HistoryRecorder,
    *,
    client_id: str,
    node: str,
    key: int,
    value: str,
    journal_lock: threading.Lock | None = None,
    journal_kind: str = "insert",
    timeout: float = 10.0,
    allow_transient_error: bool = False,
) -> str:
    escaped = _sql_escape(value)
    if journal_kind == "insert":
        sql = (
            f"INSERT INTO {cluster.table} (id, payload) VALUES ({key}, '{escaped}') "
            "ON CONFLICT (id) DO NOTHING"
        )
    else:
        sql = (
            f"INSERT INTO {cluster.table} (id, payload) VALUES ({key}, '{escaped}') "
            "ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload"
        )
    client = NodeClient(node, cluster.ports[node][0])
    handle = history.invoke(client_id, key, "write", value=value, node=node)
    started = time.monotonic()

    def _log_journal(outcome: str, latency_ms: float, error: str | None = None) -> None:
        kwargs = dict(kind=journal_kind, latency_ms=latency_ms, node=node)
        if error is not None:
            kwargs["error"] = error
        if journal_lock is not None:
            with journal_lock:
                cluster.journal.record(key, value, outcome, **kwargs)
        else:
            cluster.journal.record(key, value, outcome, **kwargs)

    try:
        client.sql(sql, timeout=timeout)
    except ServerError as error:
        latency_ms = (time.monotonic() - started) * 1000.0
        outcome = _classify_server_error(error)
        history.complete(handle, outcome, error=str(error))
        _log_journal("rejected" if outcome == "err" else "uncertain", latency_ms, str(error))
        if not allow_transient_error:
            raise
        return outcome
    except (OSError, http.client.HTTPException, TimeoutError, ValueError) as error:
        latency_ms = (time.monotonic() - started) * 1000.0
        history.complete(handle, "uncertain", error=str(error))
        _log_journal("uncertain", latency_ms, str(error))
        if not allow_transient_error:
            raise
        return "uncertain"

    latency_ms = (time.monotonic() - started) * 1000.0
    history.complete(handle, "ok", observed=value)
    _log_journal("ack", latency_ms)
    return "ok"


def _recorded_read(
    client: NodeClient,
    table: str,
    history: HistoryRecorder,
    journal,
    *,
    client_id: str,
    key_label: object,
    sql_id: int,
    timeout: float = 5.0,
    journal_lock: threading.Lock | None = None,
) -> tuple[str, str | None]:
    handle = history.invoke(client_id, key_label, "read", node=client.node)
    started = time.monotonic()

    def _rec_latency() -> None:
        ms = (time.monotonic() - started) * 1000.0
        if journal_lock is not None:
            with journal_lock:
                journal.record_latency(ms)
        else:
            journal.record_latency(ms)

    try:
        reply = client.sql(
            f"SELECT id, payload FROM {table} WHERE id = {sql_id}",
            timeout=timeout,
        )
        _rec_latency()
        records = reply["result"]["records"]
        require(len(records) <= 1, "duplicate primary-key rows", client.node, key_label, records)
        observed = None if not records else records[0]["values"]["payload"]
        history.complete(handle, "ok", observed=observed)
        return "ok", observed
    except ServerError as error:
        _rec_latency()
        outcome = _classify_server_error(error)
        history.complete(handle, outcome, error=str(error))
        return outcome, None
    except (OSError, http.client.HTTPException, TimeoutError, ValueError) as error:
        _rec_latency()
        history.complete(handle, "uncertain", error=str(error))
        return "uncertain", None


def _single_client_rw_op(
    client: NodeClient,
    table: str,
    history: HistoryRecorder,
    journal,
    *,
    client_id: str,
    key_label: str,
    sql_id: int,
    kind: str,
    value: str | None = None,
    timeout: float = 2.5,
) -> tuple[str, str | None]:
    if kind == "read":
        return _recorded_read(
            client,
            table,
            history,
            journal,
            client_id=client_id,
            key_label=key_label,
            sql_id=sql_id,
            timeout=timeout,
        )
    assert value is not None
    handle = history.invoke(client_id, key_label, "write", value=value, node=client.node)
    started = time.monotonic()
    try:
        escaped = _sql_escape(value)
        client.sql(
            f"INSERT INTO {table} (id, payload) VALUES ({sql_id}, '{escaped}') "
            "ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload",
            timeout=timeout,
        )
        journal.record_latency((time.monotonic() - started) * 1000.0)
        history.complete(handle, "ok", observed=value)
        return "ok", value
    except ServerError as error:
        journal.record_latency((time.monotonic() - started) * 1000.0)
        outcome = _classify_server_error(error)
        history.complete(handle, outcome, error=str(error))
        return outcome, None
    except (OSError, http.client.HTTPException, TimeoutError, ValueError) as error:
        journal.record_latency((time.monotonic() - started) * 1000.0)
        history.complete(handle, "uncertain", error=str(error))
        return "uncertain", None


def mtls_rotation_drill(
    cluster: Cluster,
    *,
    pki_dir: Path,
    ca_cert: Path,
    ca_key: Path,
    client_cert: Path,
    client_key: Path,
    http_tls_ports: dict[str, int],
    initial_fingerprints: dict[str, str],
    openssl_bin: str,
    root: Path | None = None,
) -> dict:
    """Run live mTLS cert rotation + SIGHUP + leader SIGKILL failover drill."""
    history = HistoryRecorder()
    journal_lock = threading.Lock()

    for node in NODES:
        cluster.start(node)
    wait("election", lambda: cluster.agreed(initial=True))
    cluster.sql(
        NODES[0],
        f"CREATE TABLE {cluster.table} (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
    )
    state = cluster.converge()
    by_owner = {r["owner_id"]: r for r in state["ranges"].values()}
    require(set(by_owner) == set(NODES), "expected one range per data node", by_owner)

    # 1. Probe live mTLS listeners on all 3 nodes before rotation.
    served_before: dict[str, str] = {}
    for node in NODES:
        fp = wait(
            f"mTLS handshake on {node}",
            lambda n=node: probe_mtls_tls_endpoint(
                HOST,
                http_tls_ports[n],
                ca_cert=ca_cert,
                client_cert=client_cert,
                client_key=client_key,
            ),
            seconds=15,
        )
        require(
            fp == initial_fingerprints[node],
            "initial served cert mismatch",
            node,
            fp,
            initial_fingerprints[node],
        )
        served_before[node] = fp

    # 2. Commit baseline rows across all 3 range owners.
    leader = state["supervisor_leader_id"]
    survivors = tuple(n for n in NODES if n != leader)
    leader_span = by_owner[leader]
    rid = leader_span["range_id"]
    old_epoch = leader_span["ownership_epoch"]

    baseline_keys = [keys(by_owner[n], 2) for n in NODES]
    for node, node_keys in zip(NODES, baseline_keys):
        for key in node_keys:
            _recorded_journal_write(
                cluster,
                history,
                client_id="baseline",
                node=node,
                key=key,
                value=f"base-{node}-{key}",
                journal_lock=journal_lock,
            )
    cluster.converge()
    cluster.verify(NODES)

    # 3. Atomically rotate per-node leaf certificates on disk.
    rotated_fingerprints: dict[str, str] = {}
    for node in NODES:
        _, _, new_fp = issue_leaf_cert(
            pki_dir,
            ca_cert,
            ca_key,
            node,
            generation=2,
            openssl_bin=openssl_bin,
        )
        require(
            new_fp != initial_fingerprints[node],
            "rotated cert fingerprint did not change",
            node,
            new_fp,
        )
        rotated_fingerprints[node] = new_fp
    with journal_lock:
        cluster.journal.event(
            "mtls_certs_rotated_on_disk",
            before=initial_fingerprints,
            after=rotated_fingerprints,
        )

    # 4. Run continuous live writes during SIGHUP on all 3 nodes + leader SIGKILL failover.
    stop_writer = threading.Event()
    active_targets_lock = threading.Lock()
    active_targets: list[str] = list(NODES)
    writer_errors: list[BaseException] = []
    live_acks = {"count": 0}

    def _live_writer() -> None:
        next_key = 20_000
        idx = 0
        try:
            while not stop_writer.is_set():
                with active_targets_lock:
                    targets = list(active_targets)
                target = targets[idx % len(targets)]
                idx += 1
                next_key += 1
                outcome = _recorded_journal_write(
                    cluster,
                    history,
                    client_id="live-mtls-writer",
                    node=target,
                    key=next_key,
                    value=f"live-{next_key}",
                    journal_lock=journal_lock,
                    timeout=3.0,
                    allow_transient_error=True,
                )
                if outcome == "ok":
                    live_acks["count"] += 1
                time.sleep(0.04)
        except BaseException as exc:
            writer_errors.append(exc)

    writer_thread = threading.Thread(target=_live_writer, name="step04-mtls-writer", daemon=True)
    writer_thread.start()

    recovery_ms: float | None = None
    new_owner = leader
    new_epoch = old_epoch

    try:
        time.sleep(0.4)
        for node in NODES:
            send_sighup(cluster, node, journal_lock=journal_lock)
        time.sleep(0.6)
        for node in NODES:
            child = cluster.children.get(node)
            require(
                child is not None and child.poll() is None,
                "node exited after SIGHUP",
                node,
            )

        # Inject leader SIGKILL failover while continuing writes on the 2-of-3 quorum.
        with active_targets_lock:
            active_targets[:] = list(survivors)
        failover_started = time.monotonic()
        with journal_lock:
            cluster.journal.event(
                "leader_sigkill_after_sighup",
                leader=leader,
                rid=rid,
                old_epoch=old_epoch,
            )
        cluster.stop(leader, require_alive=True)

        def _survivors_promoted():
            agreed = cluster.agreed(survivors)
            if not agreed:
                return None
            if agreed["supervisor_leader_id"] == leader:
                return None
            current = agreed["ranges"][rid]
            if current["owner_id"] in survivors and current["ownership_epoch"] > old_epoch:
                return agreed
            return None

        promoted_state = wait("survivor promotion after leader SIGKILL", _survivors_promoted)
        recovery_ms = (time.monotonic() - failover_started) * 1000.0
        new_owner = promoted_state["ranges"][rid]["owner_id"]
        new_epoch = promoted_state["ranges"][rid]["ownership_epoch"]
        with journal_lock:
            cluster.journal.event(
                "leader_failover_promoted",
                old_leader=leader,
                new_leader=promoted_state["supervisor_leader_id"],
                rid=rid,
                new_owner=new_owner,
                old_epoch=old_epoch,
                new_epoch=new_epoch,
                recovery_ms=round(recovery_ms, 3),
            )

        # Keep writing through surviving quorum after failover, then rejoin former leader.
        time.sleep(0.8)
        cluster.start(leader)
        cluster.converge()
        with active_targets_lock:
            active_targets[:] = list(NODES)
        time.sleep(0.5)
    finally:
        stop_writer.set()
        writer_thread.join(timeout=15.0)

    require(not writer_thread.is_alive(), "live writer thread failed to exit cleanly")
    require(not writer_errors, "live writer raised unexpected exception", writer_errors)
    require(live_acks["count"] > 0, "expected acknowledged live writes during rotation/failover")

    # 5. Probe mTLS listeners post-rotation & confirm restarted leader serves rotated cert.
    served_after: dict[str, str] = {}
    for node in NODES:
        served_after[node] = wait(
            f"post-rotation mTLS handshake on {node}",
            lambda n=node: probe_mtls_tls_endpoint(
                HOST,
                http_tls_ports[n],
                ca_cert=ca_cert,
                client_cert=client_cert,
                client_key=client_key,
            ),
            seconds=15,
        )
    require(
        served_after[leader] == rotated_fingerprints[leader],
        "restarted former leader did not serve rotated leaf cert",
        served_after[leader],
        rotated_fingerprints[leader],
    )

    # 6. Post-recovery writes, exact 3-node parity, zero lost acks, and linearizability.
    for idx, node in enumerate(NODES):
        post_key = 40_000 + idx
        _recorded_journal_write(
            cluster,
            history,
            client_id="post-recovery",
            node=node,
            key=post_key,
            value=f"post-{node}-{post_key}",
        )
    cluster.converge()

    clients = {n: NodeClient(n, cluster.ports[n][0]) for n in NODES}
    for key in sorted(cluster.journal.operations):
        observed_by_node = {}
        for node in NODES:
            outcome, val = _recorded_read(
                clients[node],
                cluster.table,
                history,
                cluster.journal,
                client_id=f"parity-{node}",
                key_label=key,
                sql_id=key,
                timeout=10.0,
            )
            require(outcome == "ok", "post-recovery parity read failed", node, key, outcome)
            observed_by_node[node] = val
        first_val = observed_by_node[NODES[0]]
        for node in NODES[1:]:
            require(
                observed_by_node[node] == first_val,
                "post-rotation 3-node parity mismatch",
                key,
                observed_by_node,
            )

    lin_result = check_linearizability(history)
    history_path = None
    if root is not None:
        history_path = str(history.write_json(Path(root) / "history.json"))
    cluster.journal.event(
        "linearizability_checked",
        ok=lin_result.ok,
        checked_keys=lin_result.checked_keys,
        ops_checked=lin_result.ops_checked,
        violation=lin_result.violation,
    )
    require(lin_result.ok, "linearizability violation in step04.mtls_rotation", lin_result.violation)

    cluster.verify(NODES)
    cluster.audit()

    return {
        "skipped": False,
        "epochs": {"before": {rid: old_epoch}, "after": {rid: new_epoch}},
        "recovery_ms": recovery_ms,
        "metrics": {
            "killed_leader": leader,
            "promoted_owner": new_owner,
            "sighup_nodes": list(NODES),
            "live_acks_during_drill": live_acks["count"],
            "cert_fingerprints_before": served_before,
            "cert_fingerprints_rotated_disk": rotated_fingerprints,
            "cert_fingerprints_served_after": served_after,
            "history_summary": history.summary(),
            "history_path": history_path,
            "linearizability": lin_result.to_dict(),
        },
    }


def _build_upgrade_key_maps(by_owner: dict[str, dict]) -> tuple[dict[str, int], dict[str, int]]:
    """Choose disjoint baseline keys (1/node) and 8 contention keys across all 3 owners."""
    counts = (4, 4, 3)
    per_node = {node: keys(by_owner[node], count) for node, count in zip(NODES, counts)}
    baseline_map = {f"b{idx}": per_node[node][0] for idx, node in enumerate(NODES)}
    contention_ids: list[int] = []
    for node in NODES:
        contention_ids.extend(per_node[node][1:])
    require(
        len(contention_ids) == len(UPGRADE_KEY_LABELS)
        and len(set(contention_ids) | set(baseline_map.values()))
        == len(UPGRADE_KEY_LABELS) + len(baseline_map),
        "key overlap in rolling upgrade key selection",
        baseline_map,
        contention_ids,
    )
    return baseline_map, dict(zip(UPGRADE_KEY_LABELS, contention_ids))


def rolling_upgrade_drill(
    cluster: Cluster,
    *,
    start_binary: Path,
    target_binary: Path,
    is_cross_version: bool,
    root: Path | None = None,
    seed: int = 0,
    num_clients: int = 4,
) -> dict:
    """Upgrade a 3-node cluster one node at a time under live traffic and check linearizability."""
    history = HistoryRecorder()

    for node in NODES:
        cluster.start(node)
    wait("election", lambda: cluster.agreed(initial=True))
    cluster.sql(
        NODES[0],
        f"CREATE TABLE {cluster.table} (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
    )
    initial_state = cluster.converge()
    by_owner = {r["owner_id"]: r for r in initial_state["ranges"].values()}
    require(set(by_owner) == set(NODES), "expected one range per data node", by_owner)

    baseline_map, contention_map = _build_upgrade_key_maps(by_owner)
    clients = {n: NodeClient(n, cluster.ports[n][0]) for n in NODES}

    # 1. Write baseline sentinel rows on the starting binary.
    baseline_expected: dict[str, str] = {}
    for idx, (label, sql_id) in enumerate(baseline_map.items()):
        owner = NODES[idx]
        value = f"baseline-{label}-{sql_id}"
        outcome, _ = _single_client_rw_op(
            clients[owner],
            cluster.table,
            history,
            cluster.journal,
            client_id="baseline",
            key_label=label,
            sql_id=sql_id,
            kind="write",
            value=value,
            timeout=10.0,
        )
        require(outcome == "ok", "baseline write failed before rolling upgrade", label, outcome)
        baseline_expected[label] = value
    cluster.converge()

    epochs_before = {rid: span["ownership_epoch"] for rid, span in initial_state["ranges"].items()}
    upgrade_order = plan_rolling_upgrade_order(NODES, initial_state["supervisor_leader_id"])
    cluster.journal.event(
        "rolling_upgrade_planned",
        start_binary=str(start_binary),
        target_binary=str(target_binary),
        is_cross_version=is_cross_version,
        upgrade_order=list(upgrade_order),
    )

    # 2. Launch concurrent multi-client read/write workers across k0..k7.
    stop_event = threading.Event()
    worker_errors: list[tuple[str, BaseException]] = []
    worker_errors_lock = threading.Lock()

    def _worker(worker_idx: int) -> None:
        client_id = f"upgrade-client-{worker_idx}"
        rng = random.Random((seed or 0) * 1009 + worker_idx + 31)
        seq = 0
        try:
            while not stop_event.is_set():
                key_label = rng.choice(UPGRADE_KEY_LABELS)
                sql_id = contention_map[key_label]
                node = rng.choice(NODES)
                if rng.random() < 0.5:
                    seq += 1
                    _single_client_rw_op(
                        clients[node],
                        cluster.table,
                        history,
                        cluster.journal,
                        client_id=client_id,
                        key_label=key_label,
                        sql_id=sql_id,
                        kind="write",
                        value=f"u{worker_idx}-s{seq}",
                    )
                else:
                    _single_client_rw_op(
                        clients[node],
                        cluster.table,
                        history,
                        cluster.journal,
                        client_id=client_id,
                        key_label=key_label,
                        sql_id=sql_id,
                        kind="read",
                    )
                time.sleep(0.015)
        except BaseException as exc:
            with worker_errors_lock:
                worker_errors.append((client_id, exc))

    threads = [
        threading.Thread(target=_worker, args=(idx,), name=f"step04-upgrade-w{idx}", daemon=True)
        for idx in range(num_clients)
    ]
    for thread in threads:
        thread.start()

    per_node_recovery_ms: dict[str, float] = {}
    try:
        # Warmup traffic on the starting binary.
        time.sleep(0.8)

        # 3. Rolling one-node-at-a-time upgrade across followers and leader.
        for node in upgrade_order:
            survivors = tuple(n for n in NODES if n != node)
            pre_state = cluster.converge()
            owned_before = {
                rid: span["ownership_epoch"]
                for rid, span in pre_state["ranges"].items()
                if span["owner_id"] == node
            }
            was_leader = pre_state["supervisor_leader_id"] == node
            cluster.journal.event(
                "rolling_upgrade_node_stop",
                node=node,
                was_leader=was_leader,
                owned_ranges=owned_before,
            )

            failover_started = time.monotonic()
            cluster.stop(node, require_alive=True)

            def _quorum_failed_over():
                agreed = cluster.agreed(survivors)
                if not agreed:
                    return None
                if was_leader and agreed["supervisor_leader_id"] == node:
                    return None
                for rid, prev_epoch in owned_before.items():
                    current = agreed["ranges"][rid]
                    if current["owner_id"] not in survivors or current["ownership_epoch"] <= prev_epoch:
                        return None
                return agreed

            wait(f"quorum failover while upgrading {node}", _quorum_failed_over)
            node_recovery_ms = (time.monotonic() - failover_started) * 1000.0
            per_node_recovery_ms[node] = round(node_recovery_ms, 3)

            # Sustain live read/write traffic against the 2-of-3 quorum before restart.
            time.sleep(0.7)

            cluster.set_node_binary(node, target_binary)
            cluster.start(node)
            cluster.converge()
            cluster.journal.event(
                "rolling_upgrade_node_upgraded",
                node=node,
                binary=str(target_binary),
                recovery_ms=per_node_recovery_ms[node],
            )
            # Sustain mixed-version / post-upgrade 3-node traffic before next step.
            time.sleep(0.6)
    finally:
        stop_event.set()
        for thread in threads:
            thread.join(timeout=15.0)

    for thread in threads:
        require(not thread.is_alive(), "upgrade worker thread did not terminate", thread.name)
    require(not worker_errors, "upgrade worker thread raised unexpectedly", worker_errors)

    # 4. Final RF=3 convergence, baseline + contention 3-node parity, and linearizability.
    final_state = cluster.converge()
    epochs_after = {rid: span["ownership_epoch"] for rid, span in final_state["ranges"].items()}

    for label, sql_id in baseline_map.items():
        for node in NODES:
            outcome, observed = _recorded_read(
                clients[node],
                cluster.table,
                history,
                cluster.journal,
                client_id=f"baseline-final-{node}",
                key_label=label,
                sql_id=sql_id,
                timeout=10.0,
            )
            require(
                outcome == "ok" and observed == baseline_expected[label],
                "baseline key lost or altered across rolling upgrade",
                node,
                label,
                outcome,
                observed,
                baseline_expected[label],
            )

    per_node_final: dict[str, dict[str, str | None]] = {n: {} for n in NODES}
    for node in NODES:
        for label, sql_id in contention_map.items():
            outcome, observed = _recorded_read(
                clients[node],
                cluster.table,
                history,
                cluster.journal,
                client_id=f"final-{node}",
                key_label=label,
                sql_id=sql_id,
                timeout=10.0,
            )
            require(outcome == "ok", "final parity read failed", node, label, outcome)
            per_node_final[node][label] = observed

    baseline_node_view = per_node_final[NODES[0]]
    for node in NODES[1:]:
        require(
            per_node_final[node] == baseline_node_view,
            "post-upgrade 3-node parity mismatch",
            NODES[0],
            baseline_node_view,
            node,
            per_node_final[node],
        )

    summary = history.summary()
    require(
        summary["by_outcome"]["ok"] > 0 and summary["by_kind"]["write"] > 0,
        "rolling upgrade workload did not complete enough operations",
        summary,
    )

    lin_result = check_linearizability(history)
    history_path = None
    if root is not None:
        history_path = str(history.write_json(Path(root) / "history.json"))
    cluster.journal.event(
        "linearizability_checked",
        ok=lin_result.ok,
        checked_keys=lin_result.checked_keys,
        ops_checked=lin_result.ops_checked,
        violation=lin_result.violation,
    )
    require(
        lin_result.ok,
        "linearizability violation in step04.rolling_upgrade",
        lin_result.violation,
    )

    max_recovery_ms = max(per_node_recovery_ms.values()) if per_node_recovery_ms else None
    return {
        "epochs": {"before": epochs_before, "after": epochs_after},
        "recovery_ms": max_recovery_ms,
        "metrics": {
            "start_binary": str(start_binary),
            "target_binary": str(target_binary),
            "is_cross_version": is_cross_version,
            "upgrade_order": list(upgrade_order),
            "per_node_recovery_ms": per_node_recovery_ms,
            "key_count": len(UPGRADE_KEY_LABELS) + len(baseline_map),
            "num_clients": num_clients,
            "history_summary": summary,
            "history_path": history_path,
            "linearizability": lin_result.to_dict(),
        },
    }


def run_step04_mtls_rotation(binary, root, *, seed=None, commit=None):
    scenario_name = "step04.mtls_rotation"
    root_path = Path(root)
    skip_reason = mtls_rotation_skip_reason()
    if skip_reason is not None:
        bundle = EvidenceBundle(
            scenario=scenario_name,
            passed=True,
            topology={"nodes": list(NODES), "replication_factor": len(NODES)},
            policy={"requires_posix_sighup": True, "requires_openssl": True},
            commit=(
                commit
                or os.environ.get("REDDB_COMMIT")
                or os.environ.get("GITHUB_SHA")
                or "unknown"
            ),
            seed=seed,
            metrics={"skipped": True, "skip_reason": skip_reason},
        )
        bundle.write(root_path / "evidence.json")
        return bundle

    openssl_bin = find_openssl()
    assert openssl_bin is not None
    pki_dir = root_path / "pki"
    ca_cert, ca_key = generate_ephemeral_ca(pki_dir, openssl_bin=openssl_bin)
    client_cert, client_key, _ = issue_leaf_cert(
        pki_dir, ca_cert, ca_key, "chaos-client", generation=1, openssl_bin=openssl_bin
    )

    node_certs: dict[str, tuple[Path, Path]] = {}
    initial_fingerprints: dict[str, str] = {}
    for node in NODES:
        cert_path, key_path, fp = issue_leaf_cert(
            pki_dir, ca_cert, ca_key, node, generation=1, openssl_bin=openssl_bin
        )
        node_certs[node] = (cert_path, key_path)
        initial_fingerprints[node] = fp

    with ExitStack() as tls_ports_stack:
        grpc_tls_ports = {n: port(tls_ports_stack) for n in NODES}
        http_tls_ports = {n: port(tls_ports_stack) for n in NODES}

    node_env = {
        node: build_mtls_node_env(
            node,
            ca_cert=ca_cert,
            node_cert=node_certs[node][0],
            node_key=node_certs[node][1],
            grpc_tls_port=grpc_tls_ports[node],
            http_tls_port=http_tls_ports[node],
        )
        for node in NODES
    }

    with ExitStack() as stack:
        cluster = Cluster(
            binary,
            root_path,
            stack,
            cluster_id="step04-mtls-rotation",
            table=STEP04_MTLS_TABLE,
            node_env=node_env,
        )
        try:
            outcome = mtls_rotation_drill(
                cluster,
                pki_dir=pki_dir,
                ca_cert=ca_cert,
                ca_key=ca_key,
                client_cert=client_cert,
                client_key=client_key,
                http_tls_ports=http_tls_ports,
                initial_fingerprints=initial_fingerprints,
                openssl_bin=openssl_bin,
                root=root_path,
            )
        except BaseException as exc:
            bundle = EvidenceBundle.from_journal(
                scenario_name,
                cluster.journal,
                passed=False,
                topology=cluster.topology_metadata(),
                policy=cluster.policy_metadata(),
                commit=commit,
                seed=seed,
                error=str(exc),
            )
            bundle.write(root_path / "evidence.json")
            raise

        bundle = EvidenceBundle.from_journal(
            scenario_name,
            cluster.journal,
            passed=True,
            topology=cluster.topology_metadata(),
            policy=cluster.policy_metadata(),
            commit=commit,
            seed=seed,
            epochs=outcome.get("epochs"),
            recovery_ms=outcome.get("recovery_ms"),
            metrics=outcome.get("metrics"),
        )
        bundle.write(root_path / "evidence.json")
        return bundle


def run_step04_rolling_upgrade(binary, root, *, seed=None, commit=None, old_binary=None):
    scenario_name = "step04.rolling_upgrade"
    root_path = Path(root)
    target_binary = Path(binary).resolve(strict=True)
    start_binary, is_cross_version = resolve_old_binary(target_binary, old_binary=old_binary)

    with ExitStack() as stack:
        cluster = Cluster(
            target_binary,
            root_path,
            stack,
            cluster_id="step04-rolling-upgrade",
            table=STEP04_UPGRADE_TABLE,
            node_binaries={n: start_binary for n in NODES},
        )
        try:
            outcome = rolling_upgrade_drill(
                cluster,
                start_binary=start_binary,
                target_binary=target_binary,
                is_cross_version=is_cross_version,
                root=root_path,
                seed=seed or 0,
            )
        except BaseException as exc:
            bundle = EvidenceBundle.from_journal(
                scenario_name,
                cluster.journal,
                passed=False,
                topology=cluster.topology_metadata(),
                policy=cluster.policy_metadata(),
                commit=commit,
                seed=seed,
                error=str(exc),
            )
            bundle.write(root_path / "evidence.json")
            raise

        bundle = EvidenceBundle.from_journal(
            scenario_name,
            cluster.journal,
            passed=True,
            topology=cluster.topology_metadata(),
            policy=cluster.policy_metadata(),
            commit=commit,
            seed=seed,
            epochs=outcome.get("epochs"),
            recovery_ms=outcome.get("recovery_ms"),
            metrics=outcome.get("metrics"),
        )
        bundle.write(root_path / "evidence.json")
        return bundle


SCENARIOS = (
    Scenario(
        name="step04.mtls_rotation",
        suite="step04",
        case="mtls_rotation",
        description=(
            "Live mTLS cert rotation & SIGHUP reload across a 3-node RF=3 cluster "
            "with concurrent writes, leader SIGKILL failover, and exact parity"
        ),
        fn=run_step04_mtls_rotation,
        ci=False,
    ),
    Scenario(
        name="step04.rolling_upgrade",
        suite="step04",
        case="rolling_upgrade",
        description=(
            "Rolling one-node-at-a-time upgrade (N->N or --old-binary -> --binary) "
            "under continuous R/W traffic, leader transfer, and linearizability check"
        ),
        fn=run_step04_rolling_upgrade,
        ci=False,
    ),
)


def register_scenarios():
    return SCENARIOS
