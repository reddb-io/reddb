//! Integration tests for #1587 — first-boot self-bootstrap.
//!
//! These spawn the real `red` binary via `CARGO_BIN_EXE_red` so they
//! exercise the full `main()` boot path: a single `red server` on a
//! fresh volume with a bootstrap intent must create the paged vault in
//! place, apply the preset, and serve — no separate `red bootstrap` and
//! no "vault requires a paged database" abort.

#[allow(dead_code)]
mod support;

use std::fs::File;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const TEST_VAULT_PASSPHRASE: &str = "integration-test-vault-passphrase";

fn red_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_red"))
}

#[test]
fn official_dockerfiles_default_to_durable_authenticated_bootstrap() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for relative in [
        "Dockerfile",
        "docker/Dockerfile.release",
        "docker/Dockerfile.musl",
    ] {
        let contents = std::fs::read_to_string(root.join(relative)).expect("read Dockerfile");
        assert!(
            contents.contains("ENV REDDB_VAULT=true"),
            "{relative} must persist authentication in the vault"
        );
        assert!(
            contents.contains("ENV REDDB_BOOTSTRAP_PRESET=production"),
            "{relative} must fail closed until bootstrap credentials are supplied"
        );
        assert!(
            !contents.contains("ENV REDDB_VAULT=false"),
            "{relative} must not reopen bootstrap after restart"
        );
    }
}

/// Grab an OS-assigned free TCP port, then release it so the child can
/// bind it. Small TOCTOU window, acceptable for a test.
fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    listener.local_addr().expect("local_addr").port()
}

/// A spawned `red server` that is killed + reaped on drop, with its
/// stderr captured to a file for post-mortem assertions.
struct ServerChild {
    child: Child,
    stderr_path: PathBuf,
}

impl ServerChild {
    fn stderr(&self) -> String {
        std::fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }
}

impl Drop for ServerChild {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Spawn `red server` with a hermetic environment. `stderr_path` receives
/// the child's stderr so the caller can grep it after the child exits.
fn spawn_server(args: &[&str], stderr_path: &Path) -> ServerChild {
    let stderr_file = File::create(stderr_path).expect("create stderr file");
    let child = Command::new(red_binary())
        .args(args)
        .env_remove("REDDB_CERTIFICATE")
        .env_remove("REDDB_USERNAME")
        .env_remove("REDDB_PASSWORD")
        .env_remove("REDDB_USERNAME_FILE")
        .env_remove("REDDB_PASSWORD_FILE")
        .env_remove("REDDB_CERTIFICATE_FILE")
        .env_remove("REDDB_BOOTSTRAP_PRESET")
        .env_remove("REDDB_PRESET")
        .env_remove("REDDB_BOOTSTRAP_MANIFEST")
        .env_remove("REDDB_BOOTSTRAP_CERT_OUT")
        .env_remove("REDDB_VAULT")
        .env_remove("REDDB_VAULT_PASSPHRASE")
        .env_remove("REDDB_VAULT_PASSPHRASE_FILE")
        .env_remove("REDDB_AUTH")
        .env_remove("REDDB_REQUIRE_AUTH")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file))
        .spawn()
        .expect("spawn red server");
    ServerChild {
        child,
        stderr_path: stderr_path.to_path_buf(),
    }
}

/// Spawn `red server` like [`spawn_server`], but with `REDDB_CERTIFICATE_FILE`
/// pointed at `cert_file` so a reboot can unseal the existing vault from the
/// certificate written by an earlier `--bootstrap-cert-out` boot (issue #1589).
fn spawn_server_with_cert_file(args: &[&str], stderr_path: &Path, cert_file: &Path) -> ServerChild {
    let stderr_file = File::create(stderr_path).expect("create stderr file");
    let child = Command::new(red_binary())
        .args(args)
        .env_remove("REDDB_CERTIFICATE")
        .env_remove("REDDB_USERNAME")
        .env_remove("REDDB_PASSWORD")
        .env_remove("REDDB_USERNAME_FILE")
        .env_remove("REDDB_PASSWORD_FILE")
        .env("REDDB_CERTIFICATE_FILE", cert_file)
        .env_remove("REDDB_BOOTSTRAP_PRESET")
        .env_remove("REDDB_PRESET")
        .env_remove("REDDB_BOOTSTRAP_MANIFEST")
        .env_remove("REDDB_BOOTSTRAP_CERT_OUT")
        .env_remove("REDDB_VAULT")
        .env_remove("REDDB_VAULT_PASSPHRASE")
        .env_remove("REDDB_VAULT_PASSPHRASE_FILE")
        .env_remove("REDDB_AUTH")
        .env_remove("REDDB_REQUIRE_AUTH")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file))
        .spawn()
        .expect("spawn red server");
    ServerChild {
        child,
        stderr_path: stderr_path.to_path_buf(),
    }
}

/// Wait for a TCP listener. HTTP binds before opening the database, so HTTP
/// tests must use `wait_until_http_ready` instead of treating SYN as readiness.
fn wait_until_serving(server: &mut ServerChild, addr: &str, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(Some(_status)) = server.child.try_wait() {
            return false; // exited before serving — boot failed
        }
        if TcpStream::connect(addr).is_ok() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    false
}

fn http_ready(addr: &str, timeout: Duration) -> bool {
    let addr = addr.parse().expect("test socket address");
    let Ok(mut stream) = TcpStream::connect_timeout(&addr, timeout) else {
        return false;
    };
    stream.set_read_timeout(Some(timeout)).unwrap();
    stream.set_write_timeout(Some(timeout)).unwrap();
    if stream
        .write_all(b"GET /health/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .is_err()
    {
        return false;
    }
    // Read the entire status prefix, including when TCP splits the response.
    let mut status = [0_u8; 13];
    stream.read_exact(&mut status).is_ok() && matches!(&status, b"HTTP/1.1 200 " | b"HTTP/1.0 200 ")
}

fn wait_until_http_ready(server: &mut ServerChild, addr: &str, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(Some(_status)) = server.child.try_wait() {
            return false;
        }
        if http_ready(addr, Duration::from_millis(250)) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    false
}

#[test]
fn http_readiness_rejects_bound_socket_without_ready_service() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    // A listener accepts TCP handshakes even before an application handles it.
    assert!(TcpStream::connect(&addr).is_ok());
    assert!(!http_ready(&addr, Duration::from_millis(50)));
}

#[test]
fn http_readiness_requires_successful_health_response() {
    for (response, ready) in [
        ("HTTP/1.1 503 Unavailable\r\n", false),
        ("HTTP/1.1 200 OK\r\n", true),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let responder = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let expected =
                b"GET /health/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            let mut request = vec![0_u8; expected.len()];
            stream.read_exact(&mut request).unwrap();
            assert_eq!(&request, expected);
            stream.write_all(&response.as_bytes()[..6]).unwrap();
            stream.write_all(&response.as_bytes()[6..]).unwrap();
        });
        assert_eq!(http_ready(&addr, Duration::from_secs(2)), ready);
        responder.join().unwrap();
    }
}

/// Poll until `path` contains data (the spawned server is still alive), or
/// the process exits / the timeout elapses. Returns `true` only when the file
/// was written while the server was running. More robust than a bare TCP
/// probe: it ties the wait to the artifact under test and cannot be fooled
/// by a stale listener on the same ephemeral port.
fn wait_for_file(server: &mut ServerChild, path: &Path, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if std::fs::metadata(path).is_ok_and(|metadata| metadata.len() > 0) {
            return true;
        }
        if let Ok(Some(_status)) = server.child.try_wait() {
            return std::fs::metadata(path).is_ok_and(|metadata| metadata.len() > 0);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    std::fs::metadata(path).is_ok_and(|metadata| metadata.len() > 0)
}

/// Poll the server's stderr until it contains `needle` (proof the boot
/// reached that log line), the process exits, or the timeout elapses.
fn wait_for_stderr_contains(server: &mut ServerChild, needle: &str, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if server.stderr().contains(needle) {
            return true;
        }
        if let Ok(Some(_status)) = server.child.try_wait() {
            return server.stderr().contains(needle);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    server.stderr().contains(needle)
}

/// Wait for the process to exit, returning its exit code (or `None` on
/// timeout). Used by the negative test where boot must fail fast.
fn wait_for_exit(server: &mut ServerChild, timeout: Duration) -> Option<i32> {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(Some(status)) = server.child.try_wait() {
            return Some(status.code().unwrap_or(-1));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    None
}

/// A paged store carries either the `RDDB` magic at the start of page 0's
/// payload (after the 32-byte page header) or, in the zoned single-file
/// layout, the `RDBSBLK1` superblock magic at offset 0 (ADR 0038 §2). Either
/// in-file magic is the marker that the paged vault was created in place —
/// the `-hdr` sidecar that used to serve this role is retired.
fn paged_vault_created(db_path: &Path) -> bool {
    let Ok(mut file) = File::open(db_path) else {
        return false;
    };
    let mut header = [0_u8; 36];
    let Ok(bytes_read) = file.read(&mut header) else {
        return false;
    };
    (bytes_read >= 36 && header[32..36] == *b"RDDB")
        || (bytes_read >= 8 && header[0..8] == *b"RDBSBLK1")
}

/// Page 0 (or the superblock zone) is flushed by the engine's own cadence,
/// not synchronously with "serving" — poll instead of racing it.
fn wait_for_paged_vault(db_path: &Path) -> bool {
    for _ in 0..100 {
        if paged_vault_created(db_path) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    false
}

fn cloud_server_args<'a>(
    db_path: &'a str,
    http_addr: &'a str,
    head_pw: &'a str,
    customer_pw: &'a str,
) -> Vec<&'a str> {
    vec![
        "server",
        "--path",
        db_path,
        "--vault",
        "true",
        "--http",
        "--http-bind",
        http_addr,
        "--bootstrap-preset",
        "cloud",
        "--cloud-head-admin",
        "red_admin",
        "--cloud-head-admin-password-file",
        head_pw,
        "--customer-admin",
        "admin",
        "--customer-admin-password-file",
        customer_pw,
    ]
}

/// First boot on a fresh volume with a `cloud` bootstrap intent creates
/// the paged vault in place, applies the preset, and serves — and a
/// re-boot against the now-existing vault serves again without
/// re-bootstrapping (idempotent).
#[test]
fn first_boot_cloud_intent_creates_vault_then_idempotent_reboot() {
    let dir = support::temp_data_dir("first-boot-cloud");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let head_pw = dir.join("head.pw");
    let customer_pw = dir.join("customer.pw");
    std::fs::write(&head_pw, "head-secret\n").unwrap();
    std::fs::write(&customer_pw, "customer-secret\n").unwrap();
    let head_pw_s = head_pw.to_str().unwrap();
    let customer_pw_s = customer_pw.to_str().unwrap();
    let port = free_port();
    let http_addr = format!("127.0.0.1:{port}");
    let stderr_path = dir.join("server.stderr");

    // Sanity: the database does not exist yet.
    assert!(!db_path.exists(), "fresh volume precondition");

    let mut server = spawn_server_with_envs(
        &cloud_server_args(&db_path_str, &http_addr, head_pw_s, customer_pw_s),
        &stderr_path,
        &[("REDDB_VAULT_PASSPHRASE", TEST_VAULT_PASSPHRASE)],
    );

    let serving = wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        serving,
        "server never came up — first boot did not serve.\nstderr:\n{stderr}"
    );
    // Said while the database is opened, before the settings of the log are known.
    let log = server.stderr();
    let opening = log.find("probed backing filesystem");
    let started = log.find("telemetry initialised");
    assert!(opening.is_some() && opening < started, "{log}");
    assert!(
        !stderr.contains("vault requires a paged database"),
        "first boot must NOT abort at the vault gate.\nstderr:\n{stderr}"
    );
    // Windows byte-range locks prevent even a header read while the
    // writer owns the file. Reap it after readiness, before verification.
    #[cfg(windows)]
    drop(server);
    // The paged vault was created in place (operational-directory layout).
    assert!(
        wait_for_paged_vault(&db_path),
        "expected paged vault created in place ({} lacks the page-0/superblock magic).\nstderr:\n{stderr}",
        db_path.display()
    );
    #[cfg(not(windows))]
    drop(server);

    // ---- Idempotent re-boot against the now-existing paged vault. ----
    // If the preset were re-applied, re-creating the head/customer admins
    // would fail ("already exists") and boot would abort — so a clean
    // second serve is itself proof that the bootstrap-completed marker
    // short-circuited preset re-application (no re-bootstrap, no new cert).
    let stderr_path2 = dir.join("server2.stderr");
    let mut server2 = spawn_server_with_envs(
        &cloud_server_args(&db_path_str, &http_addr, head_pw_s, customer_pw_s),
        &stderr_path2,
        &[("REDDB_VAULT_PASSPHRASE", TEST_VAULT_PASSPHRASE)],
    );

    let serving2 = wait_until_http_ready(&mut server2, &http_addr, Duration::from_secs(30));
    let stderr2 = server2.stderr();
    assert!(
        serving2,
        "re-boot against the existing vault must serve without re-bootstrapping.\nstderr:\n{stderr2}"
    );
    assert!(
        !stderr2.contains("vault requires a paged database"),
        "re-boot must not abort at the vault gate.\nstderr:\n{stderr2}"
    );
}

/// No bootstrap intent + non-existent path keeps today's behaviour: the
/// vault gate aborts with a clear error rather than silently creating an
/// empty vault. (`--vault true` with no preset/credentials = no intent.)
#[test]
fn no_intent_fresh_path_keeps_vault_gate_error() {
    let dir = support::temp_data_dir("first-boot-no-intent");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let port = free_port();
    let http_addr = format!("127.0.0.1:{port}");
    let stderr_path = dir.join("server.stderr");

    let mut server = spawn_server(
        &[
            "server",
            "--path",
            &db_path_str,
            "--vault",
            "true",
            "--http",
            "--http-bind",
            &http_addr,
        ],
        &stderr_path,
    );

    // Without an intent the boot must fail fast at the vault gate — it
    // must exit non-zero and never come up as a listener.
    let code = wait_for_exit(&mut server, Duration::from_secs(15));
    let stderr = server.stderr();
    assert_eq!(
        code,
        Some(1),
        "no-intent fresh-path boot must exit 1 at the vault gate; stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("vault requires a paged database"),
        "expected the clear vault-gate error; stderr:\n{stderr}"
    );
    // No vault was silently created: the gate error above fires BEFORE any
    // bootstrap provisioning runs, and exit 1 proves the boot stopped there.
    // (A file-shape probe can no longer carry this property — the zoned
    // single-file layout writes its superblock zone on mere store creation,
    // vault or not.)
}

/// Issue #1589 — first boot with `--bootstrap-cert-out <path>` writes the
/// freshly minted unseal certificate to `<path>` without emitting it to
/// stdout/stderr. The written file is consumable via
/// `REDDB_CERTIFICATE_FILE` to unseal on a subsequent boot, and a re-boot
/// against the existing vault does not rewrite/churn the file.
#[test]
fn first_boot_cert_out_writes_cert_then_unseal_roundtrip_no_churn() {
    let dir = support::temp_data_dir("first-boot-cert-out");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let head_pw = dir.join("head.pw");
    let customer_pw = dir.join("customer.pw");
    std::fs::write(&head_pw, "head-secret\n").unwrap();
    std::fs::write(&customer_pw, "customer-secret\n").unwrap();
    let head_pw_s = head_pw.to_str().unwrap();
    let customer_pw_s = customer_pw.to_str().unwrap();
    let cert_out = dir.join("cert.pem");
    let cert_out_s = cert_out.to_str().unwrap();
    let port = free_port();
    let http_addr = format!("127.0.0.1:{port}");

    assert!(!db_path.exists(), "fresh volume precondition");
    assert!(
        !cert_out.exists(),
        "cert-out must not exist before first boot"
    );

    let mut cloud_with_cert_out =
        cloud_server_args(&db_path_str, &http_addr, head_pw_s, customer_pw_s);
    cloud_with_cert_out.push("--bootstrap-cert-out");
    cloud_with_cert_out.push(cert_out_s);

    // ---- First boot: mint the vault + write the certificate file. ----
    let stderr_path = dir.join("server.stderr");
    let mut server = spawn_server(&cloud_with_cert_out, &stderr_path);
    // The cert file is written during preset application, before listeners
    // come up; poll for it directly rather than probing the port.
    let wrote_cert = wait_for_file(&mut server, &cert_out, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        wrote_cert,
        "--bootstrap-cert-out file was not written.\nstderr:\n{stderr}"
    );
    assert!(
        wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(30)),
        "first boot did not reach its listener.\nstderr:\n{}",
        server.stderr()
    );
    drop(server); // kill + reap so Windows releases and flushes the DB file
    assert!(
        wait_for_paged_vault(&db_path),
        "first boot must create the paged vault in place.\nstderr:\n{stderr}"
    );

    // The certificate holds a usable 32-byte (64 hex chars) unseal cert.
    let cert_first = std::fs::read_to_string(&cert_out).expect("read cert-out");
    let cert_trimmed = cert_first.trim();
    assert_eq!(
        cert_trimmed.len(),
        64,
        "expected a 64-hex-char certificate, got {:?}",
        cert_trimmed
    );
    assert!(
        cert_trimmed.bytes().all(|b| b.is_ascii_hexdigit()),
        "certificate must be hex, got {:?}",
        cert_trimmed
    );
    let mtime_first = std::fs::metadata(&cert_out)
        .and_then(|m| m.modified())
        .expect("cert-out mtime");

    // ---- Round-trip + no churn: the saved certificate unseals the existing
    // vault while the unchanged bootstrap intent is ignored. Re-passing
    // --bootstrap-cert-out proves the completion marker prevents both preset
    // re-application and certificate replacement. ----
    let stderr_path2 = dir.join("server2.stderr");
    let mut server2 = spawn_server_with_cert_file(&cloud_with_cert_out, &stderr_path2, &cert_out);
    let serving2 = wait_until_http_ready(&mut server2, &http_addr, Duration::from_secs(30));
    let stderr2 = server2.stderr();
    assert!(
        serving2,
        "the written certificate must unseal without reapplying bootstrap.\nstderr:\n{stderr2}"
    );
    drop(server2);

    let cert_second = std::fs::read_to_string(&cert_out).expect("read cert-out after reboot");
    assert_eq!(
        cert_first, cert_second,
        "re-boot must not rewrite the cert-out file (content churned)"
    );
    let mtime_second = std::fs::metadata(&cert_out)
        .and_then(|m| m.modified())
        .expect("cert-out mtime after reboot");
    assert_eq!(
        mtime_first, mtime_second,
        "re-boot must not rewrite the cert-out file (mtime churned)"
    );
}

/// Issue #1592 — first-boot flags and idempotency are documented in
/// `red server --help`.
#[test]
fn server_help_documents_first_boot_flags_and_idempotency() {
    let output = Command::new(red_binary())
        .args(["server", "--help"])
        .stdin(Stdio::null())
        .output()
        .expect("run red server --help");
    let help = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        help.contains("--bootstrap-cert-out"),
        "red server --help must document --bootstrap-cert-out.\nhelp:\n{help}"
    );
    assert!(
        help.contains("manifest-driven first boot"),
        "red server --help must explain manifest-driven first boot.\nhelp:\n{help}"
    );
    assert!(
        help.contains("idempotent"),
        "red server --help must document idempotent re-boot behavior.\nhelp:\n{help}"
    );
    assert!(
        help.contains("REDDB_CERTIFICATE_FILE"),
        "red server --help must connect cert capture to REDDB_CERTIFICATE_FILE.\nhelp:\n{help}"
    );
}

/// Spawn `red server` like [`spawn_server`], but with extra env vars laid
/// over the hermetic baseline. Used to reproduce the release Docker
/// image's baked-in env defaults (e.g. `REDDB_WIRE_BIND_ADDR`).
fn spawn_server_with_envs(args: &[&str], stderr_path: &Path, envs: &[(&str, &str)]) -> ServerChild {
    spawn_server_in(Path::new("."), args, stderr_path, envs)
}

/// [`spawn_server_with_envs`] with `folder` as the server's current folder.
fn spawn_server_in(
    folder: &Path,
    args: &[&str],
    stderr_path: &Path,
    envs: &[(&str, &str)],
) -> ServerChild {
    let stderr_file = File::create(stderr_path).expect("create stderr file");
    let mut cmd = Command::new(red_binary());
    cmd.current_dir(folder)
        .args(args)
        .env_remove("REDDB_CERTIFICATE")
        .env_remove("REDDB_USERNAME")
        .env_remove("REDDB_PASSWORD")
        .env_remove("REDDB_USERNAME_FILE")
        .env_remove("REDDB_PASSWORD_FILE")
        .env_remove("REDDB_CERTIFICATE_FILE")
        .env_remove("REDDB_BOOTSTRAP_PRESET")
        .env_remove("REDDB_PRESET")
        .env_remove("REDDB_BOOTSTRAP_MANIFEST")
        .env_remove("REDDB_BOOTSTRAP_CERT_OUT")
        .env_remove("REDDB_VAULT")
        .env_remove("REDDB_VAULT_PASSPHRASE")
        .env_remove("REDDB_VAULT_PASSPHRASE_FILE")
        .env_remove("REDDB_AUTH")
        .env_remove("REDDB_REQUIRE_AUTH")
        .env_remove("REDDB_WIRE_BIND_ADDR");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file))
        .spawn()
        .expect("spawn red server");
    ServerChild {
        child,
        stderr_path: stderr_path.to_path_buf(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_password_bootstrap_rejects_sealed_and_wrong_password_restarts() {
    password_bootstrap_restart_contract(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_disk_residency_server_authenticates_and_recovers_after_restart() {
    password_bootstrap_restart_contract(true).await;
}

async fn password_bootstrap_restart_contract(bounded_disk_residency: bool) {
    use reddb_client::redwire::{Auth, ConnectOptions, RedWireClient};
    use reddb_client::ValueOut;

    let directory = tempfile::tempdir().expect("server directory");
    let path = directory.path().join("password.rdb");
    let path = path.to_str().expect("database path");
    let login_file = directory.path().join("login.pw");
    std::fs::write(&login_file, "synthetic-login-password").expect("login password file");
    let password = "minha senha arbitrária ' com espaços";
    for (phase, credential, should_serve) in [
        (0, password, true),
        (1, "wrong-password", false),
        (2, "", false),
        (3, password, true),
    ] {
        // Failed boots release their endpoints before the next phase. Reusing
        // those ports leaves a long window for another parallel test to claim
        // one, while endpoint identity is not part of this restart contract.
        let http = format!("127.0.0.1:{}", free_port());
        let wire_port = free_port();
        let wire = format!("127.0.0.1:{wire_port}");
        let mut args = vec![
            "server",
            "--path",
            path,
            "--vault",
            "true",
            "--http",
            "--http-bind",
            &http,
            "--wire-bind",
            &wire,
        ];
        if bounded_disk_residency {
            args.push("--bounded-disk-residency");
        }
        if phase == 0 {
            args.extend_from_slice(&[
                "--bootstrap-preset",
                "production",
                "--bootstrap-admin",
                "admin",
                "--bootstrap-admin-password-file",
                login_file.to_str().expect("password path"),
            ]);
        }
        let mut server = spawn_server_with_envs(
            &args,
            &directory.path().join(format!("phase-{phase}.stderr")),
            &[
                ("REDDB_AUTH", "true"),
                ("REDDB_MEMORY_BUDGET", "64MiB"),
                ("REDDB_VAULT_PASSPHRASE", credential),
                ("REDDB_VAULT_PASSPHRASE_FILE", ""),
            ],
        );
        let serving = wait_until_serving(&mut server, &wire, Duration::from_secs(30));
        assert_eq!(serving, should_serve, "phase {phase}: {}", server.stderr());
        if !should_serve {
            assert!(!server
                .child
                .try_wait()
                .expect("failed startup status")
                .expect("startup must exit")
                .success());
            assert!(
                server.stderr().contains("vault"),
                "phase {phase}: {}",
                server.stderr()
            );
            continue;
        }
        let mut client = tokio::time::timeout(
            Duration::from_secs(10),
            RedWireClient::connect(ConnectOptions::new("127.0.0.1", wire_port).with_auth(
                Auth::Basic {
                    user: "admin".into(),
                    pass: "synthetic-login-password".into(),
                },
            )),
        )
        .await
        .expect("login deadline")
        .expect("real server login");
        let (sql, expected) = if phase == 0 {
            client
                .query("CREATE VAULT app")
                .await
                .expect("server vault");
            client
                .query("VAULT PUT app.token = 'synthetic-persisted-value'")
                .await
                .expect("server secret write");
            ("SELECT $secrets.app.token AS value", "***")
        } else {
            ("VAULT REVEAL app.token", "synthetic-persisted-value")
        };
        let result = tokio::time::timeout(Duration::from_secs(10), client.query(sql))
            .await
            .expect("query deadline")
            .expect("server secret query");
        assert_eq!(
            result.rows[0]
                .iter()
                .find(|(name, _)| name == "value")
                .map(|(_, value)| value),
            Some(&ValueOut::String(expected.into()))
        );
        if bounded_disk_residency {
            if phase == 0 {
                client
                    .query("CREATE TABLE durable_rows (id INT)")
                    .await
                    .expect("create disk-backed table");
                client
                    .query("INSERT INTO durable_rows (id) VALUES (42)")
                    .await
                    .expect("acknowledged write");
            }
            let rows = client
                .query("SELECT id FROM durable_rows")
                .await
                .expect("read after authentication");
            assert_eq!(rows.rows.len(), 1);
            assert_eq!(
                rows.rows[0]
                    .iter()
                    .find(|(name, _)| name == "id")
                    .map(|(_, value)| value),
                Some(&ValueOut::Integer(42))
            );
        }
        client.close().await.expect("close server client");
    }
}

/// reddb-io/rio-lair#255 catch-22 regression — a static cloud-init config
/// points `REDDB_CERTIFICATE_FILE` at the SAME path as
/// `--bootstrap-cert-out` on EVERY boot. On the very first boot the file
/// does not exist yet (the bootstrap that mints it hasn't run), so the
/// `*_FILE` expansion at the top of `main()` must degrade to "no cert
/// yet" instead of `exit(2)`; the boot then self-bootstraps and writes
/// the file. On the next boot the file exists and unseals the vault —
/// one immutable config serves both boots.
#[test]
fn first_boot_tolerates_cert_file_env_pointing_at_absent_bootstrap_cert_out() {
    let dir = support::temp_data_dir("first-boot-cert-catch22");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let head_pw = dir.join("head.pw");
    let customer_pw = dir.join("customer.pw");
    std::fs::write(&head_pw, "head-secret\n").unwrap();
    std::fs::write(&customer_pw, "customer-secret\n").unwrap();
    let head_pw_s = head_pw.to_str().unwrap();
    let customer_pw_s = customer_pw.to_str().unwrap();
    let cert_out = dir.join("bootstrap-cert");
    let cert_out_s = cert_out.to_str().unwrap();
    let port = free_port();
    let http_addr = format!("127.0.0.1:{port}");

    assert!(!db_path.exists(), "fresh volume precondition");
    assert!(
        !cert_out.exists(),
        "cert file must not exist on first boot (that IS the catch-22)"
    );

    let mut args = cloud_server_args(&db_path_str, &http_addr, head_pw_s, customer_pw_s);
    args.push("--bootstrap-cert-out");
    args.push(cert_out_s);

    // ---- First boot: env points at the not-yet-existing file. ----
    let stderr_path = dir.join("server.stderr");
    let mut server = spawn_server_with_cert_file(&args, &stderr_path, &cert_out);
    let serving = wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        serving,
        "first boot must serve despite REDDB_CERTIFICATE_FILE pointing at a \
         not-yet-written --bootstrap-cert-out path.\nstderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("failed to expand REDDB_CERTIFICATE_FILE"),
        "the *_FILE expansion must not abort on the missing cert file.\nstderr:\n{stderr}"
    );
    assert!(
        wait_for_file(&mut server, &cert_out, Duration::from_secs(10)),
        "self-bootstrap must write the cert to --bootstrap-cert-out.\nstderr:\n{stderr}"
    );
    drop(server); // kill + reap

    // ---- Second boot: SAME config, file now exists → unseal. ----
    let stderr_path2 = dir.join("server2.stderr");
    let mut server2 = spawn_server_with_cert_file(&args, &stderr_path2, &cert_out);
    let serving2 = wait_until_http_ready(&mut server2, &http_addr, Duration::from_secs(30));
    let stderr2 = server2.stderr();
    assert!(
        serving2,
        "second boot with the identical static config must unseal and serve.\nstderr:\n{stderr2}"
    );
    assert!(
        !stderr2.contains("no vault certificate"),
        "second boot must consume the written cert file.\nstderr:\n{stderr2}"
    );
}

/// reddb-io/rio-lair#255 port-collision regression — the release Docker
/// image bakes `REDDB_WIRE_BIND_ADDR=0.0.0.0:5050`, so a container run
/// with `--wire-tls-bind` on the same port (and no `--wire-bind`) used to
/// boot an env-derived PLAINTEXT listener that won the port and
/// non-fatally killed the TLS listener. The explicit TLS flag must own
/// the port: the plaintext default is suppressed and the TLS listener
/// comes up.
// Issue #2055: with `--http-bind` and no gRPC the server bootstrap detects the
// HTTP-only shape, which attaches the wire listeners (plaintext + TLS) to its
// node like the gRPC-only and dual shapes do. Before the fix neither wire
// listener came up in the HTTP-only path while `red.rs` still suppressed the
// env-derived plaintext default, orphaning the port.
#[test]
fn wire_tls_flag_owns_port_over_env_plaintext_default() {
    let dir = support::temp_data_dir("wire-tls-owns-port");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let head_pw = dir.join("head.pw");
    let customer_pw = dir.join("customer.pw");
    std::fs::write(&head_pw, "head-secret\n").unwrap();
    std::fs::write(&customer_pw, "customer-secret\n").unwrap();
    let head_pw_s = head_pw.to_str().unwrap();
    let customer_pw_s = customer_pw.to_str().unwrap();
    let http_port = free_port();
    let http_addr = format!("127.0.0.1:{http_port}");
    let wire_port = free_port();
    let wire_tls_addr = format!("127.0.0.1:{wire_port}");
    let env_wire_addr = format!("0.0.0.0:{wire_port}");

    let mut args = cloud_server_args(&db_path_str, &http_addr, head_pw_s, customer_pw_s);
    // No --wire-tls-cert/key: the listener auto-generates a self-signed
    // cert (opted into via `RED_WIRE_TLS_DEV`) — the collision under test
    // is independent of the material.
    args.extend_from_slice(&["--wire-tls-bind", &wire_tls_addr]);

    let stderr_path = dir.join("server.stderr");
    let mut server = spawn_server_with_envs(
        &args,
        &stderr_path,
        &[
            ("REDDB_WIRE_BIND_ADDR", env_wire_addr.as_str()),
            ("RED_WIRE_TLS_DEV", "1"),
            ("REDDB_VAULT_PASSPHRASE", TEST_VAULT_PASSPHRASE),
        ],
    );
    let tls_online = wait_until_serving(&mut server, &wire_tls_addr, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        tls_online,
        "the TLS wire listener must come up on the contested port.\nstderr:\n{stderr}"
    );
    assert!(
        stderr.contains("suppressing the plaintext wire listener"),
        "the env-derived plaintext default must be suppressed with a warning.\nstderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("Address already in use"),
        "no listener may lose the port to a plaintext/TLS collision.\nstderr:\n{stderr}"
    );
}

/// reddb-io/rio-lair#255 silent-degradation regression — `--wire-tls-bind`
/// is always operator-explicit, so per the #545 readiness contract a
/// failed bind must be FATAL. Before this fix the failure was a
/// `tracing::error!` inside a spawned task: the server kept serving HTTP
/// (looking healthy) while the customer-facing TLS port was dead.
#[test]
fn explicit_wire_tls_bind_failure_is_fatal() {
    let dir = support::temp_data_dir("wire-tls-bind-fatal");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let head_pw = dir.join("head.pw");
    let customer_pw = dir.join("customer.pw");
    std::fs::write(&head_pw, "head-secret\n").unwrap();
    std::fs::write(&customer_pw, "customer-secret\n").unwrap();
    let head_pw_s = head_pw.to_str().unwrap();
    let customer_pw_s = customer_pw.to_str().unwrap();
    let http_port = free_port();
    let http_addr = format!("127.0.0.1:{http_port}");

    // Hold the port so the child's TLS bind loses.
    let blocker = TcpListener::bind("127.0.0.1:0").expect("bind blocker");
    let wire_tls_addr = blocker.local_addr().expect("blocker addr").to_string();
    // Add a gRPC bind so dispatch lands in the multi-transport path that
    // spawns the wire listeners alongside HTTP/gRPC (the production shape).
    let grpc_port = free_port();
    let grpc_addr = format!("127.0.0.1:{grpc_port}");

    let mut args = cloud_server_args(&db_path_str, &http_addr, head_pw_s, customer_pw_s);
    args.extend_from_slice(&[
        "--grpc",
        "--grpc-bind",
        &grpc_addr,
        "--wire-tls-bind",
        &wire_tls_addr,
    ]);

    let stderr_path = dir.join("server.stderr");
    // Opt into self-signed dev certs so TLS config resolves and the boot
    // reaches the bind — the stage this test targets.
    let mut server = spawn_server_with_envs(
        &args,
        &stderr_path,
        &[
            ("RED_WIRE_TLS_DEV", "1"),
            ("REDDB_VAULT_PASSPHRASE", TEST_VAULT_PASSPHRASE),
        ],
    );
    let exit = wait_for_exit(&mut server, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        matches!(exit, Some(code) if code != 0),
        "a lost explicit --wire-tls-bind must exit the boot non-zero, got {exit:?}.\nstderr:\n{stderr}"
    );
    assert!(
        stderr.contains("wire-tls listener bind"),
        "the fatal error must name the failed wire-tls bind.\nstderr:\n{stderr}"
    );
    drop(blocker);
}

/// Issue #2055 — the DaaS provisioning shape: the release container image
/// bakes `REDDB_WIRE_BIND_ADDR=0.0.0.0:5050`, and a run with `--http-bind`
/// and no gRPC used to route to an HTTP-only runner that never spawned any
/// wire listener. The env-derived plaintext RedWire listener must come up in
/// the HTTP-only path and accept a connection on its port.
#[test]
fn http_only_env_plaintext_wire_listener_accepts_connections() {
    let dir = support::temp_data_dir("http-only-env-wire");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let head_pw = dir.join("head.pw");
    let customer_pw = dir.join("customer.pw");
    std::fs::write(&head_pw, "head-secret\n").unwrap();
    std::fs::write(&customer_pw, "customer-secret\n").unwrap();
    let head_pw_s = head_pw.to_str().unwrap();
    let customer_pw_s = customer_pw.to_str().unwrap();
    let http_port = free_port();
    let http_addr = format!("127.0.0.1:{http_port}");
    let wire_port = free_port();
    let wire_addr = format!("127.0.0.1:{wire_port}");

    // HTTP-only dispatch (no gRPC bind), plaintext wire taken from the
    // baked-in container env var — exactly the shape that used to vanish.
    let args = cloud_server_args(&db_path_str, &http_addr, head_pw_s, customer_pw_s);
    let stderr_path = dir.join("server.stderr");
    let mut server = spawn_server_with_envs(
        &args,
        &stderr_path,
        &[
            ("REDDB_WIRE_BIND_ADDR", wire_addr.as_str()),
            ("REDDB_VAULT_PASSPHRASE", TEST_VAULT_PASSPHRASE),
        ],
    );

    let serving = wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        serving,
        "HTTP-only boot with an env plaintext wire default must serve.\nstderr:\n{stderr}"
    );
    // The plaintext RedWire listener must accept a connection on its port.
    let wire_up = wait_until_serving(&mut server, &wire_addr, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        wire_up,
        "the env-derived plaintext RedWire listener must accept a connection \
         on {wire_addr} in the HTTP-only path.\nstderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("Address already in use"),
        "no listener may lose the wire port to a collision.\nstderr:\n{stderr}"
    );
}

/// A database can be named without a folder (B-303): the server creates it in
/// the current folder, saves it there and opens it again.
#[test]
fn server_accepts_a_database_file_name_without_a_folder() {
    let dir = support::temp_data_dir("bare-file-name");
    for boot in 1..=2 {
        let http_addr = format!("127.0.0.1:{}", free_port());
        let args = [
            "server",
            "--path",
            "data.rdb",
            "--no-log-file",
            "--http",
            "--http-bind",
            &http_addr,
        ];
        let stderr_path = dir.join(format!("boot-{boot}.stderr"));
        let mut server = spawn_server_in(&dir, &args, &stderr_path, &[]);
        assert!(
            wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(60)),
            "boot {boot} must serve; stderr:\n{}",
            server.stderr()
        );
        assert!(dir.join("data.rdb").is_file());

        let run = |sql: &str| {
            let body = serde_json::json!({ "query": sql }).to_string();
            let (status, text) = http_post(&http_addr, "/query", None, &body);
            assert_eq!(status, 200, "boot {boot}, {sql}: {text}");
            text
        };
        if boot == 1 {
            run("CREATE TABLE notes (id INTEGER)");
        }
        run(&format!("INSERT INTO notes (id) VALUES ({boot})"));
        let count = run("SELECT COUNT(*) AS total FROM notes");
        let count: serde_json::Value = serde_json::from_str(&count).expect("json answer");
        assert_eq!(
            count["result"]["records"][0]["values"]["total"], boot,
            "{count}"
        );
        let (status, text) = http_post(&http_addr, "/checkpoint", None, "");
        assert_eq!(status, 200, "boot {boot}: {text}");
    }
}

/// Issue #2055 (acceptance) — the HTTP-only path must record the wire
/// transport in `TransportReadiness`, the same `active("wire", …)` state the
/// dual shape records, so the HTTP `/health` snapshot enumerates it
/// as ready rather than silently omitting a live listener.
#[test]
fn http_only_reports_wire_transport_ready_on_health() {
    let dir = support::temp_data_dir("http-only-wire-ready");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let head_pw = dir.join("head.pw");
    let customer_pw = dir.join("customer.pw");
    std::fs::write(&head_pw, "head-secret\n").unwrap();
    std::fs::write(&customer_pw, "customer-secret\n").unwrap();
    let head_pw_s = head_pw.to_str().unwrap();
    let customer_pw_s = customer_pw.to_str().unwrap();
    let http_port = free_port();
    let http_addr = format!("127.0.0.1:{http_port}");
    let wire_port = free_port();
    let wire_addr = format!("127.0.0.1:{wire_port}");

    // Explicit `--wire-bind` alongside `--http-bind`, no gRPC.
    let mut args = cloud_server_args(&db_path_str, &http_addr, head_pw_s, customer_pw_s);
    args.extend_from_slice(&["--wire-bind", &wire_addr]);
    let stderr_path = dir.join("server.stderr");
    let mut server = spawn_server_with_envs(
        &args,
        &stderr_path,
        &[("REDDB_VAULT_PASSPHRASE", TEST_VAULT_PASSPHRASE)],
    );

    let serving = wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        serving,
        "HTTP-only boot with --wire-bind must serve.\nstderr:\n{stderr}"
    );

    // `/health` is public; its `transport_listeners.active` must list the
    // wire transport as an explicit, ready listener.
    let body = ureq::get(&format!("http://{http_addr}/health"))
        .call()
        .expect("GET /health")
        .body_mut()
        .read_to_string()
        .expect("read /health body");
    let health: serde_json::Value = serde_json::from_str(&body).expect("parse /health json");
    let active = health["transport_listeners"]["active"]
        .as_array()
        .expect("transport_listeners.active array");
    let wire = active
        .iter()
        .find(|entry| entry["transport"] == "wire")
        .unwrap_or_else(|| {
            panic!("HTTP-only /health must report the wire transport ready; got {body}")
        });
    assert_eq!(
        wire["bind_addr"], wire_addr,
        "the ready wire listener must report its bind address.\n/health: {body}"
    );
    assert_eq!(
        wire["explicit"], true,
        "an explicit --wire-bind must be recorded as explicit.\n/health: {body}"
    );
}

// ---------------------------------------------------------------------------
// `--no-create-if-missing` on the cloud boot line: a database that must
// already exist refuses to start instead of being recreated empty.
// ---------------------------------------------------------------------------

const MISSING_DATA_EXIT: i32 = 66;
const CUSTOMER_PASSWORD: &str = "customer-secret";

/// Secrets live outside the data directory so "nothing was created" can be
/// checked on the data directory as a whole.
struct CloudBoot {
    root: support::TempDataDir,
    head_pw: PathBuf,
    customer_pw: PathBuf,
}

impl CloudBoot {
    fn new(tag: &str) -> Self {
        let root = support::temp_data_dir(tag);
        let secrets = root.join("secrets");
        std::fs::create_dir_all(&secrets).unwrap();
        let head_pw = secrets.join("head.pw");
        let customer_pw = secrets.join("customer.pw");
        std::fs::write(&head_pw, "head-secret\n").unwrap();
        std::fs::write(&customer_pw, format!("{CUSTOMER_PASSWORD}\n")).unwrap();
        Self {
            root,
            head_pw,
            customer_pw,
        }
    }

    /// Boot `red server` with the exact flags the cloud pods use, plus
    /// `extra` flags and `envs`.
    fn spawn(
        &self,
        data_dir: &Path,
        http_addr: &str,
        extra: &[&str],
        envs: &[(&str, &str)],
        stderr_name: &str,
    ) -> ServerChild {
        let db_path = data_dir.join("data.rdb");
        let cert = data_dir.join("cert.pem");
        let db_path = db_path.to_str().unwrap();
        let cert_s = cert.to_str().unwrap();
        let mut args = cloud_server_args(
            db_path,
            http_addr,
            self.head_pw.to_str().unwrap(),
            self.customer_pw.to_str().unwrap(),
        );
        args.extend(["--bootstrap-cert-out", cert_s, "--no-log-file"]);
        args.extend_from_slice(extra);
        // The assertions below distinguish provisioning from reopen by
        // the info-level preset event, independent of the parent's log level.
        let mut all_envs = vec![("REDDB_CERTIFICATE_FILE", cert_s), ("RUST_LOG", "info")];
        all_envs.extend_from_slice(envs);
        spawn_server_with_envs(&args, &self.root.join(stderr_name), &all_envs)
    }
}

/// Every entry under `dir`, relative and sorted, with file sizes.
fn tree(dir: &Path) -> Vec<String> {
    fn walk(base: &Path, dir: &Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let rel = path.strip_prefix(base).unwrap().display().to_string();
            let meta = entry.metadata().unwrap();
            if meta.is_dir() {
                out.push(format!("{rel}/"));
                walk(base, &path, out);
            } else {
                out.push(format!("{rel} ({} bytes)", meta.len()));
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out.sort();
    out
}

fn assert_refused(server: &mut ServerChild, what: &str) {
    let code = wait_for_exit(server, Duration::from_secs(30));
    let stderr = server.stderr();
    assert_eq!(
        code,
        Some(MISSING_DATA_EXIT),
        "{what}: must exit {MISSING_DATA_EXIT}; stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("RED_DATA_MISSING: refusing to create a new database at "),
        "{what}: expected the stable refusal message; stderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("bootstrap preset applied"),
        "{what}: no bootstrap may run; stderr:\n{stderr}"
    );
}

fn http_post(addr: &str, path: &str, token: Option<&str>, body: &str) -> (u16, String) {
    let mut request = ureq::post(&format!("http://{addr}{path}"))
        .config()
        .http_status_as_error(false)
        .build()
        .header("content-type", "application/json");
    if let Some(token) = token {
        request = request.header("authorization", &format!("Bearer {token}"));
    }
    let mut response = request.send(body).expect("HTTP request");
    let status = response.status().as_u16();
    let text = response.body_mut().read_to_string().unwrap_or_default();
    (status, text)
}

fn customer_login(addr: &str) -> String {
    login(addr, "admin", CUSTOMER_PASSWORD)
}

fn login(addr: &str, username: &str, password: &str) -> String {
    let body = serde_json::json!({ "username": username, "password": password }).to_string();
    let (status, text) = http_post(addr, "/auth/login", None, &body);
    assert_eq!(status, 200, "login: {text}");
    let value: serde_json::Value = serde_json::from_str(&text).expect("login json");
    value["token"].as_str().expect("token").to_string()
}

fn query(addr: &str, token: &str, sql: &str) -> String {
    let body = serde_json::json!({ "query": sql }).to_string();
    let (status, text) = http_post(addr, "/query", Some(token), &body);
    assert_eq!(status, 200, "{sql}: {text}");
    text
}

/// An empty data directory (the cloud volume after the cold tier deleted it)
/// is refused, by the flag and by its environment variable, and the refused
/// boot creates nothing: no data file, vault, certificate or support dir.
#[test]
fn no_create_if_missing_refuses_empty_data_dir_and_creates_nothing() {
    let boot = CloudBoot::new("must-exist-empty");
    let data_dir = boot.root.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let http_addr = format!("127.0.0.1:{}", free_port());

    let mut server = boot.spawn(
        &data_dir,
        &http_addr,
        &["--no-create-if-missing"],
        &[],
        "flag.stderr",
    );
    assert_refused(&mut server, "empty dir + --no-create-if-missing");
    assert!(
        server.stderr().contains("the data file does not exist"),
        "{}",
        server.stderr()
    );
    assert_eq!(
        tree(&data_dir),
        Vec::<String>::new(),
        "refused boot must create nothing"
    );

    let mut server = boot.spawn(
        &data_dir,
        &http_addr,
        &[],
        &[("REDDB_NO_CREATE_IF_MISSING", "true")],
        "env.stderr",
    );
    assert_refused(&mut server, "empty dir + REDDB_NO_CREATE_IF_MISSING=true");
    assert_eq!(
        tree(&data_dir),
        Vec::<String>::new(),
        "refused boot must create nothing"
    );
}

/// A missing data directory is refused and is not created.
#[test]
fn no_create_if_missing_refuses_missing_data_dir() {
    let boot = CloudBoot::new("must-exist-missing");
    let data_dir = boot.root.join("absent").join("data");
    let http_addr = format!("127.0.0.1:{}", free_port());

    let mut server = boot.spawn(
        &data_dir,
        &http_addr,
        &["--no-create-if-missing"],
        &[],
        "server.stderr",
    );
    assert_refused(&mut server, "missing dir + --no-create-if-missing");
    assert!(
        !boot.root.join("absent").exists(),
        "refused boot must not create the data directory"
    );
}

/// Leftovers that are not a store (a lone certificate, an empty WAL, an
/// empty support directory, a zero-length data file left by a lock) are
/// refused and left exactly as they were.
#[test]
fn no_create_if_missing_refuses_leftover_only_data_dir() {
    let boot = CloudBoot::new("must-exist-leftovers");
    let data_dir = boot.root.join("data");
    std::fs::create_dir_all(data_dir.join("data.rdb.red").join("snapshots")).unwrap();
    std::fs::write(data_dir.join("cert.pem"), "a1b2c3d4e5f6\n").unwrap();
    std::fs::write(data_dir.join("data.rdb-uwal"), b"").unwrap();
    std::fs::write(data_dir.join(".audit.log"), b"").unwrap();
    let http_addr = format!("127.0.0.1:{}", free_port());

    let before = tree(&data_dir);
    let mut server = boot.spawn(
        &data_dir,
        &http_addr,
        &["--no-create-if-missing"],
        &[],
        "no-data-file.stderr",
    );
    assert_refused(&mut server, "leftovers without data file");
    assert_eq!(tree(&data_dir), before, "leftovers must stay untouched");

    std::fs::write(data_dir.join("data.rdb"), b"").unwrap();
    let before = tree(&data_dir);
    let mut server = boot.spawn(
        &data_dir,
        &http_addr,
        &["--no-create-if-missing"],
        &[],
        "empty-data-file.stderr",
    );
    assert_refused(&mut server, "leftovers with a zero-length data file");
    assert!(
        server.stderr().contains("the data file is empty"),
        "{}",
        server.stderr()
    );
    assert_eq!(tree(&data_dir), before, "leftovers must stay untouched");
}

/// Without the flag the cloud first boot still creates and bootstraps the
/// database; every later boot with the flag reopens it with its data.
#[test]
fn no_create_if_missing_reopens_existing_store_with_its_data() {
    let boot = CloudBoot::new("must-exist-reopen");
    let data_dir = boot.root.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let http_addr = format!("127.0.0.1:{}", free_port());

    // First provisioning: no flag.
    let mut server = boot.spawn(&data_dir, &http_addr, &[], &[], "first.stderr");
    assert!(
        wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(60)),
        "first boot without the flag must bootstrap and serve; stderr:\n{}",
        server.stderr()
    );
    assert!(
        server.stderr().contains("bootstrap preset applied"),
        "first boot must apply the cloud preset; stderr:\n{}",
        server.stderr()
    );
    let token = customer_login(&http_addr);
    query(&http_addr, &token, "CREATE TABLE notes (body TEXT)");
    query(
        &http_addr,
        &token,
        "INSERT INTO notes (body) VALUES ('kept-across-restart')",
    );
    drop(server);

    // Later start: the store must exist, and does.
    let mut server = boot.spawn(
        &data_dir,
        &http_addr,
        &["--no-create-if-missing"],
        &[],
        "second.stderr",
    );
    assert!(
        wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(60)),
        "an existing store must reopen with the flag; stderr:\n{}",
        server.stderr()
    );
    assert!(
        !server.stderr().contains("RED_DATA_MISSING"),
        "{}",
        server.stderr()
    );
    let token = customer_login(&http_addr);
    let rows = query(&http_addr, &token, "SELECT body FROM notes");
    assert!(
        rows.contains("kept-across-restart"),
        "reopened store must keep its data; got {rows}"
    );
}

/// Each of these ways to create the first admin gives it the same rights: before
/// and after the first `GRANT`, after `REVOKE`, and after a restart. Until the
/// first `GRANT`, other users keep the access of their role.
#[test]
fn first_admin_has_the_same_rights_from_bootstrap_and_environment() {
    const PASSWORD: &str = "first-admin-secret";

    for way in ["http", "env", "production"] {
        let dir = support::temp_data_dir(&format!("first-admin-{way}"));
        let db_path = dir.join("data.rdb");
        let http_addr = format!("127.0.0.1:{}", free_port());
        let mut args = vec![
            "server",
            "--path",
            db_path.to_str().unwrap(),
            "--http",
            "--http-bind",
            &http_addr,
        ];
        let mut envs = vec![
            ("REDDB_VAULT", "true"),
            ("REDDB_REQUIRE_AUTH", "true"),
            ("REDDB_VAULT_PASSPHRASE", TEST_VAULT_PASSPHRASE),
        ];
        if way == "http" {
            args.extend(["--storage-packaging", "operational-directory"]);
        } else {
            envs.extend([("REDDB_USERNAME", "root"), ("REDDB_PASSWORD", PASSWORD)]);
        }
        if way == "production" {
            envs.push(("REDDB_BOOTSTRAP_PRESET", "production"));
        }
        let boot = |name: &str| {
            let mut server = spawn_server_with_envs(&args, &dir.join(name), &envs);
            assert!(
                wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(60)),
                "{way} {name}: must serve; stderr:\n{}",
                server.stderr()
            );
            server
        };
        let run = |token: &str, sql: &str| {
            let body = serde_json::json!({ "query": sql }).to_string();
            http_post(&http_addr, "/query", Some(token), &body)
        };
        let check_admin = |step: &str| {
            let token = login(&http_addr, "root", PASSWORD);
            for sql in [
                "INSERT INTO items (id) VALUES (1)".to_string(),
                "SELECT id FROM items".to_string(),
                format!("CREATE TABLE t_{step} (id INTEGER)"),
                "SET CONFIG runtime.result_cache.enabled = false".to_string(),
                "SHOW POLICIES".to_string(),
            ] {
                let (status, text) = run(&token, &sql);
                assert_eq!(status, 200, "{way} {step}: {sql}: {text}");
            }
        };
        let writer_may_insert = || {
            let token = login(&http_addr, "writer", PASSWORD);
            run(&token, "INSERT INTO items (id) VALUES (2)").0 == 200
        };

        let server = boot("first.stderr");
        if way == "http" {
            let body = serde_json::json!({ "username": "root", "password": PASSWORD }).to_string();
            let (status, text) = http_post(&http_addr, "/auth/bootstrap", None, &body);
            assert_eq!(status, 200, "{text}");
        }
        let token = login(&http_addr, "root", PASSWORD);
        let body =
            serde_json::json!({ "username": "writer", "password": PASSWORD, "role": "write" });
        let (status, text) = http_post(&http_addr, "/auth/users", Some(&token), &body.to_string());
        assert_eq!(status, 201, "{way}: {text}");
        query(&http_addr, &token, "CREATE TABLE items (id INTEGER)");
        check_admin("created");
        // The production preset checks policies from the start.
        let role_decides = way != "production";
        assert_eq!(writer_may_insert(), role_decides, "{way}: first start");
        drop(server);

        let server = boot("second.stderr");
        check_admin("restarted");
        assert_eq!(writer_may_insert(), role_decides, "{way}: restart");
        let token = login(&http_addr, "root", PASSWORD);
        query(&http_addr, &token, "GRANT SELECT ON TABLE items TO writer");
        check_admin("granted");
        assert!(!writer_may_insert(), "{way}: only SELECT was granted");
        query(
            &http_addr,
            &token,
            "REVOKE SELECT ON TABLE items FROM writer",
        );
        check_admin("revoked");
        drop(server);

        let _server = boot("third.stderr");
        check_admin("restarted_again");
    }
}

/// A server with login off still accepts new accounts, so it must say that they
/// are lost. It has nothing to warn about before that.
#[test]
fn server_with_login_off_warns_when_an_account_is_created() {
    const WARNING: &str = "the vault is off, so users, passwords";
    let dir = support::temp_data_dir("unsaved-accounts-login-off");
    let db_path = dir.join("data.rdb").display().to_string();
    let http_addr = format!("127.0.0.1:{}", free_port());
    let args = [
        "server",
        "--path",
        &db_path,
        "--no-log-file",
        "--http",
        "--http-bind",
        &http_addr,
    ];
    let mut server =
        spawn_server_with_envs(&args, &dir.join("server.stderr"), &[("RUST_LOG", "warn")]);
    assert!(
        wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(60)),
        "server must serve; stderr:\n{}",
        server.stderr()
    );
    assert!(!server.stderr().contains(WARNING), "{}", server.stderr());

    let ann = r#"{"username":"ann","password":"ann-secret","role":"write"}"#;
    let (status, text) = http_post(&http_addr, "/auth/users", None, ann);
    assert_eq!(status, 201, "{text}");
    let answer: serde_json::Value = serde_json::from_str(&text).expect("json answer");
    let warning = answer["warning"].as_str().unwrap_or_default();
    assert!(warning.contains(WARNING), "{text}");
    assert!(
        wait_for_stderr_contains(&mut server, WARNING, Duration::from_secs(10)),
        "the log must have the warning too; stderr:\n{}",
        server.stderr()
    );
}

/// With login on and no vault, accounts exist only in memory. The server says
/// so at startup and when an account changes, and stops once the vault is on.
#[test]
fn server_warns_about_unsaved_accounts_until_the_vault_saves_them() {
    const WARNING: &str = "the vault is off, so users, passwords";
    const ANN: &str = r#"{"username":"ann","password":"ann-secret","role":"write"}"#;
    let dir = support::temp_data_dir("unsaved-accounts");
    let db_path = dir.join("data.rdb").display().to_string();

    for (boot, vault) in [false, true, true].into_iter().enumerate() {
        let http_addr = format!("127.0.0.1:{}", free_port());
        let mut args = vec!["server", "--path", &db_path, "--no-log-file"];
        args.extend(["--http", "--http-bind", &http_addr]);
        let mut envs = vec![
            ("REDDB_REQUIRE_AUTH", "true"),
            ("REDDB_USERNAME", "admin"),
            ("REDDB_PASSWORD", CUSTOMER_PASSWORD),
            ("RUST_LOG", "warn"),
        ];
        if vault {
            args.extend(["--vault", "true"]);
            envs.push(("REDDB_VAULT_PASSPHRASE", TEST_VAULT_PASSPHRASE));
        }
        let stderr_path = dir.join(format!("boot-{boot}.stderr"));
        let mut server = spawn_server_with_envs(&args, &stderr_path, &envs);
        assert!(
            wait_until_http_ready(&mut server, &http_addr, Duration::from_secs(60)),
            "boot {boot} must serve; stderr:
{}",
            server.stderr()
        );
        if !vault {
            assert!(
                wait_for_stderr_contains(&mut server, WARNING, Duration::from_secs(10)),
                "boot {boot} must warn at startup; stderr:
{}",
                server.stderr()
            );
        }

        // Only the vault keeps the account that the previous boot created.
        let (status, text) = http_post(&http_addr, "/auth/login", None, ANN);
        assert_eq!(status == 200, boot == 2, "boot {boot}: {status} {text}");

        if boot < 2 {
            let admin = customer_login(&http_addr);
            let (status, text) = http_post(&http_addr, "/auth/users", Some(&admin), ANN);
            assert_eq!(status, 201, "boot {boot}: {text}");
            let sql = query(&http_addr, &admin, "CREATE USER bob PASSWORD 'bob-secret'");
            for (answer, field) in [(&text, "warning"), (&sql, "notice")] {
                let json: serde_json::Value = serde_json::from_str(answer).expect("json answer");
                let shown = json[field].as_str().is_some_and(|it| it.contains(WARNING));
                assert_eq!(shown, !vault, "boot {boot}, `{field}`: {answer}");
            }
        }
        if vault {
            assert!(
                !server.stderr().contains(WARNING),
                "boot {boot} saves accounts, so it must not warn; stderr:
{}",
                server.stderr()
            );
        }
    }
}
