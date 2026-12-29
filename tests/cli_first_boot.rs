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

#[path = "support/free_port.rs"]
mod free_port;
use free_port::free_port;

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

fn wait_until_serving(server: &mut ServerChild, addr: &str, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(Some(_status)) = server.child.try_wait() {
            return false;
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
    let log = server.stderr();
    let opening = log.find("probed backing filesystem");
    let started = log.find("telemetry initialised");
    assert!(opening.is_some() && opening < started, "{log}");
    assert!(
        !stderr.contains("vault requires a paged database"),
        "first boot must NOT abort at the vault gate.\nstderr:\n{stderr}"
    );
    #[cfg(windows)]
    drop(server);
    assert!(
        wait_for_paged_vault(&db_path),
        "expected paged vault created in place ({} lacks the page-0/superblock magic).\nstderr:\n{stderr}",
        db_path.display()
    );
    #[cfg(not(windows))]
    drop(server);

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
}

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

    let stderr_path = dir.join("server.stderr");
    let mut server = spawn_server(&cloud_with_cert_out, &stderr_path);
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
    drop(server);
    assert!(
        wait_for_paged_vault(&db_path),
        "first boot must create the paged vault in place.\nstderr:\n{stderr}"
    );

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

fn spawn_server_with_envs(args: &[&str], stderr_path: &Path, envs: &[(&str, &str)]) -> ServerChild {
    spawn_server_in(Path::new("."), args, stderr_path, envs)
}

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
    drop(server);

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

    let blocker = TcpListener::bind("127.0.0.1:0").expect("bind blocker");
    let wire_tls_addr = blocker.local_addr().expect("blocker addr").to_string();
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

    let mut answer = ureq::get(&format!("http://{http_addr}/health"))
        .config()
        .http_status_as_error(false)
        .build()
        .call()
        .expect("GET /health");
    let body = answer
        .body_mut()
        .read_to_string()
        .expect("read /health body");
    assert_eq!(answer.status(), 200, "GET /health: {body}");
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

const MISSING_DATA_EXIT: i32 = 66;
const CUSTOMER_PASSWORD: &str = "customer-secret";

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
        let mut all_envs = vec![("REDDB_CERTIFICATE_FILE", cert_s), ("RUST_LOG", "info")];
        all_envs.extend_from_slice(envs);
        spawn_server_with_envs(&args, &self.root.join(stderr_name), &all_envs)
    }
}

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

#[test]
fn no_create_if_missing_reopens_existing_store_with_its_data() {
    let boot = CloudBoot::new("must-exist-reopen");
    let data_dir = boot.root.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let http_addr = format!("127.0.0.1:{}", free_port());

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
