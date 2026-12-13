//! Regression coverage for issue #1588 (`red server --wire-tls-bind`).

use crate::support::{self, pick_port as free_port};
use std::fs::File;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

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
    spawn_server_with_dev_flag(args, stderr_path, true)
}

fn spawn_server_with_dev_flag(args: &[&str], stderr_path: &Path, dev_flag: bool) -> ServerChild {
    let stderr_file = File::create(stderr_path).expect("create stderr file");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_red"));
    cmd.args(args);
    if dev_flag {
        cmd.env("RED_WIRE_TLS_DEV", "1");
    } else {
        cmd.env_remove("RED_WIRE_TLS_DEV");
    }
    for var in [
        "REDDB_USERNAME",
        "REDDB_PASSWORD",
        "REDDB_VAULT",
        "REDDB_AUTH",
        "REDDB_REQUIRE_AUTH",
        "REDDB_WIRE_BIND_ADDR",
        "REDDB_BIND_ADDR",
    ] {
        cmd.env_remove(var);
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

fn wait_until_serving(server: &mut ServerChild, addr: &str, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(Some(_)) = server.child.try_wait() {
            return false;
        }
        if TcpStream::connect(addr).is_ok() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    false
}

fn wait_for_exit(server: &mut ServerChild, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(Some(_)) = server.child.try_wait() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    false
}

#[cfg(unix)]
fn wait_for_unix_socket(server: &mut ServerChild, socket: &Path) {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(30) && !socket.exists() {
        assert!(
            server.child.try_wait().expect("child status").is_none(),
            "server exited: {}",
            server.stderr()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(socket.exists(), "server did not start: {}", server.stderr());
}

#[cfg(unix)]
async fn spawn_unix_tcp_bridge(socket: PathBuf) -> (u16, tokio::task::JoinHandle<()>) {
    let bridge = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bridge");
    let port = bridge.local_addr().expect("bridge addr").port();
    let task = tokio::spawn(async move {
        loop {
            let (mut tcp, _) = bridge.accept().await.expect("accept bridge");
            let path = socket.clone();
            tokio::spawn(async move {
                let mut unix = tokio::net::UnixStream::connect(path)
                    .await
                    .expect("unix socket");
                let _ = tokio::io::copy_bidirectional(&mut tcp, &mut unix).await;
            });
        }
    });
    (port, task)
}

async fn assert_bootstrapped_auth(options: impl Fn() -> reddb_client::redwire::ConnectOptions) {
    use reddb_client::redwire::{Auth, RedWireClient};
    if let Ok(mut client) = RedWireClient::connect(options().with_auth(Auth::Anonymous)).await {
        let q = client.query("SELECT 1").await.is_ok();
        let c = client
            .query("CREATE TABLE auth_probe (id INT)")
            .await
            .is_ok();
        let i = client
            .query("INSERT INTO auth_probe (id) VALUES (1)")
            .await
            .is_ok();
        panic!("anonymous client must be rejected; query={q}; create={c}; insert={i}");
    }
    let wrong = RedWireClient::connect(options().with_auth(Auth::Basic {
        user: "integration-user".into(),
        pass: "wrong-password".into(),
    }))
    .await;
    assert!(wrong.is_err(), "incorrect credentials must be rejected");
    let mut client = RedWireClient::connect(options().with_auth(Auth::Basic {
        user: "integration-user".into(),
        pass: "synthetic-password-for-ci".into(),
    }))
    .await
    .expect("configured user must authenticate");
    client.query("SELECT 1").await.expect("authenticated query");
    client.close().await.expect("close");
}

#[test]
fn wire_tls_only_serves_without_router_collision() {
    let dir = support::temp_data_dir("issue-1588-wire-tls-only");
    let db = dir.join("data.rdb").display().to_string();
    let addr = format!("127.0.0.1:{}", free_port());
    let mut server = spawn_server(
        &[
            "server",
            "--path",
            &db,
            "--wire-tls-bind",
            &addr,
            "--no-auth",
        ],
        &dir.join("server.stderr"),
    );
    let serving = wait_until_serving(&mut server, &addr, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        serving,
        "wire-tls-only server never came up on {addr}.\nstderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("Address already in use"),
        "router collision:\n{stderr}"
    );
    assert!(
        !stderr.contains("at least one server bind address must be configured"),
        "stderr:\n{stderr}"
    );
}

#[test]
fn wire_tls_uses_bootstrapped_authentication() {
    use reddb_client::redwire::{ConnectOptions, TlsConfig};
    let dir = support::temp_data_dir("wire-tls-auth-context");
    let (db, pw, cert) = (
        dir.join("data.rdb"),
        dir.join("password"),
        dir.join("bootstrap-cert"),
    );
    std::fs::write(&pw, "synthetic-password-for-ci").expect("password fixture");
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let mut server = spawn_server(
        &[
            "server",
            "--path",
            db.to_str().expect("db"),
            "--wire-tls-bind",
            &addr,
            "--require-auth",
            "--bootstrap-preset",
            "production",
            "--bootstrap-admin",
            "integration-user",
            "--bootstrap-admin-password-file",
            pw.to_str().expect("pw"),
            "--bootstrap-cert-out",
            cert.to_str().expect("cert"),
        ],
        &dir.join("server.stderr"),
    );
    assert!(
        wait_until_serving(&mut server, &addr, Duration::from_secs(30)),
        "server did not start: {}",
        server.stderr()
    );
    let server_cert = dir.join("wire-tls-cert.pem");
    tokio::runtime::Runtime::new()
        .expect("tokio")
        .block_on(assert_bootstrapped_auth(|| {
            ConnectOptions::new("127.0.0.1", port).with_tls(
                TlsConfig::from_files(Some(&server_cert), None, None)
                    .expect("test CA")
                    .with_servername("localhost"),
            )
        }));
}

#[cfg(unix)]
#[test]
fn wire_unix_uses_bootstrapped_authentication() {
    use reddb_client::redwire::ConnectOptions;
    let dir = support::temp_data_dir("wire-auth");
    let (socket, db, pw, cert) = (
        dir.join("wire.sock"),
        dir.join("data.rdb"),
        dir.join("password"),
        dir.join("bootstrap-cert"),
    );
    std::fs::write(&pw, "synthetic-password-for-ci").expect("password fixture");
    let mut server = spawn_server(
        &[
            "server",
            "--path",
            db.to_str().expect("db"),
            "--wire-bind",
            socket.to_str().expect("sock"),
            "--require-auth",
            "--bootstrap-preset",
            "production",
            "--bootstrap-admin",
            "integration-user",
            "--bootstrap-admin-password-file",
            pw.to_str().expect("pw"),
            "--bootstrap-cert-out",
            cert.to_str().expect("cert"),
        ],
        &dir.join("server.stderr"),
    );
    wait_for_unix_socket(&mut server, &socket);
    tokio::runtime::Runtime::new()
        .expect("tokio")
        .block_on(async {
            let (port, task) = spawn_unix_tcp_bridge(socket).await;
            assert_bootstrapped_auth(|| ConnectOptions::new("127.0.0.1", port)).await;
            task.abort();
        });
}

#[cfg(unix)]
#[test]
fn wire_unix_explicit_no_auth_remains_available() {
    use reddb_client::redwire::{Auth, ConnectOptions, RedWireClient};
    let dir = support::temp_data_dir("wire-no-auth");
    let (socket, db) = (dir.join("wire.sock"), dir.join("data.rdb"));
    let mut server = spawn_server(
        &[
            "server",
            "--path",
            db.to_str().expect("db"),
            "--wire-bind",
            socket.to_str().expect("sock"),
            "--no-auth",
        ],
        &dir.join("server.stderr"),
    );
    wait_for_unix_socket(&mut server, &socket);
    tokio::runtime::Runtime::new()
        .expect("tokio")
        .block_on(async {
            let (port, task) = spawn_unix_tcp_bridge(socket).await;
            let mut client = RedWireClient::connect(
                ConnectOptions::new("127.0.0.1", port).with_auth(Auth::Anonymous),
            )
            .await
            .expect("explicit anonymous mode must work");
            client
                .query("CREATE TABLE development_probe (id INT)")
                .await
                .expect("create");
            client
                .query("INSERT INTO development_probe (id) VALUES (1)")
                .await
                .expect("insert");
            client.close().await.expect("close");
            task.abort();
        });
}

#[test]
fn wire_tls_bind_serves_alongside_grpc_with_dev_flag() {
    let dir = support::temp_data_dir("issue-1588-wire-tls-grpc-up");
    let db = dir.join("data.rdb").display().to_string();
    let (grpc_addr, tls_addr) = (
        format!("127.0.0.1:{}", free_port()),
        format!("127.0.0.1:{}", free_port()),
    );
    let mut server = spawn_server(
        &[
            "server",
            "--path",
            &db,
            "--grpc-bind",
            &grpc_addr,
            "--wire-tls-bind",
            &tls_addr,
            "--no-auth",
        ],
        &dir.join("server.stderr"),
    );
    let serving = wait_until_serving(&mut server, &tls_addr, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        serving,
        "wire-tls listener never came up on {tls_addr}.\nstderr:\n{stderr}"
    );
    assert!(stderr.contains("redwire+tls"), "stderr:\n{stderr}");
}

#[test]
fn wire_tls_bind_fails_closed_alongside_grpc_without_dev_flag() {
    let dir = support::temp_data_dir("issue-1588-wire-tls-grpc-failclosed");
    let db = dir.join("data.rdb").display().to_string();
    let (grpc_addr, tls_addr) = (
        format!("127.0.0.1:{}", free_port()),
        format!("127.0.0.1:{}", free_port()),
    );
    let mut server = spawn_server_with_dev_flag(
        &[
            "server",
            "--path",
            &db,
            "--grpc-bind",
            &grpc_addr,
            "--wire-tls-bind",
            &tls_addr,
            "--no-auth",
        ],
        &dir.join("server.stderr"),
        false,
    );
    let exited = wait_for_exit(&mut server, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        exited,
        "server must fail closed without TLS material.\nstderr:\n{stderr}"
    );
    assert!(
        TcpStream::connect(&grpc_addr).is_err(),
        "server must not serve gRPC.\nstderr:\n{stderr}"
    );
    assert!(
        stderr.contains("RED_WIRE_TLS_DEV") || stderr.contains("redwire TLS config"),
        "stderr:\n{stderr}"
    );
}

#[test]
fn default_router_unchanged_without_wire_tls() {
    if TcpListener::bind(("127.0.0.1", 5050)).is_err() {
        eprintln!("skipping: default router port 5050 is busy on this host");
        return;
    }
    let dir = support::temp_data_dir("issue-1588-default-router");
    let db = dir.join("data.rdb").display().to_string();
    let mut server = spawn_server(
        &["server", "--path", &db, "--no-auth"],
        &dir.join("server.stderr"),
    );
    let serving = wait_until_serving(&mut server, "127.0.0.1:5050", Duration::from_secs(30));
    assert!(
        serving,
        "default-router server never came up on 127.0.0.1:5050.\nstderr:\n{}",
        server.stderr()
    );
}
