#[path = "../../support/mod.rs"]
mod support;

use std::fs::File;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn red_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_red"))
}

#[path = "../../support/free_port.rs"]
mod free_port;
use free_port::free_port;

fn port_is_free(port: u16) -> bool {
    TcpListener::bind(("127.0.0.1", port)).is_ok()
}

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
    let mut cmd = Command::new(red_binary());
    cmd.args(args);
    if dev_flag {
        cmd.env("RED_WIRE_TLS_DEV", "1");
    } else {
        cmd.env_remove("RED_WIRE_TLS_DEV");
    }
    let child = cmd
        .env_remove("REDDB_USERNAME")
        .env_remove("REDDB_PASSWORD")
        .env_remove("REDDB_VAULT")
        .env_remove("REDDB_AUTH")
        .env_remove("REDDB_REQUIRE_AUTH")
        .env_remove("REDDB_WIRE_BIND_ADDR")
        .env_remove("REDDB_BIND_ADDR")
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

#[test]
fn wire_tls_only_serves_without_router_collision() {
    let dir = support::temp_data_dir("issue-1588-wire-tls-only");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let port = free_port();
    let wire_tls_addr = format!("127.0.0.1:{port}");
    let stderr_path = dir.join("server.stderr");

    let mut server = spawn_server(
        &[
            "server",
            "--path",
            &db_path_str,
            "--wire-tls-bind",
            &wire_tls_addr,
            "--no-auth",
        ],
        &stderr_path,
    );

    let serving = wait_until_serving(&mut server, &wire_tls_addr, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        serving,
        "wire-tls-only server never came up on {wire_tls_addr}.\nstderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("Address already in use"),
        "wire-tls listener must not collide with the default router.\nstderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("at least one server bind address must be configured"),
        "wire-tls-bind alone must be a valid server configuration.\nstderr:\n{stderr}"
    );
}

#[test]
fn wire_tls_uses_bootstrapped_authentication() {
    use reddb_client::redwire::{Auth, ConnectOptions, RedWireClient, TlsConfig};

    let dir = support::temp_data_dir("wire-tls-auth-context");
    let db_path = dir.join("data.rdb");
    let password_file = dir.join("password");
    let cert_file = dir.join("bootstrap-cert");
    std::fs::write(&password_file, "synthetic-password-for-ci").expect("password fixture");
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let db_str = db_path.to_str().expect("database path");
    let password_str = password_file.to_str().expect("password path");
    let cert_str = cert_file.to_str().expect("certificate path");
    let mut server = spawn_server(
        &[
            "server",
            "--path",
            db_str,
            "--wire-tls-bind",
            &addr,
            "--require-auth",
            "--bootstrap-preset",
            "production",
            "--bootstrap-admin",
            "integration-user",
            "--bootstrap-admin-password-file",
            password_str,
            "--bootstrap-cert-out",
            cert_str,
        ],
        &dir.join("server.stderr"),
    );
    assert!(
        wait_until_serving(&mut server, &addr, Duration::from_secs(30)),
        "server did not start: {}",
        server.stderr()
    );
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    runtime.block_on(async {
        let server_cert = dir.join("wire-tls-cert.pem");
        let options = || {
            ConnectOptions::new("127.0.0.1", port).with_tls(
                TlsConfig::from_files(Some(&server_cert), None, None)
                    .expect("test CA")
                    .with_servername("localhost"),
            )
        };
        let anonymous = RedWireClient::connect(options().with_auth(Auth::Anonymous)).await;
        if let Ok(mut client) = anonymous {
            let query_succeeded = client.query("SELECT 1").await.is_ok();
            let create_succeeded = client.query("CREATE TABLE auth_probe (id INT)").await.is_ok();
            let insert_succeeded = client.query("INSERT INTO auth_probe (id) VALUES (1)").await.is_ok();
            panic!("anonymous client must be rejected; query_succeeded={query_succeeded}; create_succeeded={create_succeeded}; insert_succeeded={insert_succeeded}");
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
    });
}

#[cfg(unix)]
#[test]
fn wire_unix_uses_bootstrapped_authentication() {
    use reddb_client::redwire::{Auth, ConnectOptions, RedWireClient};

    let dir = support::temp_data_dir("wire-auth");
    let socket = dir.join("wire.sock");
    let db_path = dir.join("data.rdb");
    let password_file = dir.join("password");
    let cert_file = dir.join("bootstrap-cert");
    std::fs::write(&password_file, "synthetic-password-for-ci").expect("password fixture");
    let mut server = spawn_server(
        &[
            "server",
            "--path",
            db_path.to_str().expect("database path"),
            "--wire-bind",
            socket.to_str().expect("socket path"),
            "--require-auth",
            "--bootstrap-preset",
            "production",
            "--bootstrap-admin",
            "integration-user",
            "--bootstrap-admin-password-file",
            password_file.to_str().expect("password path"),
            "--bootstrap-cert-out",
            cert_file.to_str().expect("certificate path"),
        ],
        &dir.join("server.stderr"),
    );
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

    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    runtime.block_on(async {
        let bridge = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bridge");
        let port = bridge.local_addr().expect("bridge address").port();
        let socket_path = socket.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut tcp, _) = bridge.accept().await.expect("accept bridge");
                let path = socket_path.clone();
                tokio::spawn(async move {
                    let mut unix = tokio::net::UnixStream::connect(path)
                        .await
                        .expect("unix socket");
                    let _ = tokio::io::copy_bidirectional(&mut tcp, &mut unix).await;
                });
            }
        });
        let options = || ConnectOptions::new("127.0.0.1", port);
        let anonymous = RedWireClient::connect(options().with_auth(Auth::Anonymous)).await;
        if let Ok(mut client) = anonymous {
            let query_succeeded = client.query("SELECT 1").await.is_ok();
            panic!("anonymous Unix client must be rejected; query_succeeded={query_succeeded}");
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
        task.abort();
    });
}

#[cfg(unix)]
#[test]
fn wire_unix_explicit_no_auth_remains_available() {
    use reddb_client::redwire::{Auth, ConnectOptions, RedWireClient};

    let dir = support::temp_data_dir("wire-no-auth");
    let socket = dir.join("wire.sock");
    let db_path = dir.join("data.rdb");
    let mut server = spawn_server(
        &[
            "server",
            "--path",
            db_path.to_str().expect("database path"),
            "--wire-bind",
            socket.to_str().expect("socket path"),
            "--no-auth",
        ],
        &dir.join("server.stderr"),
    );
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
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    runtime.block_on(async {
        let bridge = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bridge");
        let port = bridge.local_addr().expect("bridge address").port();
        let task = tokio::spawn(async move {
            let (mut tcp, _) = bridge.accept().await.expect("accept bridge");
            let mut unix = tokio::net::UnixStream::connect(socket)
                .await
                .expect("unix socket");
            let _ = tokio::io::copy_bidirectional(&mut tcp, &mut unix).await;
        });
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

fn wait_for_exit(server: &mut ServerChild, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(Some(_status)) = server.child.try_wait() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    false
}

#[test]
fn wire_tls_bind_serves_alongside_grpc_with_dev_flag() {
    let dir = support::temp_data_dir("issue-1588-wire-tls-grpc-up");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let grpc_addr = format!("127.0.0.1:{}", free_port());
    let tls_addr = format!("127.0.0.1:{}", free_port());
    let stderr_path = dir.join("server.stderr");

    let mut server = spawn_server(
        &[
            "server",
            "--path",
            &db_path_str,
            "--grpc-bind",
            &grpc_addr,
            "--wire-tls-bind",
            &tls_addr,
            "--no-auth",
        ],
        &stderr_path,
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    let serving = wait_until_serving(&mut server, &tls_addr, Duration::from_secs(30));
    let mut stderr = server.stderr();
    while serving && !stderr.contains("redwire+tls") && Instant::now() < deadline {
        if server.child.try_wait().expect("server status").is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
        stderr = server.stderr();
    }
    assert!(
        serving,
        "wire-tls listener never came up on {tls_addr} in the combined path.\nstderr:\n{stderr}"
    );
    assert!(
        stderr.contains("redwire+tls"),
        "wire-tls listener must log itself online (redwire+tls).\nstderr:\n{stderr}"
    );
}

#[test]
fn wire_tls_bind_fails_closed_alongside_grpc_without_dev_flag() {
    let dir = support::temp_data_dir("issue-1588-wire-tls-grpc-failclosed");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let grpc_addr = format!("127.0.0.1:{}", free_port());
    let tls_addr = format!("127.0.0.1:{}", free_port());
    let stderr_path = dir.join("server.stderr");

    let mut server = spawn_server_with_dev_flag(
        &[
            "server",
            "--path",
            &db_path_str,
            "--grpc-bind",
            &grpc_addr,
            "--wire-tls-bind",
            &tls_addr,
            "--no-auth",
        ],
        &stderr_path,
        false,
    );

    let exited = wait_for_exit(&mut server, Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        exited,
        "server must fail closed (exit) when an explicit --wire-tls-bind cannot \
         resolve TLS material; it kept running.\nstderr:\n{stderr}"
    );
    assert!(
        TcpStream::connect(&grpc_addr).is_err(),
        "server must not serve gRPC after the explicit wire-TLS bind failed closed.\nstderr:\n{stderr}"
    );
    assert!(
        stderr.contains("RED_WIRE_TLS_DEV") || stderr.contains("redwire TLS config"),
        "fatal error must name the wire-TLS config failure.\nstderr:\n{stderr}"
    );
}

#[test]
fn default_router_unchanged_without_wire_tls() {
    if !port_is_free(5050) {
        eprintln!("skipping: default router port 5050 is busy on this host");
        return;
    }
    let dir = support::temp_data_dir("issue-1588-default-router");
    let db_path = dir.join("data.rdb");
    let db_path_str = db_path.display().to_string();
    let stderr_path = dir.join("server.stderr");

    let mut server = spawn_server(
        &["server", "--path", &db_path_str, "--no-auth"],
        &stderr_path,
    );

    let serving = wait_until_serving(&mut server, "127.0.0.1:5050", Duration::from_secs(30));
    let stderr = server.stderr();
    assert!(
        serving,
        "default-router server never came up on 127.0.0.1:5050.\nstderr:\n{stderr}"
    );
}
