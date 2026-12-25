//! B-844: with port 0 the system picks the port. The log names the port that
//! each listener got, or nobody could find it.

use std::collections::BTreeMap;
use std::fs::File;
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The address of each listener in the log so far.
fn listeners(log: &str) -> BTreeMap<String, String> {
    log.lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|entry| entry["fields"]["message"] == "listener online")
        .filter_map(|entry| {
            let text = |name: &str| entry["fields"][name].as_str().map(String::from);
            Some((text("transport")?, text("bind")?))
        })
        .collect()
}

#[test]
fn the_log_names_the_port_that_each_listener_got() {
    let folder = tempfile::tempdir().expect("folder");
    let log = folder.path().join("server.log");
    let any = "127.0.0.1:0";
    let _server = Server(
        Command::new(env!("CARGO_BIN_EXE_red"))
            .args(["server", "--no-auth", "--log-format", "json"])
            .args(["--http-bind", any, "--grpc-bind", any])
            .args(["--wire-bind", any, "--pg-bind", any])
            .arg("--path")
            .arg(folder.path().join("data.rdb"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(File::create(&log).expect("log"))
            .spawn()
            .expect("start the server"),
    );

    let deadline = Instant::now() + Duration::from_secs(60);
    let found = loop {
        let text = std::fs::read_to_string(&log).expect("log");
        let found = listeners(&text);
        if found.len() == 4 {
            break found;
        }
        assert!(Instant::now() < deadline, "{found:?}\n{text}");
        std::thread::sleep(Duration::from_millis(50));
    };
    for (transport, address) in found {
        let address: SocketAddr = address.parse().expect("address");
        assert_ne!(address.port(), 0, "{transport}");
        TcpStream::connect(address).unwrap_or_else(|error| panic!("{transport}: {error}"));
    }
}
