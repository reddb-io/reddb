//! B-583: with a file store, an online backup must be in the configured
//! folder, wherever the server was started. The same paths must work for
//! `red pitr-list` and `red pitr-restore`.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

struct Server {
    child: Child,
    port: u16,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn red(start_folder: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_red"));
    command.current_dir(start_folder).stdin(Stdio::null());
    for key in [
        "RED_REMOTE_KEY",
        "REDDB_REMOTE_KEY",
        "REDDB_LOCAL_BACKEND_ROOT",
    ] {
        command.env_remove(key);
    }
    command
}

fn start(start_folder: &Path, data: &Path, store: (&str, &str), folder: &Path) -> Server {
    let port = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("free port")
        .port();
    let child = red(start_folder)
        .args(["server", "--storage-preset", "embedded", "--no-auth"])
        .args(["--http", "--http-bind", &format!("127.0.0.1:{port}")])
        .arg("--path")
        .arg(data)
        .env("RED_BACKEND", store.0)
        .env(store.1, folder)
        .env("RED_BACKUP_ON_SHUTDOWN", "false")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start the server");
    let mut server = Server { child, port };
    let deadline = Instant::now() + Duration::from_secs(60);
    while request(port, "GET", "/health", "").is_none_or(|(status, _)| status != 200) {
        assert!(
            server.child.try_wait().expect("poll the server").is_none(),
            "the server stopped"
        );
        assert!(Instant::now() < deadline, "the server never became healthy");
        std::thread::sleep(Duration::from_millis(100));
    }
    server
}

fn request(port: u16, method: &str, path: &str, body: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .ok()?;
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let status = response.split_whitespace().nth(1)?.parse().ok()?;
    let body = response.split_once("\r\n\r\n")?.1.to_string();
    Some((status, body))
}

impl Server {
    fn json(&self, method: &str, path: &str, body: &str) -> Value {
        let (status, body) = request(self.port, method, path, body).expect(path);
        assert_eq!(status, 200, "{path}: {body}");
        serde_json::from_str(&body).expect("JSON answer")
    }
}

fn snapshots(folder: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(folder)
        .map(|entries| entries.map(|entry| entry.expect("entry").path()).collect())
        .unwrap_or_else(|_| Vec::new())
        .into_iter()
        .filter(|path: &PathBuf| path.extension().is_some_and(|end| end == "snapshot"))
        .collect()
}

fn round(store: (&str, &str)) {
    let root = tempfile::tempdir().expect("test folder");
    let folder = |name: &str| {
        let path = root.path().join(name);
        std::fs::create_dir_all(&path).expect("create folder");
        path
    };
    let (server_folder, other_folder) = (folder("started-here"), folder("other"));
    let (data, shared) = (folder("data"), folder("shared"));
    let server = start(&server_folder, &data.join("data.rdb"), store, &shared);
    server.json(
        "POST",
        "/query",
        r#"{"query":"INSERT INTO kept (id, name) VALUES (1, 'one'), (2, 'two')"}"#,
    );
    let answer = server.json("POST", "/admin/backup", "");
    assert_eq!(answer["uploaded"], true, "{answer}");
    assert!(answer.get("warning").is_none(), "{answer}");

    // `clusters/dev/data.rdb` was always in the right folder. Look for the snapshot.
    let place = shared.join("clusters").join("dev");
    let found = snapshots(&place.join("snapshots"));
    assert_eq!(found.len(), 1, "{answer}");
    let named = PathBuf::from(answer["uploaded_to"].as_str().expect("uploaded_to"));
    assert_eq!(named.canonicalize().ok(), found[0].canonicalize().ok());
    assert!(place.join("manifests").join("head.json").is_file());
    assert_eq!(
        std::fs::read_dir(&server_folder)
            .expect("start folder")
            .count(),
        0,
        "nothing belongs in the folder where the server was started"
    );
    let points = server.json("GET", "/recovery/restore-points", "");
    assert_eq!(
        points["restore_points"].as_array().map(Vec::len),
        Some(1),
        "{points}"
    );

    // An older version put its backups below the start folder.
    #[cfg(unix)]
    {
        let old = server_folder
            .join(place.strip_prefix("/").expect("absolute path"))
            .join("snapshots");
        std::fs::create_dir_all(&old).expect("old folder");
        let copy = old.join(found[0].file_name().expect("file name"));
        std::fs::copy(&found[0], &copy).expect("old backup");
        for answer in [
            server.json("GET", "/recovery/restore-points", ""),
            server.json("POST", "/admin/backup", ""),
        ] {
            let warning = answer["warning"].as_str().expect("a warning");
            assert!(warning.contains(&old.display().to_string()), "{warning}");
            assert!(
                warning.contains(&place.join("snapshots").display().to_string()),
                "{warning}"
            );
        }
        assert!(copy.is_file(), "the server leaves old backups alone");
    }
    drop(server);

    let prefixes = [
        "--snapshot-prefix".into(),
        place.join("snapshots").into_os_string(),
        "--wal-prefix".into(),
        place.join("wal").into_os_string(),
    ];
    let list = red(&other_folder)
        .arg("pitr-list")
        .args(&prefixes)
        .arg("--json")
        .output()
        .expect("run pitr-list");
    let text = String::from_utf8_lossy(&list.stdout);
    assert!(
        list.status.success() && text.contains("\"snapshot_id\""),
        "{text}{}",
        String::from_utf8_lossy(&list.stderr)
    );
    let restored = root.path().join("restored").join("data.rdb");
    let restore = red(&other_folder)
        .arg("pitr-restore")
        .args(&prefixes)
        .args(["--target-time", "0", "--dest"])
        .arg(&restored)
        .output()
        .expect("run pitr-restore");
    assert!(
        restore.status.success(),
        "{}",
        String::from_utf8_lossy(&restore.stderr)
    );
    let runtime = reddb::RedDBRuntime::with_options(reddb::RedDBOptions::persistent(&restored))
        .expect("open the restored database");
    let rows = runtime
        .execute_query("SELECT id FROM kept ORDER BY id")
        .expect("read the restored rows");
    assert_eq!(rows.result.records.len(), 2);
}

#[test]
fn an_online_backup_is_in_the_configured_folder_of_a_file_store() {
    round(("fs", "RED_FS_PATH"));
}

#[test]
fn an_online_backup_is_in_the_configured_folder_of_an_nfs_store() {
    round(("nfs", "RED_NFS_PATH"));
}
