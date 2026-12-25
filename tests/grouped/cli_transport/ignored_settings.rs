//! What `red server` says in its log about settings that it doesn't use.

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Start a server on `data` and return its log up to the line that contains
/// `last`, without colours.
fn log_until(data: &Path, settings: &[(&str, &str)], last: &str) -> String {
    let mut child = Command::new(env!("CARGO_BIN_EXE_red"))
        .args(["server", "--storage-preset", "embedded", "--no-auth"])
        .args(["--no-log-file", "--http", "--http-bind", "127.0.0.1:0"])
        .arg("--path")
        .arg(data)
        .env_remove("RUST_LOG")
        .env("NO_COLOR", "1")
        .env("REDDB_CONFIG_FILE", data.with_extension("no-file"))
        .envs(settings.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start the server");
    let stderr = child.stderr.take().expect("stderr");
    let (sender, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if sender.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut log = String::new();
    while !log.contains(last) {
        let left = deadline.saturating_duration_since(Instant::now());
        let Ok(line) = lines.recv_timeout(left) else {
            break;
        };
        log.push_str(&line);
        log.push('\n');
    }
    let _ = child.kill();
    let _ = child.wait();
    assert!(log.contains(last), "no line with `{last}` in:\n{log}");
    log
}

/// The server writes this once it is ready, so every warning of the start is
/// in the log by then.
const READY: &str = "listener online";

/// B-661: a server with the name of the role misspelled started alone, with an
/// empty database, and said nothing.
#[test]
fn a_variable_that_is_never_read_is_named_in_the_log() {
    let folder = tempfile::tempdir().expect("folder");
    let log = log_until(
        &folder.path().join("data.rdb"),
        &[
            ("RED_REPLICATION_MODE", "replica"),
            ("RED_PRIMARY_ADDR", "http://127.0.0.1:1"),
        ],
        READY,
    );
    for text in [
        "RED_REPLICATION_MODE is set, but it has no effect; use REDDB_NODE_ROLE",
        "RED_PRIMARY_ADDR is set, but it has no effect; use REDDB_PRIMARY_ADDR",
    ] {
        assert!(log.contains(text), "{log}");
    }
    let log = log_until(&folder.path().join("other.rdb"), &[], READY);
    assert!(!log.contains("has no effect"), "{log}");
}

/// B-578 and B-660: the file sets the format of the log and the backups of a
/// new database. Later the stored values win, and the log says so.
#[test]
fn the_configuration_file_counts_on_the_first_start() {
    let folder = tempfile::tempdir().expect("folder");
    let data = folder.path().join("data.rdb");
    let file = folder.path().join("config.json");
    let path = file.to_str().expect("path");
    let write = |format: &str, seconds: u64| {
        let text = format!(
            r#"{{"logging": {{"format": "{format}"}}, "backup": {{"interval_secs": {seconds}}}}}"#
        );
        std::fs::write(&file, text).expect("write the file");
    };
    let is_json = |log: &str| log.lines().any(|line| line.starts_with('{'));

    write("json", 901);
    let log = log_until(&data, &[("REDDB_CONFIG_FILE", path)], READY);
    assert!(is_json(&log), "{log}");
    assert!(!log.contains("they win"), "{log}");

    write("pretty", 902);
    let log = log_until(&data, &[("REDDB_CONFIG_FILE", path)], READY);
    assert!(is_json(&log), "the stored format stays: {log}");
    for text in ["they win", "`logging.format`", "`backup.interval_secs`"] {
        assert!(log.contains(text), "{text}: {log}");
    }
}
