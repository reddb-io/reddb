//! `SET CONFIG durability.mode` also counts after a restart, until the server
//! starts with another mode.

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use reddb_server::api::DurabilityMode::{self, Async, Strict, WalDurableGrouped};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const CHILD: &str = "REDDB_DURABILITY_RESTART_CHILD";

/// Start with this mode, as `REDDB_DURABILITY` does.
fn open(options: RedDBOptions, start: &str) -> RedDBRuntime {
    let (mode, window_ms) = DurabilityMode::parse_spec(start).expect("mode");
    let options = options.with_durability_mode(mode);
    let options = match window_ms {
        Some(window_ms) => options.with_group_commit_window_ms(window_ms),
        None => options,
    };
    RedDBRuntime::with_options(options).expect("runtime")
}

fn exec(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn set(runtime: &RedDBRuntime, mode: &str) {
    exec(runtime, &format!("SET CONFIG durability.mode = '{mode}'"));
}

/// The mode in use, which must be the one that `SHOW CONFIG` tells.
fn mode(runtime: &RedDBRuntime) -> DurabilityMode {
    let shown = runtime
        .execute_query("SHOW CONFIG durability.mode")
        .expect("setting");
    let rows = &shown.result.records;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let Some(Value::Text(shown)) = rows[0].get("value") else {
        panic!("{rows:?}");
    };
    let in_use = runtime.db().store().effective_durability_mode();
    assert_eq!(DurabilityMode::from_str(shown), Some(in_use), "{shown}");
    in_use
}

fn every_kind_of_file(test: impl Fn(&dyn Fn() -> RedDBOptions)) {
    let directory = tempfile::tempdir().expect("directory");
    let folder = directory.path().join("folder.rdb");
    test(&|| RedDBOptions::persistent(&folder));
    let file = directory.path().join("file.rdb");
    test(&|| RedDBOptions::embedded_single_file(&file).expect("options"));
}

#[test]
fn the_setting_counts_at_every_later_start() {
    every_kind_of_file(|options| {
        for (start, setting, expected) in [
            ("async_window(1000)", "sync", WalDurableGrouped),
            ("async", "strict", Strict),
            ("sync", "async_window(1000)", Async),
        ] {
            let runtime = open(options(), start);
            set(&runtime, setting);
            assert_eq!(mode(&runtime), expected);
            drop(runtime);
            for _ in 0..2 {
                assert_eq!(mode(&open(options(), start)), expected, "{start}");
            }
        }
    });
}

#[test]
fn another_mode_at_the_start_replaces_the_setting() {
    every_kind_of_file(|options| {
        let runtime = open(options(), "async_window(1000)");
        set(&runtime, "sync");
        drop(runtime);
        assert_eq!(mode(&open(options(), "strict")), Strict);
        // The old setting doesn't come back.
        assert_eq!(mode(&open(options(), "async_window(1000)")), Async);
    });
}

#[test]
fn without_a_setting_the_start_decides() {
    every_kind_of_file(|options| {
        for (start, expected) in [
            ("sync", WalDurableGrouped),
            ("async_window(1000)", Async),
            ("async_window(1000)", Async),
            ("strict", Strict),
            ("sync", WalDurableGrouped),
        ] {
            assert_eq!(mode(&open(options(), start)), expected, "{start}");
        }
    });
}

/// Longer than this test takes to stop the writer.
const START: &str = "async_window(60000)";

#[test]
fn a_synced_write_does_not_wait_for_the_window_of_the_start() {
    every_kind_of_file(|options| {
        let runtime = open(options(), START);
        exec(&runtime, "CREATE TABLE quick (id INTEGER)");
        let start = Instant::now();
        set(&runtime, "sync");
        exec(&runtime, "INSERT INTO quick (id) VALUES (1)");
        assert!(start.elapsed() < Duration::from_secs(30));
    });
}

/// Set `sync`, restart, confirm rows and wait to be killed.
fn writer(path: &Path) -> ! {
    let options = || RedDBOptions::persistent(path).with_auto_checkpoint(0);
    let runtime = open(options(), START);
    exec(&runtime, "CREATE TABLE kept (id INTEGER)");
    set(&runtime, "sync");
    drop(runtime);
    let runtime = open(options(), START);
    for id in 0..40 {
        exec(&runtime, &format!("INSERT INTO kept (id) VALUES ({id})"));
    }
    std::fs::write(path.with_extension("ready"), b"written").expect("publish readiness");
    loop {
        std::thread::park();
    }
}

#[test]
fn a_kill_after_the_restart_loses_no_confirmed_row() {
    if let Some(path) = std::env::var_os(CHILD) {
        writer(Path::new(&path));
    }
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("kept.rdb");
    let test = "a_kill_after_the_restart_loses_no_confirmed_row";
    let mut process = Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, &path)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("writer");
    let deadline = Instant::now() + Duration::from_secs(60);
    while !path.with_extension("ready").exists() {
        assert!(
            process.try_wait().expect("writer status").is_none(),
            "the writer stopped too early"
        );
        if Instant::now() >= deadline {
            process.kill().expect("stop stuck writer");
            panic!("the writer did not finish within 60 seconds");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    process.kill().expect("kill writer");
    assert!(!process.wait().expect("reap writer").success());

    let runtime = open(RedDBOptions::persistent(&path), START);
    let rows = runtime
        .execute_query("SELECT id FROM kept")
        .expect("read rows");
    assert_eq!(rows.result.records.len(), 40);
}
