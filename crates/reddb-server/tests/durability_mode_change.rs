//! B-664: the durability mode can change while clients write. A kill after it
//! loses no confirmed row, checkpoints go on, and so do writes.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use reddb_server::api::DurabilityMode;
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const CHILD: &str = "REDDB_DURABILITY_CHANGE_CHILD";
/// Confirmed rows of each client in each mode.
const ROWS: u64 = 25;

fn open(path: &Path, mode: &str) -> RedDBRuntime {
    let (mode, _) = DurabilityMode::parse_spec(mode).expect("mode");
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_auto_checkpoint(0)
            .with_durability_mode(mode),
    )
    .expect("runtime")
}

fn exec(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn confirmed_path(path: &Path, client: u64) -> PathBuf {
    path.with_extension(format!("confirmed-{client}"))
}

/// Clients insert one row after the other and note each confirmed one, while
/// the mode changes. Then wait to be killed.
fn child(path: &Path, clients: u64, modes: &[&str]) -> ! {
    let runtime = open(path, modes[0]);
    exec(&runtime, "CREATE TABLE changes (id INTEGER, note TEXT)");
    runtime.checkpoint().expect("first checkpoint");
    let step = AtomicU64::new(0);
    let written: Vec<AtomicU64> = (0..clients).map(|_| AtomicU64::new(0)).collect();
    std::thread::scope(|scope| {
        for client in 0..clients {
            let (runtime, step, written) = (&runtime, &step, &written[client as usize]);
            scope.spawn(move || {
                set_current_connection_id(7000 + client);
                let mut confirmed =
                    std::fs::File::create(confirmed_path(path, client)).expect("confirmed rows");
                let mut row = 0;
                while row < ROWS * (step.load(Ordering::Acquire) + 1)
                    || step.load(Ordering::Acquire) + 1 < modes.len() as u64
                {
                    let id = client * 1_000_000 + row;
                    exec(
                        runtime,
                        &format!("INSERT INTO changes (id, note) VALUES ({id}, 'row {id}')"),
                    );
                    writeln!(confirmed, "{id}").expect("note a confirmed row");
                    row += 1;
                    written.store(row, Ordering::Release);
                }
                clear_current_connection_id();
            });
        }
        // Between two writes of every client, never after a pause of them.
        for (number, mode) in modes.iter().enumerate().skip(1) {
            let enough = ROWS * number as u64;
            while written
                .iter()
                .any(|rows| rows.load(Ordering::Acquire) < enough)
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            exec(&runtime, &format!("SET CONFIG durability.mode = '{mode}'"));
            step.store(number as u64, Ordering::Release);
        }
    });
    std::fs::write(path.with_extension("ready"), b"written").expect("publish readiness");
    loop {
        std::thread::park();
    }
}

fn run_and_kill(test: &str, path: &Path) {
    let ready = path.with_extension("ready");
    let mut process = Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, path)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("writer");
    let deadline = Instant::now() + Duration::from_secs(120);
    while !ready.exists() {
        assert!(
            process.try_wait().expect("writer status").is_none(),
            "the writer stopped too early"
        );
        if Instant::now() >= deadline {
            process.kill().expect("stop stuck writer");
            panic!("the writer did not finish within 120 seconds");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    process.kill().expect("kill writer");
    assert!(!process.wait().expect("reap writer").success());
}

fn stored(runtime: &RedDBRuntime) -> Vec<u64> {
    let mut ids: Vec<u64> = runtime
        .execute_query("SELECT id FROM changes")
        .expect("read rows")
        .result
        .records
        .iter()
        .map(|record| match record.get("id") {
            Some(Value::Integer(id)) => *id as u64,
            other => panic!("id: {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn keeps_confirmed_rows(test: &str, clients: u64, modes: &[&str]) {
    if let Some(path) = std::env::var_os(CHILD) {
        child(Path::new(&path), clients, modes);
    }
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("changes.rdb");
    run_and_kill(test, &path);

    let mut confirmed: Vec<u64> = (0..clients)
        .flat_map(|client| {
            std::fs::read_to_string(confirmed_path(&path, client))
                .expect("confirmed rows")
                .lines()
                .map(|line| line.parse().expect("id"))
                .collect::<Vec<u64>>()
        })
        .collect();
    confirmed.sort_unstable();
    assert!(confirmed.len() as u64 >= clients * ROWS * modes.len() as u64);

    let last = modes[modes.len() - 1];
    let runtime = open(&path, last);
    assert_eq!(stored(&runtime), confirmed, "after the kill");
    // The same change once more, now with a checkpoint after each mode.
    let mut expected = confirmed;
    for (number, mode) in modes.iter().enumerate() {
        exec(&runtime, &format!("SET CONFIG durability.mode = '{mode}'"));
        let id = 900_000_000 + number as u64;
        exec(
            &runtime,
            &format!("INSERT INTO changes (id, note) VALUES ({id}, 'later')"),
        );
        expected.push(id);
        runtime
            .checkpoint()
            .unwrap_or_else(|error| panic!("checkpoint in {mode}: {error}"));
    }
    let report = runtime.graceful_shutdown(false).expect("shutdown");
    assert!(report.final_checkpoint, "{report:?}");
    drop(runtime);
    assert_eq!(stored(&open(&path, last)), expected, "after a normal stop");
}

#[test]
fn one_client_from_strict_to_grouped() {
    keeps_confirmed_rows(
        "one_client_from_strict_to_grouped",
        1,
        &["strict", "grouped"],
    );
}

#[test]
fn one_client_from_grouped_to_strict_and_back() {
    keeps_confirmed_rows(
        "one_client_from_grouped_to_strict_and_back",
        1,
        &["grouped", "strict", "grouped"],
    );
}

/// Also the rows between the two changes.
#[test]
fn one_client_from_strict_to_grouped_and_back() {
    keeps_confirmed_rows(
        "one_client_from_strict_to_grouped_and_back",
        1,
        &["strict", "grouped", "strict"],
    );
}

/// `async` may lose its last rows at a kill, so it isn't the last mode.
#[test]
fn eight_clients_through_every_mode_to_grouped() {
    keeps_confirmed_rows(
        "eight_clients_through_every_mode_to_grouped",
        8,
        &["strict", "async", "strict", "grouped", "async", "grouped"],
    );
}

#[test]
fn eight_clients_through_every_mode_to_strict() {
    keeps_confirmed_rows(
        "eight_clients_through_every_mode_to_strict",
        8,
        &["grouped", "strict", "grouped", "async", "strict"],
    );
}

/// Without a kill: only writes, a change of mode, more writes and a stop.
#[test]
fn a_normal_stop_after_a_change_keeps_every_row() {
    for modes in [
        ["strict", "grouped"],
        ["strict", "async"],
        ["grouped", "strict"],
        ["async", "strict"],
    ] {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("changes.rdb");
        let runtime = open(&path, modes[0]);
        exec(&runtime, "CREATE TABLE changes (id INTEGER, note TEXT)");
        for id in 0..2 * ROWS {
            if id == ROWS {
                exec(
                    &runtime,
                    &format!("SET CONFIG durability.mode = '{}'", modes[1]),
                );
            }
            exec(
                &runtime,
                &format!("INSERT INTO changes (id, note) VALUES ({id}, 'row {id}')"),
            );
        }
        let stopped = runtime.graceful_shutdown(false);
        drop(runtime);
        let kept = stored(&open(&path, modes[1]));
        assert_eq!(
            kept,
            (0..2 * ROWS).collect::<Vec<_>>(),
            "{modes:?}: {stopped:?}"
        );
        let report = stopped.expect("shutdown");
        assert!(report.final_checkpoint, "{modes:?}: {report:?}");
    }
}
