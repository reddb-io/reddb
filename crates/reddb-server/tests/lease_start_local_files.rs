//! B-597: with `RED_LEASE_REQUIRED=true`, a restart used the last published
//! copy although the local disk had newer confirmed rows. After a takeover the
//! old server replayed its write log over the rows of the new one.
//!
//! Every server here is a process of its own that ends like a killed one.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::lease_loop::{
    prepare_lease_loop_if_required, start_prepared_lease_loop,
};
use reddb_server::storage::backend::LocalBackend;
use reddb_server::storage::profile::{StorageDeployPreset, StoragePackaging};
use reddb_server::{RedDBOptions, RedDBRuntime};

const CHILD: &str = "REDDB_LEASE_START_CHILD";
const CRASH: &str = "REDDB_FILE_SERVERLESS_LOCAL_CRASH_INJECT";
const CRASHED: i32 = 173;
const REMOTE: &str = "remote/main.rdb";
const ROWS_OF_A: &str = "1=A 2=start 4=A 5=A";
const ROWS_OF_B: &str = "1=B 3=start 100=B";

/// A kind of server: preset, and whether its data file is a paged one.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Embedded,
    /// What a default server with a vault has: a paged file and a write log.
    EmbeddedPaged,
    Serverless,
    /// The same with an archived write log. The window is so long that only a
    /// checkpoint and a clean stop publish anything.
    Archive,
    /// A primary, also one that was promoted and starts again. It owns its data
    /// folder and never uses the copy that `HEAD.json` names.
    Primary,
}

const KINDS: [Kind; 4] = [
    Kind::Embedded,
    Kind::EmbeddedPaged,
    Kind::Serverless,
    Kind::Archive,
];

/// One test for each kind of server. Most of the time goes by while a start
/// waits for the end of a killed server's lease, so all kinds in one test take
/// too long on a busy machine.
macro_rules! for_each_kind {
    ($($test:ident),+ $(,)?) => {$(
        mod $test {
            use super::Kind;

            #[test]
            fn embedded() {
                super::$test(Kind::Embedded);
            }

            #[test]
            fn embedded_paged() {
                super::$test(Kind::EmbeddedPaged);
            }

            #[test]
            fn serverless() {
                super::$test(Kind::Serverless);
            }

            #[test]
            fn archive() {
                super::$test(Kind::Archive);
            }
        }
    )+};
}

for_each_kind!(
    confirmed_rows_are_there_after_a_crash,
    an_old_server_does_not_bring_its_rows_back_after_a_takeover,
    without_room_only_a_serverless_server_starts_elsewhere,
    a_kill_after_the_claim_is_noted_is_not_a_takeover,
    a_kill_after_the_claim_is_not_a_takeover,
    of_two_copies_of_a_data_folder_the_first_claim_wins,
    two_running_servers_never_share_a_data_folder,
    a_new_process_waits_for_the_end_of_the_old_one,
);

/// The server with this name calls its data file `main.rdb`.
const OTHER_NAME: &str = "other-name";

struct Store {
    root: tempfile::TempDir,
    kind: Kind,
}

struct Run {
    code: Option<i32>,
    rows: Vec<String>,
    log: String,
}

impl Run {
    fn ok(self) -> Self {
        assert_eq!(self.code, Some(0), "{}", self.log);
        self
    }
}

/// Each start after a kill waits this long. A start on the Windows machines of
/// the CI can take longer than two seconds, and then the lease has ended.
const LEASE_SECONDS: &str = if cfg!(windows) { "8" } else { "2" };

impl Store {
    fn new(kind: Kind) -> Self {
        Self {
            root: tempfile::tempdir().expect("test folder"),
            kind,
        }
    }

    fn data(&self, server: &str) -> PathBuf {
        let name = if server == OTHER_NAME {
            "main.rdb"
        } else {
            "data.rdb"
        };
        self.root.path().join(server).join(name)
    }

    fn generations(&self) -> usize {
        fn manifests(path: &Path) -> usize {
            if path.is_dir() {
                return fs::read_dir(path)
                    .expect("remote folder")
                    .map(|entry| manifests(&entry.expect("entry").path()))
                    .sum();
            }
            usize::from(path.ends_with("MANIFEST.json"))
        }
        manifests(&self.root.path().join("remote"))
    }

    /// Start a server, run `steps` and end it without a clean stop.
    fn run(&self, server: &str, steps: &[&str]) -> Run {
        self.run_with(server, steps, &[])
    }

    fn run_with(&self, server: &str, steps: &[&str], env: &[(&str, &str)]) -> Run {
        let output = self
            .root
            .path()
            .join(format!("rows-{server}-{}.txt", steps.len()));
        let _ = fs::remove_file(&output);
        let mut command = Command::new(std::env::current_exe().expect("test program"));
        command
            .args(["--exact", "lease_start_child", "--nocapture"])
            .env(CHILD, format!("{:?}", self.kind))
            .env("LEASE_START_DATA", self.data(server))
            .env("LEASE_START_OUTPUT", &output)
            .env("LEASE_START_STEPS", steps.join("\n"))
            .env("REDDB_LOCAL_BACKEND_ROOT", self.root.path())
            .env("RED_LEASE_REQUIRED", "true")
            .env("RED_LEASE_TTL_SECS", LEASE_SECONDS)
            .env("RED_LEASE_PREFIX", "leases/")
            .env_remove("RED_SERVERLESS_WAL_ARCHIVE")
            .env_remove(CRASH);
        if matches!(self.kind, Kind::Archive) {
            command
                .env("RED_SERVERLESS_WAL_ARCHIVE", "true")
                .env("RED_WAL_ARCHIVE_INTERVAL_MS", "600000")
                .env("RED_WAL_ARCHIVE_PAUSE_ON_LAG_SECS", "0");
        }
        for (name, value) in env {
            command.env(name, value);
        }
        let done = command.output().expect("run a server");
        Run {
            code: done.status.code(),
            rows: fs::read_to_string(&output)
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect(),
            log: format!(
                "{}{}",
                String::from_utf8_lossy(&done.stdout),
                String::from_utf8_lossy(&done.stderr)
            ),
        }
    }

    fn set_aside(&self, server: &str) -> Vec<PathBuf> {
        let mut folders: Vec<PathBuf> = fs::read_dir(self.root.path().join(server))
            .expect("server folder")
            .map(|entry| entry.expect("entry").path())
            .filter(|path| path.to_string_lossy().contains(".set-aside-"))
            .collect();
        folders.sort();
        folders
    }

    /// The rows of a set-aside folder, read as the log line tells the operator:
    /// from a copy, without the lease.
    fn rows_set_aside(&self, server: &str) -> Vec<String> {
        let folders = self.set_aside(server);
        assert_eq!(folders.len(), 1, "one set of former files: {folders:?}");
        let copy = self.root.path().join("reader");
        let _ = fs::remove_dir_all(&copy);
        copy_tree(&folders[0], &copy);
        self.run_with("reader", &["rows"], &[("RED_LEASE_REQUIRED", "false")])
            .ok()
            .rows
    }

    /// A publishes, makes more changes, and is killed.
    fn killed_with_unpublished_rows(&self) {
        let run = self
            .run(
                "a",
                &[
                    "CREATE TABLE t (id INTEGER, v TEXT)",
                    "INSERT INTO t (id, v) VALUES (1, 'start'), (2, 'start'), (3, 'start')",
                    "checkpoint",
                    "INSERT INTO t (id, v) VALUES (4, 'A')",
                    "UPDATE t SET v = 'A' WHERE id = 1",
                    "INSERT INTO t (id, v) VALUES (5, 'A')",
                    "DELETE FROM t WHERE id = 3",
                    "rows",
                ],
            )
            .ok();
        assert_eq!(run.rows, [ROWS_OF_A]);
    }

    /// B starts with an empty disk and changes the same rows.
    fn taken_over(&self, end: &str) {
        let run = self
            .run(
                "b",
                &[
                    "rows",
                    "DELETE FROM t WHERE id = 2",
                    "UPDATE t SET v = 'B' WHERE id = 1",
                    "INSERT INTO t (id, v) VALUES (100, 'B')",
                    "rows",
                    end,
                ],
            )
            .ok();
        assert_eq!(run.rows, ["1=start 2=start 3=start", ROWS_OF_B]);
    }

    /// Make everything look as v1.62.24 leaves it.
    fn forget_claims(&self, server: &str) {
        let head = self
            .root
            .path()
            .join(format!("{REMOTE}.serverless/HEAD.json"));
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(&head).expect("head")).expect("head JSON");
        value.as_object_mut().expect("object").remove("claim_id");
        fs::write(&head, serde_json::to_vec(&value).expect("encode")).expect("write head");
        let _ = fs::remove_file(self.root.path().join(server).join("data.rdb.lease.json"));
    }
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("create folder");
    for entry in fs::read_dir(from).expect("read folder") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).expect("copy file");
        }
    }
}

fn options(kind: Kind, data: &Path) -> RedDBOptions {
    let preset = match kind {
        Kind::Embedded | Kind::EmbeddedPaged => StorageDeployPreset::Embedded,
        Kind::Serverless | Kind::Archive => StorageDeployPreset::Serverless,
        Kind::Primary => StorageDeployPreset::PrimaryReplicaDev,
    };
    let options = RedDBOptions::persistent(data)
        .with_storage_profile(preset.selection())
        .expect("preset");
    match kind {
        Kind::Primary => options.with_replication(ReplicationConfig::primary()),
        _ => options,
    }
}

/// One start as the server does it. It fails while another lease is alive.
fn boot(kind: Kind, data: &Path) -> Result<RedDBRuntime, String> {
    let mut options = options(kind, data)
        .with_remote_backend(Arc::new(LocalBackend), REMOTE)
        .with_atomic_remote_backend(Arc::new(LocalBackend));
    let plan = prepare_lease_loop_if_required(&mut options).map_err(|err| err.to_string())?;
    let runtime = RedDBRuntime::with_options(options).map_err(|err| err.to_string())?;
    start_prepared_lease_loop(&runtime, plan).map_err(|err| err.to_string())?;
    Ok(runtime)
}

fn rows(runtime: &RedDBRuntime) -> String {
    let result = runtime
        .execute_query("SELECT id, v FROM t ORDER BY id")
        .expect("read rows")
        .result;
    let text = |value: Option<&reddb_types::Value>| match value {
        Some(reddb_types::Value::Text(text)) => text.to_string(),
        Some(reddb_types::Value::Integer(number) | reddb_types::Value::BigInt(number)) => {
            number.to_string()
        }
        other => format!("{other:?}"),
    };
    result
        .records
        .iter()
        .map(|record| format!("{}={}", text(record.get("id")), text(record.get("v"))))
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn lease_start_child() -> ExitCode {
    let kind = match std::env::var(CHILD).ok().as_deref() {
        Some("Embedded") => Kind::Embedded,
        Some("EmbeddedPaged") => Kind::EmbeddedPaged,
        Some("Serverless") => Kind::Serverless,
        Some("Archive") => Kind::Archive,
        Some("Primary") => Kind::Primary,
        _ => return ExitCode::SUCCESS,
    };
    let data = PathBuf::from(std::env::var("LEASE_START_DATA").expect("data path"));
    let leased = std::env::var("RED_LEASE_REQUIRED").as_deref() == Ok("true");
    let head = PathBuf::from(std::env::var("REDDB_LOCAL_BACKEND_ROOT").expect("root"))
        .join(format!("{REMOTE}.serverless/HEAD.json"));
    if matches!(kind, Kind::EmbeddedPaged) && !data.exists() && !head.exists() {
        // The first start of a server with a vault and a remote copy makes a
        // paged file this way. Later starts find out by themselves.
        let mut first = options(kind, &data);
        first.storage_profile.packaging = StoragePackaging::OperationalDirectory;
        first.automatic_disk_residency = false;
        let runtime = RedDBRuntime::with_options(first).expect("create a paged database");
        assert!(runtime.db().is_paged(), "a paged database");
        drop(runtime);
    }
    let runtime = if leased {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match boot(kind, &data) {
                Ok(runtime) => break runtime,
                // A supervisor starts a refused server again and again.
                Err(err) if err.contains("acquire writer lease") => {
                    assert!(Instant::now() < deadline, "no lease: {err}");
                    std::thread::sleep(Duration::from_millis(300));
                }
                Err(err) => {
                    eprintln!("REFUSED: {err}");
                    std::process::exit(3);
                }
            }
        }
    } else {
        RedDBRuntime::with_options(options(kind, &data)).expect("open without a lease")
    };
    let mut output = String::new();
    for step in std::env::var("LEASE_START_STEPS").expect("steps").lines() {
        match step {
            "rows" => output.push_str(&format!("{}\n", rows(&runtime))),
            "health" => {
                use reddb_server::health::HealthProvider;
                let health = runtime.health();
                let path = health
                    .diagnostics
                    .get("writer_lease.newer_rows_not_shown")
                    .map_or("nothing waits", String::as_str);
                output.push_str(&format!("{path}\n"));
            }
            "checkpoint" => runtime.checkpoint().expect("publish"),
            "stop" => {
                // The server tries to make a backup too, unless told otherwise.
                runtime.graceful_shutdown(true).expect("clean stop");
            }
            "kill" => {}
            // Stay open until the test allows the end.
            "hold" => {
                let root = data.parent().and_then(Path::parent).expect("test folder");
                fs::write(root.join("holding"), "").expect("say that it is open");
                let deadline = Instant::now() + Duration::from_secs(120);
                while !root.join("release").exists() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
            sql => {
                runtime.execute_query(sql).expect(sql);
            }
        }
        fs::write(
            std::env::var("LEASE_START_OUTPUT").expect("output"),
            &output,
        )
        .expect("rows");
    }
    // Like a kill: nothing is closed.
    std::process::exit(0);
}

fn confirmed_rows_are_there_after_a_crash(kind: Kind) {
    let store = Store::new(kind);
    store.killed_with_unpublished_rows();
    let second = store
        .run("a", &["rows", "INSERT INTO t (id, v) VALUES (6, 'A')"])
        .ok();
    assert_eq!(second.rows, [ROWS_OF_A], "{kind:?}: {}", second.log);
    let third = store.run("a", &["rows"]).ok();
    assert_eq!(third.rows, [format!("{ROWS_OF_A} 6=A")], "{kind:?}");
    assert!(store.set_aside("a").is_empty(), "{kind:?}");
    assert!(
        third.log.contains("started with the local data"),
        "{}",
        third.log
    );
    // A new server still gets what was published.
    store.run("a", &["checkpoint"]).ok();
    let new = store.run("b", &["rows"]).ok();
    assert_eq!(new.rows, [format!("{ROWS_OF_A} 6=A")], "{kind:?}");
}

fn an_old_server_does_not_bring_its_rows_back_after_a_takeover(kind: Kind) {
    for end in ["stop", "checkpoint"] {
        let store = Store::new(kind);
        store.killed_with_unpublished_rows();
        store.taken_over(end);
        let back = store.run("a", &["rows"]).ok();
        assert_eq!(back.rows, [ROWS_OF_B], "{kind:?} {end}: {}", back.log);
        assert_eq!(store.rows_set_aside("a"), [ROWS_OF_A], "{kind:?} {end}");
        let folder = store.set_aside("a")[0].display().to_string();
        assert!(back.log.contains(&folder), "{}", back.log);

        let again = store
            .run(
                "a",
                &["rows", "INSERT INTO t (id, v) VALUES (200, 'A')", "stop"],
            )
            .ok();
        assert_eq!(again.rows, [ROWS_OF_B], "{kind:?} {end}");
        assert_eq!(store.set_aside("a").len(), 1, "{kind:?} {end}");
        let third = store.run("c", &["rows"]).ok();
        assert_eq!(third.rows, [format!("{ROWS_OF_B} 200=A")], "{kind:?} {end}");
    }
}

#[test]
fn a_claim_without_a_publication_counts_as_a_takeover() {
    for kind in KINDS {
        let store = Store::new(kind);
        store.killed_with_unpublished_rows();
        let other = store.run("b", &["rows", "kill"]).ok();
        assert_eq!(other.rows, ["1=start 2=start 3=start"], "{kind:?}");
        let back = store.run("a", &["rows"]).ok();
        assert_eq!(back.rows, ["1=start 2=start 3=start"], "{kind:?}");
        assert_eq!(store.rows_set_aside("a"), [ROWS_OF_A], "{kind:?}");
    }
}

#[test]
fn a_clean_stop_leaves_nothing_to_set_aside() {
    for kind in KINDS {
        let store = Store::new(kind);
        store.killed_with_unpublished_rows();
        store.run("a", &["rows", "stop"]).ok();
        store
            .run("b", &["INSERT INTO t (id, v) VALUES (100, 'B')", "stop"])
            .ok();
        let back = store.run("a", &["rows"]).ok();
        assert_eq!(back.rows, [format!("{ROWS_OF_A} 100=B")], "{kind:?}");
        assert!(store.set_aside("a").is_empty(), "{kind:?}: {}", back.log);
    }
}

#[test]
fn the_first_start_after_an_upgrade_shows_what_the_old_version_showed() {
    for kind in KINDS {
        let store = Store::new(kind);
        store.killed_with_unpublished_rows();
        store.forget_claims("a");
        // The old version kept the rows of a paged embedded file, because it
        // replayed the write log, and lost them in the other cases.
        let expected = match kind {
            Kind::EmbeddedPaged => ROWS_OF_A,
            _ => "1=start 2=start 3=start",
        };
        for _ in 0..2 {
            let start = store.run("a", &["rows"]).ok();
            assert_eq!(start.rows, [expected], "{kind:?}: {}", start.log);
            assert_eq!(store.rows_set_aside("a"), [ROWS_OF_A], "{kind:?}");
        }
    }
}

/// Kill the server at each step of a start that replaces its files. One test
/// for each case, because each needs dozens of server starts.
fn kill_at_any_step(kind: Kind, upgrade: bool) {
    for point in [
        "downloaded",
        "replacement_noted",
        "sidecar_set_aside",
        "data_set_aside",
        "set_aside_noted",
        "sidecars_removed",
        "sidecar_installed",
        "installed",
        "done",
    ] {
        if point == "sidecar_installed" && !matches!(kind, Kind::Archive) {
            continue; // The other copies are one file.
        }
        let case = format!("{kind:?} upgrade={upgrade} {point}");
        let store = Store::new(kind);
        store.killed_with_unpublished_rows();
        let expected = if upgrade {
            store.forget_claims("a");
            match kind {
                Kind::EmbeddedPaged => ROWS_OF_A,
                _ => "1=start 2=start 3=start",
            }
        } else {
            store.taken_over("stop");
            ROWS_OF_B
        };
        for _ in 0..2 {
            let killed = store.run_with("a", &["rows"], &[(CRASH, point)]);
            // A single-file database has no other files to move, and
            // nothing is left to do after a kill at the last step.
            assert!(
                killed.code == Some(CRASHED) || matches!(point, "sidecar_set_aside" | "done"),
                "{case}: {}",
                killed.log
            );
        }
        let back = store.run("a", &["rows"]).ok();
        assert_eq!(back.rows, [expected], "{case}: {}", back.log);
        assert_eq!(store.rows_set_aside("a"), [ROWS_OF_A], "{case}");
    }
}

#[test]
fn a_kill_at_any_step_leaves_one_complete_history_embedded() {
    kill_at_any_step(Kind::Embedded, false);
}

#[test]
fn a_kill_at_any_step_leaves_one_complete_history_embedded_upgrade() {
    kill_at_any_step(Kind::Embedded, true);
}

#[test]
fn a_kill_at_any_step_leaves_one_complete_history_paged() {
    kill_at_any_step(Kind::EmbeddedPaged, false);
}

#[test]
fn a_kill_at_any_step_leaves_one_complete_history_paged_upgrade() {
    kill_at_any_step(Kind::EmbeddedPaged, true);
}

#[test]
fn a_kill_at_any_step_leaves_one_complete_history_serverless() {
    kill_at_any_step(Kind::Serverless, false);
}

#[test]
fn a_kill_at_any_step_leaves_one_complete_history_serverless_upgrade() {
    kill_at_any_step(Kind::Serverless, true);
}

#[test]
fn a_kill_at_any_step_leaves_one_complete_history_archive() {
    kill_at_any_step(Kind::Archive, false);
}

#[test]
fn a_kill_at_any_step_leaves_one_complete_history_archive_upgrade() {
    kill_at_any_step(Kind::Archive, true);
}

/// Up to v1.62.26 a start with an archive always loaded the remote copy into a
/// temporary folder, so it never saw the rows of the crash before it.
#[test]
fn an_archive_keeps_the_rows_of_every_crash() {
    let store = Store::new(Kind::Archive);
    store
        .run(
            "a",
            &[
                "CREATE TABLE t (id INTEGER, v TEXT)",
                "INSERT INTO t (id, v) VALUES (1, 'A')",
                "checkpoint",
                "INSERT INTO t (id, v) VALUES (2, 'A')",
            ],
        )
        .ok();
    let mut expected = "1=A 2=A".to_string();
    for id in 3..6 {
        let insert = format!("INSERT INTO t (id, v) VALUES ({id}, 'A')");
        let start = store.run("a", &["rows", &insert]).ok();
        assert_eq!(start.rows, [expected.as_str()], "{}", start.log);
        assert!(start.log.contains("s ago"), "{}", start.log);
        expected.push_str(&format!(" {id}=A"));
    }
    // The start itself has published what it found.
    let other = store.run("b", &["rows"]).ok();
    assert_eq!(other.rows, ["1=A 2=A 3=A 4=A"], "{}", other.log);
}

/// After a crash the start uploads the local files. Until all of them are
/// there and the head names them, the former generation is the valid one.
#[test]
fn a_kill_during_the_upload_leaves_the_former_generation_valid() {
    let upload = [(CRASH, "generation_partly_uploaded")];
    let store = Store::new(Kind::Archive);
    store.killed_with_unpublished_rows();
    let head_path = store
        .root
        .path()
        .join(format!("{REMOTE}.serverless/HEAD.json"));
    let head = fs::read(&head_path).expect("head");
    for _ in 0..3 {
        let killed = store.run_with("a", &["rows"], &upload);
        assert_eq!(killed.code, Some(CRASHED), "{}", killed.log);
        assert_eq!(fs::read(&head_path).expect("head"), head);
    }
    let back = store.run("a", &["rows"]).ok();
    assert_eq!(back.rows, [ROWS_OF_A], "{}", back.log);
    assert!(store.set_aside("a").is_empty(), "{}", back.log);
    assert_eq!(store.run("b", &["rows"]).ok().rows, [ROWS_OF_A]);

    // The first disk is lost after such kills.
    let store = Store::new(Kind::Archive);
    store.killed_with_unpublished_rows();
    for _ in 0..3 {
        let killed = store.run_with("a", &["rows"], &upload);
        assert_eq!(killed.code, Some(CRASHED), "{}", killed.log);
    }
    fs::remove_dir_all(store.root.path().join("a")).expect("lose the disk");
    let other = store.run("b", &["rows"]).ok();
    assert_eq!(other.rows, ["1=start 2=start 3=start"], "{}", other.log);
}

/// One folder for each time that rows were on this disk only.
#[test]
fn a_set_aside_folder_is_never_replaced() {
    let store = Store::new(Kind::Archive);
    store.killed_with_unpublished_rows();
    for (round, folders) in [(1, 1), (2, 2)] {
        store.run("b", &["rows", "stop"]).ok();
        let own = format!("INSERT INTO t (id, v) VALUES (4{round}, 'own')");
        let back = store.run("a", &["rows", &own]).ok();
        assert_eq!(store.set_aside("a").len(), folders, "{}", back.log);
        assert!(back.log.contains(" bytes)"), "{}", back.log);
    }
    // Takeovers after clean stops add none.
    store.run("a", &["stop"]).ok();
    for _ in 0..2 {
        store.run("b", &["rows", "stop"]).ok();
        store.run("a", &["rows", "stop"]).ok();
    }
    assert_eq!(store.set_aside("a").len(), 2);
}

#[test]
fn a_clean_restart_continues_the_archive() {
    let store = Store::new(Kind::Archive);
    store
        .run(
            "a",
            &[
                "CREATE TABLE t (id INTEGER, v TEXT)",
                "INSERT INTO t (id, v) VALUES (1, 'A')",
                "stop",
            ],
        )
        .ok();
    let generations = store.generations();
    let mut expected = "1=A".to_string();
    for id in 2..4 {
        let insert = format!("INSERT INTO t (id, v) VALUES ({id}, 'A')");
        let start = store.run("a", &["rows", &insert, "stop"]).ok();
        assert_eq!(start.rows, [expected.as_str()], "{}", start.log);
        expected.push_str(&format!(" {id}=A"));
    }
    assert_eq!(store.generations(), generations, "no upload of everything");
    // A server that calls its data file something else reads all parts.
    let other = store
        .run(
            OTHER_NAME,
            &["rows", "INSERT INTO t (id, v) VALUES (4, 'A')"],
        )
        .ok();
    assert_eq!(other.rows, [expected.as_str()], "{}", other.log);
    let again = store.run(OTHER_NAME, &["rows"]).ok();
    assert_eq!(again.rows, [format!("{expected} 4=A")], "{}", again.log);
    // Nothing was lost by the first one, so it keeps no second copy.
    let back = store.run("a", &["rows"]).ok();
    assert_eq!(back.rows, [format!("{expected} 4=A")], "{}", back.log);
    assert!(store.set_aside("a").is_empty(), "{}", back.log);
}

/// The head stays the same while its writer archives more.
#[test]
fn a_loaded_copy_is_loaded_again_when_more_was_archived() {
    let store = Store::new(Kind::Archive);
    store
        .run(
            "a",
            &[
                "CREATE TABLE t (id INTEGER, v TEXT)",
                "INSERT INTO t (id, v) VALUES (1, 'A')",
                "stop",
            ],
        )
        .ok();
    let ttl = [("RED_LEASE_TTL_SECS", "60")];
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            store.run_with(
                "a",
                &["INSERT INTO t (id, v) VALUES (2, 'A')", "hold", "stop"],
                &ttl,
            )
        });
        let deadline = Instant::now() + Duration::from_secs(60);
        while !store.root.path().join("holding").exists() {
            assert!(Instant::now() < deadline && !writer.is_finished());
            std::thread::sleep(Duration::from_millis(50));
        }
        let loaded = store.run_with("b", &["rows"], &[(CRASH, "done")]);
        fs::write(store.root.path().join("release"), "").expect("release");
        assert_eq!(loaded.code, Some(CRASHED), "{}", loaded.log);
        writer.join().expect("writer").ok();
    });
    let start = store.run("b", &["rows"]).ok();
    assert_eq!(start.rows, ["1=A 2=A"], "{}", start.log);
    assert!(store.set_aside("b").is_empty(), "{}", start.log);
}

#[test]
fn a_damaged_copy_changes_nothing() {
    for kind in KINDS {
        let store = Store::new(kind);
        store.killed_with_unpublished_rows();
        store.taken_over("stop");
        let before = fs::read(store.data("a")).expect("local data");

        let head: serde_json::Value = serde_json::from_slice(
            &fs::read(
                store
                    .root
                    .path()
                    .join(format!("{REMOTE}.serverless/HEAD.json")),
            )
            .expect("head"),
        )
        .expect("head JSON");
        let copy = store
            .root
            .path()
            .join(head["snapshot_key"].as_str().expect("snapshot key"));
        let whole = fs::read(&copy).expect("remote copy");
        fs::write(&copy, vec![7u8; whole.len()]).expect("damage the copy");
        let refused = store.run("a", &["rows"]);
        assert_eq!(refused.code, Some(3), "{kind:?}: {}", refused.log);
        assert!(refused.log.contains("were not changed"), "{}", refused.log);
        assert_eq!(fs::read(store.data("a")).expect("local data"), before);
        assert!(store.set_aside("a").is_empty(), "{kind:?}");

        fs::write(&copy, whole).expect("repair the copy");
        assert_eq!(store.run("a", &["rows"]).ok().rows, [ROWS_OF_B], "{kind:?}");
    }
}

#[test]
fn a_start_without_a_lease_is_as_before() {
    let store = Store::new(Kind::Serverless);
    let off = [("RED_LEASE_REQUIRED", "false")];
    let steps = [
        "CREATE TABLE t (id INTEGER, v TEXT)",
        "INSERT INTO t (id, v) VALUES (1, 'A')",
        "rows",
    ];
    assert_eq!(store.run_with("a", &steps, &off).ok().rows, ["1=A"]);
    assert_eq!(store.run_with("a", &["rows"], &off).ok().rows, ["1=A"]);
    let names: Vec<String> = fs::read_dir(store.root.path().join("a"))
        .expect("folder")
        .map(|entry| entry.expect("entry").file_name().to_string_lossy().into())
        .collect();
    assert!(
        !names.iter().any(|name| name.contains("lease")),
        "{names:?}"
    );
}

#[test]
fn a_primary_keeps_its_own_data() {
    let mut store = Store::new(Kind::Primary);
    store.killed_with_unpublished_rows();
    // Another kind of server leaves a HEAD.json in the same store.
    store.kind = Kind::Embedded;
    store
        .run("b", &["CREATE TABLE other (id INTEGER)", "checkpoint"])
        .ok();
    assert!(store
        .root
        .path()
        .join(format!("{REMOTE}.serverless/HEAD.json"))
        .exists());
    store.kind = Kind::Primary;
    for _ in 0..2 {
        let start = store.run("a", &["rows"]).ok();
        assert_eq!(start.rows, [ROWS_OF_A], "{}", start.log);
    }
    assert!(store.set_aside("a").is_empty());
    assert!(!store
        .root
        .path()
        .join("a")
        .join("data.rdb.lease.json")
        .exists());
}

/// A folder in the place of the download stands for a full disk.
fn without_room_only_a_serverless_server_starts_elsewhere(kind: Kind) {
    for takeover in [true, false] {
        let case = format!("{kind:?} takeover={takeover}");
        let store = Store::new(kind);
        store.killed_with_unpublished_rows();
        let published = if takeover {
            store.taken_over("stop");
            ROWS_OF_B
        } else {
            "1=start 2=start 3=start"
        };
        let before = fs::read(store.data("a")).expect("local data");
        let blocked = store.root.path().join("a").join("data.rdb.lease-incoming");
        fs::create_dir(&blocked).expect("block the download");
        let blocked_files = store.root.path().join("a/data.rdb.lease-incoming-files");
        fs::write(&blocked_files, "").expect("block a download of several files");
        let start = store.run("a", &["rows", "health"]);
        match (kind, takeover) {
            (Kind::Serverless | Kind::Archive, _) => {
                let start = start.ok();
                let data = store.data("a").display().to_string();
                assert_eq!(start.rows, [published, &data], "{case}: {}", start.log);
                assert!(start.log.contains("NEWER CONFIRMED ROWS"), "{}", start.log);
                assert!(start.log.contains("in a temporary folder"), "{}", start.log);
            }
            (_, true) => {
                assert_eq!(start.code, Some(3), "{case}: {}", start.log);
                assert!(start.log.contains("were not changed"), "{}", start.log);
            }
            // Nothing has to be downloaded.
            (_, false) => assert_eq!(start.ok().rows, [ROWS_OF_A, "nothing waits"], "{case}"),
        }
        assert!(store.set_aside("a").is_empty(), "{case}");
        if takeover || matches!(kind, Kind::Serverless | Kind::Archive) {
            assert_eq!(fs::read(store.data("a")).expect("local data"), before);
            fs::remove_dir(&blocked).expect("make room");
            fs::remove_file(&blocked_files).expect("make room");
            let back = store.run("a", &["rows"]).ok();
            assert_eq!(back.rows, [published], "{case}: {}", back.log);
            assert_eq!(store.rows_set_aside("a"), [ROWS_OF_A], "{case}");
        }
    }
}

fn a_kill_during_a_claim_is_not_a_takeover(kind: Kind, point: &str) {
    let case = format!("{kind:?} {point}");
    let store = Store::new(kind);
    store.killed_with_unpublished_rows();
    for _ in 0..3 {
        let killed = store.run_with("a", &["rows"], &[(CRASH, point)]);
        assert_eq!(killed.code, Some(CRASHED), "{case}: {}", killed.log);
    }
    let back = store.run("a", &["rows"]).ok();
    assert_eq!(back.rows, [ROWS_OF_A], "{case}: {}", back.log);
    assert!(store.set_aside("a").is_empty(), "{case}");

    // The same for a server that has just loaded the remote copy.
    let killed = store.run_with("b", &["rows"], &[(CRASH, point)]);
    assert_eq!(killed.code, Some(CRASHED), "{case}: {}", killed.log);
    let new = store.run("b", &["rows"]).ok();
    // With the archive, the start above has published every row.
    let published = match kind {
        Kind::Archive => ROWS_OF_A,
        _ => "1=start 2=start 3=start",
    };
    assert_eq!(new.rows, [published], "{case}");
    assert!(store.set_aside("b").is_empty(), "{case}");
    // Now it has taken over from the first one.
    store.run("a", &["rows"]).ok();
    assert_eq!(store.rows_set_aside("a"), [ROWS_OF_A], "{case}");
}

fn a_kill_after_the_claim_is_noted_is_not_a_takeover(kind: Kind) {
    a_kill_during_a_claim_is_not_a_takeover(kind, "claim_noted");
}

fn a_kill_after_the_claim_is_not_a_takeover(kind: Kind) {
    a_kill_during_a_claim_is_not_a_takeover(kind, "claimed");
}

fn of_two_copies_of_a_data_folder_the_first_claim_wins(kind: Kind) {
    let store = Store::new(kind);
    store.killed_with_unpublished_rows();
    copy_tree(
        &store.root.path().join("a"),
        &store.root.path().join("copy"),
    );
    let first = store
        .run(
            "copy",
            &[
                "rows",
                "INSERT INTO t (id, v) VALUES (300, 'C')",
                "checkpoint",
                "INSERT INTO t (id, v) VALUES (301, 'C')",
                "rows",
            ],
        )
        .ok();
    let published = format!("{ROWS_OF_A} 300=C");
    let own = format!("{published} 301=C");
    assert_eq!(first.rows, [ROWS_OF_A, own.as_str()], "{kind:?}");

    let second = store.run("a", &["rows"]).ok();
    assert_eq!(
        second.rows,
        [published.as_str()],
        "{kind:?}: {}",
        second.log
    );
    assert_eq!(store.rows_set_aside("a"), [ROWS_OF_A], "{kind:?}");

    let back = store.run("copy", &["rows"]).ok();
    assert_eq!(back.rows, [published.as_str()], "{kind:?}: {}", back.log);
    assert_eq!(store.rows_set_aside("copy"), [own.as_str()], "{kind:?}");
}

/// The holder runs without a lease, as one whose lease ended while it hangs.
fn two_running_servers_never_share_a_data_folder(kind: Kind) {
    for takeover in [false, true] {
        let case = format!("{kind:?} takeover={takeover}");
        let store = Store::new(kind);
        store.killed_with_unpublished_rows();
        if takeover {
            store.taken_over("stop");
        }
        std::thread::scope(|scope| {
            let holder = scope.spawn(|| {
                store.run_with(
                    "a",
                    &["INSERT INTO t (id, v) VALUES (7, 'H')", "hold", "rows"],
                    &[("RED_LEASE_REQUIRED", "false")],
                )
            });
            let deadline = Instant::now() + Duration::from_secs(60);
            while !store.root.path().join("holding").exists() {
                assert!(Instant::now() < deadline && !holder.is_finished(), "{case}");
                std::thread::sleep(Duration::from_millis(50));
            }
            let refused = store.run("a", &["rows", "rows"]);
            fs::write(store.root.path().join("release"), "").expect("release");
            assert_eq!(refused.code, Some(3), "{case}: {}", refused.log);
            let held = holder.join().expect("holder").ok();
            assert_eq!(held.rows, [format!("{ROWS_OF_A} 7=H")], "{case}");
        });
        assert!(store.set_aside("a").is_empty(), "{case}");
        let after = store.run("a", &["rows"]).ok();
        if takeover {
            assert_eq!(after.rows, [ROWS_OF_B], "{case}: {}", after.log);
            assert_eq!(store.rows_set_aside("a"), [format!("{ROWS_OF_A} 7=H")]);
        } else {
            assert_eq!(after.rows, [format!("{ROWS_OF_A} 7=H")], "{case}");
        }
    }
}

/// A normal restart in which the new process starts before the old one ends.
fn a_new_process_waits_for_the_end_of_the_old_one(kind: Kind) {
    for end in ["stop", "kill"] {
        let case = format!("{kind:?} {end}");
        let store = Store::new(kind);
        store.killed_with_unpublished_rows();
        let ttl = [("RED_LEASE_TTL_SECS", "6")];
        std::thread::scope(|scope| {
            let old = scope.spawn(|| {
                store.run_with(
                    "a",
                    &["INSERT INTO t (id, v) VALUES (6, 'A')", "hold", end],
                    &ttl,
                )
            });
            let deadline = Instant::now() + Duration::from_secs(60);
            while !store.root.path().join("holding").exists() {
                assert!(Instant::now() < deadline && !old.is_finished(), "{case}");
                std::thread::sleep(Duration::from_millis(50));
            }
            let new = scope.spawn(|| store.run_with("a", &["rows"], &ttl));
            std::thread::sleep(Duration::from_secs(2));
            assert!(!new.is_finished(), "{case}: it did not wait");
            fs::write(store.root.path().join("release"), "").expect("release");
            old.join().expect("old").ok();
            let new = new.join().expect("new").ok();
            assert_eq!(
                new.rows,
                [format!("{ROWS_OF_A} 6=A")],
                "{case}: {}",
                new.log
            );
            assert!(new.log.contains("Waiting for its end"), "{}", new.log);
        });
        assert!(store.set_aside("a").is_empty(), "{case}");
    }
}
