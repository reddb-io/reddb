//! A server with a log whose last write a power cut left incomplete, and with
//! one that is damaged elsewhere.

use reddb_file::{WalFrames, WAL_FILE_HEADER_BYTES};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};

const ROWS: usize = 24;
const BLOCK: usize = 512;

fn open(folder: &Path) -> Result<RedDBRuntime, String> {
    // The log is a file of its own here, as in the server.
    let options = RedDBOptions::persistent(folder.join("data.rdb"))
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("profile")
        .with_background_work(false);
    RedDBRuntime::with_options(options).map_err(|error| error.to_string())
}

fn ids(runtime: &RedDBRuntime) -> Vec<String> {
    let rows = runtime
        .execute_query("SELECT id FROM t ORDER BY id")
        .expect("rows");
    let ids = rows.result.records.iter();
    ids.map(|row| row.get("id").expect("id").display_string())
        .collect()
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("folder");
    for entry in std::fs::read_dir(from).expect("folder") {
        let entry = entry.expect("file");
        let to = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).expect("copy");
        }
    }
}

/// Where the records of a log begin, and where the write of its last row begins
/// and ends.
fn records(log: &Path) -> (Vec<u64>, u64, u64) {
    let file = std::fs::File::open(log).expect("log");
    let mut reader = BufReader::new(file);
    let mut header = [0; WAL_FILE_HEADER_BYTES];
    reader.read_exact(&mut header).expect("header");
    let header = reddb_file::decode_wal_file_header(&header).expect("header");
    let mut frames = WalFrames::new(reader, header, 1);
    let (mut starts, mut last_row) = (Vec::new(), (0, 0));
    while let Some(frame) = frames.next() {
        starts.push(frame.expect("record").0);
        let write = frames.last_wave_start().unwrap_or_default();
        if frames.position() - write > (5 * BLOCK) as u64 {
            last_row = (write, frames.position());
        }
    }
    (starts, last_row.0, last_row.1)
}

/// A server that stored `ROWS` rows, each with a commit of its own of several
/// blocks, and was killed right behind the last one. Returns its log.
fn killed_server(folder: &Path) -> PathBuf {
    let running = folder.with_extension("running");
    std::fs::create_dir_all(&running).expect("folder");
    let runtime = open(&running).expect("start");
    let run = |sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql:.60}: {error}"));
    };
    run("CREATE TABLE t (id INT, v TEXT)");
    for id in 0..ROWS {
        // Without repeats, or the server stores a short form of it.
        let mut state = 0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(id as u64 + 1);
        let text: String = (0..12 * BLOCK)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                char::from(b'a' + (state % 26) as u8)
            })
            .collect();
        run(&format!("INSERT INTO t (id, v) VALUES ({id}, '{text}')"));
    }
    assert_eq!(ids(&runtime).len(), ROWS);
    // What a kill leaves. An ordinary stop could still write something.
    copy(&running, folder);
    drop(runtime);
    let log = reddb_file::layout::unified_wal_path(&folder.join("data.rdb"));
    let lanes: Vec<_> = (0..reddb_file::MAX_WAL_LANES)
        .map(|lane| reddb_file::unified_wal_lane_path(&log, lane))
        .filter(|lane| lane.exists())
        .map(|lane| (records(&lane).0.len(), lane))
        .collect();
    let log = lanes.into_iter().max().expect("a log").1;
    // The server can write something of its own behind the row.
    let (starts, start, end) = records(&log);
    let before = starts.iter().filter(|at| **at < start).count();
    assert!(before >= ROWS, "the last row is not in the log");
    let mut bytes = std::fs::read(&log).expect("log");
    bytes[end as usize..].fill(0);
    std::fs::write(&log, bytes).expect("log");
    log
}

/// Any block of the last write can be missing. Nobody was told that this write
/// is stored, so the server starts without it, and with every other row.
#[test]
fn a_write_that_never_finished_does_not_stop_the_start() {
    let directory = tempfile::tempdir().expect("directory");
    let folder = directory.path().join("server");
    let log = killed_server(&folder);
    let name = log.file_name().expect("name");
    let (starts, last, end) = records(&log);
    assert!(
        last < *starts.last().expect("a record"),
        "the last write has a mark"
    );
    let bytes = std::fs::read(&log).expect("log");
    let (last, end) = (last as usize, end as usize);
    for block in last / BLOCK..=(end - 1) / BLOCK {
        let cut = directory.path().join(format!("cut-{block}"));
        copy(&folder, &cut);
        let mut bytes = bytes.clone();
        // The write begins and ends inside of a block; the rest is not its own.
        bytes[(block * BLOCK).max(last)..((block + 1) * BLOCK).min(end)].fill(0);
        std::fs::write(cut.join(name), &bytes).expect("log");
        let runtime = open(&cut).unwrap_or_else(|error| panic!("block {block}: {error}"));
        assert_eq!(ids(&runtime).len(), ROWS - 1, "block {block}");
        // What comes next is stored behind the dropped write.
        runtime
            .execute_query("INSERT INTO t (id, v) VALUES (100, 'x')")
            .expect("insert");
        let stored = ids(&runtime);
        drop(runtime);
        let runtime = open(&cut).unwrap_or_else(|error| panic!("block {block}, again: {error}"));
        assert_eq!(ids(&runtime), stored, "block {block}");
    }
}

/// A power cut while a checkpoint empties the logs, or while they are made, can
/// leave files without a header. The server and its tools take them for empty.
#[test]
fn a_log_without_a_header_does_not_stop_the_start() {
    let directory = tempfile::tempdir().expect("directory");
    let folder = directory.path().join("server");
    killed_server(&folder);
    let runtime = open(&folder).expect("start");
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    let log = reddb_file::layout::unified_wal_path(&folder.join("data.rdb"));
    for (name, bytes) in [("nothing", &[][..]), ("zeros", &[0; 8])] {
        let cut = directory.path().join(name);
        copy(&folder, &cut);
        let lanes = (0..reddb_file::MAX_WAL_LANES)
            .map(|lane| reddb_file::unified_wal_lane_path(&log, lane))
            .filter(|lane| lane.exists());
        for lane in lanes {
            std::fs::write(cut.join(lane.file_name().expect("name")), bytes).expect("log");
        }
        let runtime = open(&cut).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(ids(&runtime).len(), ROWS, "{name}");
        runtime
            .execute_query("INSERT INTO t (id, v) VALUES (100, 'x')")
            .expect("insert");
        drop(runtime);
        let runtime = open(&cut).unwrap_or_else(|error| panic!("{name}, again: {error}"));
        assert_eq!(ids(&runtime).len(), ROWS + 1, "{name}");
    }
}

/// A block of an earlier write was confirmed: the server must not start as if
/// nothing was missing, and it leaves the log as it is.
#[test]
fn a_damaged_log_is_refused_and_not_changed() {
    let directory = tempfile::tempdir().expect("directory");
    let folder = directory.path().join("server");
    let log = killed_server(&folder);
    let name = log.file_name().expect("name");
    let (starts, _, _) = records(&log);
    let bytes = std::fs::read(&log).expect("log");
    let damaged = starts[starts.len() / 2] as usize;
    let zeros: fn(&mut [u8]) = |block| block.fill(0);
    let one_bit: fn(&mut [u8]) = |block| block[100] ^= 0x20;
    for (what, damage) in [("zeros", zeros), ("one bit", one_bit)] {
        for block in 1..5 {
            let copied = directory.path().join(format!("{what} {block}"));
            copy(&folder, &copied);
            let mut bytes = bytes.clone();
            let at = (damaged / BLOCK + block) * BLOCK;
            damage(&mut bytes[at..at + BLOCK]);
            let log = copied.join(name);
            std::fs::write(&log, &bytes).expect("log");
            assert!(open(&copied).is_err(), "{what} in block {block}");
            assert!(
                std::fs::read(&log).expect("log") == bytes,
                "{what} in block {block}: the log was changed"
            );
        }
    }
}
