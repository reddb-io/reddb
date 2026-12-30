#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_file::{WalFrames, WAL_FILE_HEADER_BYTES};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use runtime_ext::RuntimeTestExt;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};

const ROWS: usize = 24;
const BLOCK: usize = 512;

fn open(folder: &Path) -> Result<RedDBRuntime, String> {
    let options = RedDBOptions::persistent(folder.join("data.rdb"))
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("")
        .with_background_work(false);
    RedDBRuntime::with_options(options).map_err(|error| error.to_string())
}

fn ids(runtime: &RedDBRuntime) -> Vec<String> {
    let rows = runtime.exec("SELECT id FROM t ORDER BY id");
    let ids = rows.result.records.iter();
    ids.map(|row| row.get("id").expect("").display_string())
        .collect()
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("");
    for entry in std::fs::read_dir(from).expect("") {
        let entry = entry.expect("");
        let to = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).expect("");
        }
    }
}

fn records(log: &Path) -> (Vec<u64>, u64, u64) {
    let file = std::fs::File::open(log).expect("");
    let mut reader = BufReader::new(file);
    let mut header = [0; WAL_FILE_HEADER_BYTES];
    reader.read_exact(&mut header).expect("");
    let header = reddb_file::decode_wal_file_header(&header).expect("");
    let mut frames = WalFrames::new(reader, header, 1);
    let (mut starts, mut last_row) = (Vec::new(), (0, 0));
    while let Some(frame) = frames.next() {
        starts.push(frame.expect("").0);
        let write = frames.last_wave_start().unwrap_or_default();
        if frames.position() - write > (5 * BLOCK) as u64 {
            last_row = (write, frames.position());
        }
    }
    (starts, last_row.0, last_row.1)
}

fn killed_server(folder: &Path) -> PathBuf {
    let running = folder.with_extension("running");
    std::fs::create_dir_all(&running).expect("");
    let runtime = open(&running).expect("");
    let run = |sql: &str| {
        runtime.exec(sql);
    };
    run("CREATE TABLE t (id INT, v TEXT)");
    for id in 0..ROWS {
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
    copy(&running, folder);
    drop(runtime);
    let log = reddb_file::layout::unified_wal_path(&folder.join("data.rdb"));
    let lanes: Vec<_> = (0..reddb_file::MAX_WAL_LANES)
        .map(|lane| reddb_file::unified_wal_lane_path(&log, lane))
        .filter(|lane| lane.exists())
        .map(|lane| (records(&lane).0.len(), lane))
        .collect();
    let log = lanes.into_iter().max().expect("").1;
    let (starts, start, end) = records(&log);
    let before = starts.iter().filter(|at| **at < start).count();
    assert!(before >= ROWS);
    let mut bytes = std::fs::read(&log).expect("");
    bytes[end as usize..].fill(0);
    std::fs::write(&log, bytes).expect("");
    log
}

#[test]
fn a_write_that_never_finished_does_not_stop_the_start() {
    let directory = tempfile::tempdir().expect("");
    let folder = directory.path().join("server");
    let log = killed_server(&folder);
    let name = log.file_name().expect("");
    let (starts, last, end) = records(&log);
    assert!(last < *starts.last().expect(""));
    let bytes = std::fs::read(&log).expect("");
    let (last, end) = (last as usize, end as usize);
    for block in last / BLOCK..=(end - 1) / BLOCK {
        let cut = directory.path().join(format!("cut-{block}"));
        copy(&folder, &cut);
        let mut bytes = bytes.clone();
        bytes[(block * BLOCK).max(last)..((block + 1) * BLOCK).min(end)].fill(0);
        std::fs::write(cut.join(name), &bytes).expect("");
        let runtime = open(&cut).unwrap_or_else(|error| panic!("{block} {error}"));
        assert_eq!(ids(&runtime).len(), ROWS - 1);
        runtime.exec("INSERT INTO t (id, v) VALUES (100, 'x')");
        let stored = ids(&runtime);
        drop(runtime);
        let runtime = open(&cut).unwrap_or_else(|error| panic!("{block} {error}"));
        assert_eq!(ids(&runtime), stored);
    }
}

#[test]
fn a_log_without_a_header_does_not_stop_the_start() {
    let directory = tempfile::tempdir().expect("");
    let folder = directory.path().join("server");
    killed_server(&folder);
    let runtime = open(&folder).expect("");
    runtime.checkpoint().expect("");
    drop(runtime);
    let log = reddb_file::layout::unified_wal_path(&folder.join("data.rdb"));
    for (name, bytes) in [("nothing", &[][..]), ("zeros", &[0; 8])] {
        let cut = directory.path().join(name);
        copy(&folder, &cut);
        let lanes = (0..reddb_file::MAX_WAL_LANES)
            .map(|lane| reddb_file::unified_wal_lane_path(&log, lane))
            .filter(|lane| lane.exists());
        for lane in lanes {
            std::fs::write(cut.join(lane.file_name().expect("")), bytes).expect("");
        }
        let runtime = open(&cut).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(ids(&runtime).len(), ROWS);
        runtime.exec("INSERT INTO t (id, v) VALUES (100, 'x')");
        drop(runtime);
        let runtime = open(&cut).unwrap_or_else(|error| panic!("{name} {error}"));
        assert_eq!(ids(&runtime).len(), ROWS + 1);
    }
}

#[test]
fn a_damaged_log_is_refused_and_not_changed() {
    let directory = tempfile::tempdir().expect("");
    let folder = directory.path().join("server");
    let log = killed_server(&folder);
    let name = log.file_name().expect("");
    let (starts, _, _) = records(&log);
    let bytes = std::fs::read(&log).expect("");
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
            std::fs::write(&log, &bytes).expect("");
            assert!(open(&copied).is_err());
            assert!(std::fs::read(&log).expect("") == bytes);
        }
    }
}
