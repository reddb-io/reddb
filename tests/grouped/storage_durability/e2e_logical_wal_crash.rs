#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::replication::primary::LogicalWalSpool;
use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;

fn spool_file_path(data_path: &std::path::Path) -> PathBuf {
    LogicalWalSpool::path_for(data_path)
}

#[test]
fn truncated_tail_after_append_returns_valid_prefix_only() {
    let data_path = support::temp_db_file("logical-wal-truncated-tail");
    let spool_path = spool_file_path(data_path.path());

    {
        let spool = LogicalWalSpool::open(data_path.path()).expect("open spool");
        spool.append(1, b"first record").unwrap();
        spool.append(2, b"second record").unwrap();
        spool.append(3, b"third record").unwrap();
    }

    {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&spool_path)
            .expect("open spool file");
        let len = f.metadata().unwrap().len();
        f.set_len(len - 7).expect("truncate tail");
        f.sync_all().expect("sync truncate");
    }

    let spool = LogicalWalSpool::open(data_path.path()).expect("re-open spool");
    let entries = spool.read_since(0, 100).expect("read");
    assert_eq!(
        entries.len(),
        2,
        "torn third record must be dropped; got {entries:?}"
    );
    assert_eq!(entries[0].0, 1);
    assert_eq!(entries[1].0, 2);
    assert_eq!(spool.current_lsn(), 2, "current_lsn tracks last valid");

    spool.append(4, b"after recovery").unwrap();
    let entries = spool.read_since(0, 100).unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[2].0, 4);
}

#[test]
fn checksum_flip_in_middle_record_truncates_at_corrupt_offset() {
    let data_path = support::temp_db_file("logical-wal-crc-flip");
    let spool_path = spool_file_path(data_path.path());

    {
        let spool = LogicalWalSpool::open(data_path.path()).expect("open");
        spool.append(10, b"alpha").unwrap();
        spool.append(11, b"bravo").unwrap();
        spool.append(12, b"charlie").unwrap();
    }

    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&spool_path)
            .expect("open");
        f.seek(SeekFrom::Start(64)).expect("seek to crc");
        let mut byte = [0u8; 1];
        use std::io::Read;
        f.read_exact(&mut byte).unwrap();
        f.seek(SeekFrom::Start(64)).unwrap();
        f.write_all(&[byte[0] ^ 0x01]).unwrap();
        f.sync_all().unwrap();
    }

    let spool = LogicalWalSpool::open(data_path.path()).expect("re-open");
    let entries = spool.read_since(0, 100).expect("read");
    assert_eq!(
        entries.len(),
        1,
        "crc-flipped record + everything after must be dropped; got {entries:?}"
    );
    assert_eq!(entries[0].0, 10);
    assert_eq!(spool.current_lsn(), 10);
}

#[test]
fn empty_file_recovers_to_empty_state() {
    let data_path = support::temp_db_file("logical-wal-empty");

    let spool = LogicalWalSpool::open(data_path.path()).expect("open empty");
    let entries = spool.read_since(0, 100).expect("read");
    assert!(entries.is_empty());
    assert_eq!(spool.current_lsn(), 0);
}

#[test]
fn first_record_torn_leaves_clean_empty_spool() {
    let data_path = support::temp_db_file("logical-wal-first-torn");
    let spool_path = spool_file_path(data_path.path());

    {
        let spool = LogicalWalSpool::open(data_path.path()).expect("open");
        spool.append(1, b"only").unwrap();
    }
    {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&spool_path)
            .expect("open");
        let len = f.metadata().unwrap().len();
        f.set_len(len - 2).expect("chop crc");
        f.sync_all().unwrap();
    }

    let spool = LogicalWalSpool::open(data_path.path()).expect("re-open");
    let entries = spool.read_since(0, 100).unwrap();
    assert!(
        entries.is_empty(),
        "torn first record must yield empty spool; got {entries:?}"
    );
    assert_eq!(spool.current_lsn(), 0);

    spool.append(1, b"replacement").unwrap();
    let entries = spool.read_since(0, 100).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, 1);
}

#[test]
fn append_is_synced_when_call_returns() {
    let data_path = support::temp_db_file("logical-wal-sync");
    let spool_path = spool_file_path(data_path.path());

    let spool = LogicalWalSpool::open(data_path.path()).expect("open");
    let before = std::fs::metadata(&spool_path).unwrap().len();
    spool.append(1, b"x").unwrap();
    let after = std::fs::metadata(&spool_path).unwrap().len();
    assert!(
        after > before,
        "append must produce visible bytes on disk; before={before} after={after}"
    );
}
