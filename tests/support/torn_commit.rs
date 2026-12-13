use std::path::Path;

use reddb::storage::wal::{WalReader, WalRecord};

/// Cut the selected batch one byte short. The physical file may have a preallocated zero tail.
pub fn tear_commit_batch(path: &Path, needle: &str) {
    let (record_start, record) = WalReader::open(path)
        .expect("wal opens")
        .iter()
        .map(|entry| entry.expect("wal record decodes"))
        .find(|(_, record)| matches!(record, WalRecord::TxCommitBatch { actions, .. }
            if actions.iter().any(|action| action.windows(needle.len()).any(|w| w == needle.as_bytes()))))
        .unwrap_or_else(|| panic!("missing commit batch containing {needle}"));
    let record_end = record_start + record.encode().len() as u64;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open wal");
    let len = file.metadata().expect("wal metadata").len();
    assert!(record_end <= len && record_end > reddb_file::WAL_FILE_HEADER_BYTES as u64);
    file.set_len(record_end - 1).expect("truncate wal");
    file.sync_all().expect("sync truncated wal");
    drop(file);

    for item in WalReader::open(path).expect("truncated wal opens").iter() {
        match item {
            Ok((lsn, _)) => assert!(
                lsn < record_start,
                "the selected commit batch remained complete after truncation"
            ),
            Err(error) => {
                assert_eq!(
                    error.kind(),
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated commit batch must decode as an incomplete WAL tail: {error}"
                );
                return;
            }
        }
    }
    panic!("truncated WAL must expose an incomplete tail");
}
