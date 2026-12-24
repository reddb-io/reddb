//! Logical WAL spool file contract.
//!
//! This module owns the durable byte layout used by the primary-side
//! replication spool. Runtime code may decide when to append, prune, or serve
//! records, but the persisted framing, compatibility readers, checksums, and
//! seek-index rebuilding rules live here.
//!
//! ## Version 3, current
//!
//! ```text
//! [magic     4 bytes  = b"RDLW"]
//! [version   1 byte   = 0x03]
//! [term      8 bytes  little-endian u64]
//! [ownership_epoch 8 bytes little-endian u64, 0 when absent]
//! [lsn       8 bytes  little-endian u64]
//! [timestamp 8 bytes  little-endian u64, wall-clock millis since UNIX epoch]
//! [payload_len 4 bytes little-endian u32]
//! [payload   payload_len bytes]
//! [crc32     4 bytes  little-endian u32 over version, term, ownership_epoch, lsn, timestamp, len, payload]
//! ```
//!
//! ## Version 2, legacy read-only
//!
//! ```text
//! [magic     4 bytes  = b"RDLW"]
//! [version   1 byte   = 0x02]
//! [lsn       8 bytes  little-endian u64]
//! [timestamp 8 bytes  little-endian u64, wall-clock millis since UNIX epoch]
//! [payload_len 4 bytes little-endian u32]
//! [payload   payload_len bytes]
//! [crc32     4 bytes  little-endian u32 over version, lsn, timestamp, len, payload]
//! ```
//!
//! ## Version 1, legacy read-only
//!
//! ```text
//! [magic 4][version 1 = 0x01][lsn 8][payload_len 8][payload]
//! ```
//!
//! Recovery accepts the longest valid prefix and truncates the file at the
//! first torn header, short payload/checksum, or checksum mismatch. No partial
//! record is returned to the replication subsystem.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::vfs::fsync_parent_dir;

pub const LOGICAL_WAL_SPOOL_MAGIC: &[u8; 4] = b"RDLW";
pub const LOGICAL_WAL_SPOOL_VERSION_V1: u8 = 1;
pub const LOGICAL_WAL_SPOOL_VERSION_V2: u8 = 2;
pub const LOGICAL_WAL_SPOOL_VERSION_V3: u8 = 3;
pub const LOGICAL_WAL_SPOOL_VERSION_CURRENT: u8 = LOGICAL_WAL_SPOOL_VERSION_V3;
pub const LOGICAL_WAL_V3_HEADER_LEN: u64 = 4 + 1 + 8 + 8 + 8 + 8 + 4;
pub const LOGICAL_WAL_CRC_LEN: u64 = 4;
pub const LOGICAL_WAL_SEEK_INDEX_INTERVAL: u64 = 64;

/// Above this, a length is compared with the file before memory is reserved.
const RESERVED_PAYLOAD_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalWalEntry {
    pub term: u64,
    pub ownership_epoch: Option<u64>,
    pub lsn: u64,
    pub timestamp_ms: u64,
    pub data: Vec<u8>,
    pub version: u8,
}

pub fn encode_logical_wal_v3(
    term: u64,
    ownership_epoch: Option<u64>,
    lsn: u64,
    timestamp_ms: u64,
    data: &[u8],
) -> io::Result<Vec<u8>> {
    if data.len() > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "logical WAL payload of {} bytes exceeds 4 GiB framing limit",
                data.len()
            ),
        ));
    }

    let mut frame = Vec::with_capacity(
        LOGICAL_WAL_V3_HEADER_LEN as usize + data.len() + LOGICAL_WAL_CRC_LEN as usize,
    );
    frame.extend_from_slice(LOGICAL_WAL_SPOOL_MAGIC);
    frame.push(LOGICAL_WAL_SPOOL_VERSION_CURRENT);
    frame.extend_from_slice(&term.to_le_bytes());
    frame.extend_from_slice(&ownership_epoch.unwrap_or(0).to_le_bytes());
    frame.extend_from_slice(&lsn.to_le_bytes());
    frame.extend_from_slice(&timestamp_ms.to_le_bytes());
    frame.extend_from_slice(&(data.len() as u32).to_le_bytes());
    frame.extend_from_slice(data);
    let crc = compute_logical_v3_crc(
        LOGICAL_WAL_SPOOL_VERSION_CURRENT,
        term,
        ownership_epoch,
        lsn,
        timestamp_ms,
        data,
    );
    frame.extend_from_slice(&crc.to_le_bytes());
    Ok(frame)
}

pub fn encode_logical_wal_v2_for_compat(
    lsn: u64,
    timestamp_ms: u64,
    data: &[u8],
) -> io::Result<Vec<u8>> {
    if data.len() > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "logical WAL v2 payload exceeds 4 GiB framing limit",
        ));
    }

    let mut frame = Vec::with_capacity(4 + 1 + 8 + 8 + 4 + data.len() + 4);
    frame.extend_from_slice(LOGICAL_WAL_SPOOL_MAGIC);
    frame.push(LOGICAL_WAL_SPOOL_VERSION_V2);
    frame.extend_from_slice(&lsn.to_le_bytes());
    frame.extend_from_slice(&timestamp_ms.to_le_bytes());
    frame.extend_from_slice(&(data.len() as u32).to_le_bytes());
    frame.extend_from_slice(data);
    let crc = compute_logical_v2_crc(LOGICAL_WAL_SPOOL_VERSION_V2, lsn, timestamp_ms, data);
    frame.extend_from_slice(&crc.to_le_bytes());
    Ok(frame)
}

pub fn read_and_repair_logical_wal_entries(path: &Path) -> io::Result<Vec<LogicalWalEntry>> {
    if !path.exists() {
        return Ok(Vec::new());
    }

    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut entries = Vec::new();
    let mut last_good_offset: u64 = 0;
    loop {
        let record_start = file.stream_position()?;
        let mut magic = [0u8; 4];
        match file.read_exact(&mut magic) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(err) => return Err(err),
        }
        if &magic != LOGICAL_WAL_SPOOL_MAGIC {
            break;
        }

        let mut version = [0u8; 1];
        if let Err(err) = file.read_exact(&mut version) {
            if err.kind() == io::ErrorKind::UnexpectedEof {
                break;
            }
            return Err(err);
        }

        let entry = match version[0] {
            LOGICAL_WAL_SPOOL_VERSION_V3 => read_one_v3(&mut file, record_start),
            LOGICAL_WAL_SPOOL_VERSION_V2 => read_one_v2(&mut file, record_start),
            LOGICAL_WAL_SPOOL_VERSION_V1 => read_one_v1(&mut file, record_start),
            _ => break,
        };

        match entry {
            Ok(entry) => {
                entries.push(entry);
                last_good_offset = file.stream_position()?;
            }
            Err(_) => break,
        }
    }

    // Also when only one to three bytes of the next record are there.
    if last_good_offset < file.metadata()?.len() {
        file.set_len(last_good_offset)?;
        file.sync_all()?;
    }

    Ok(entries)
}

pub fn read_logical_wal_entries_from(
    path: &Path,
    start_offset: u64,
) -> io::Result<Vec<LogicalWalEntry>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let mut file = OpenOptions::new().read(true).open(path)?;
    file.seek(SeekFrom::Start(start_offset))?;
    let mut entries = Vec::new();
    loop {
        let record_start = file.stream_position()?;
        match read_logical_wal_frame(&mut file, record_start)? {
            Some(entry) => entries.push(entry),
            None => break,
        }
    }
    Ok(entries)
}

/// Read a bounded suffix of a logical WAL spool.
///
/// The first matching entry is always returned, even when it exceeds
/// `max_payload_bytes`, so the caller can reject an indivisible oversized
/// record explicitly. Subsequent entries are included only while both limits
/// remain satisfied. At most one record beyond the returned byte budget is
/// decoded while determining the boundary.
pub fn read_logical_wal_entries_from_bounded(
    path: &Path,
    start_offset: u64,
    since_lsn: u64,
    max_count: usize,
    max_payload_bytes: usize,
) -> io::Result<Vec<LogicalWalEntry>> {
    if !path.exists() || max_count == 0 {
        return Ok(Vec::new());
    }
    let mut file = OpenOptions::new().read(true).open(path)?;
    file.seek(SeekFrom::Start(start_offset))?;
    let mut entries = Vec::new();
    let mut payload_bytes = 0usize;
    while entries.len() < max_count {
        let record_start = file.stream_position()?;
        let Some(entry) = read_logical_wal_frame(&mut file, record_start)? else {
            break;
        };
        if entry.lsn <= since_lsn {
            continue;
        }
        let next_payload_bytes = payload_bytes.saturating_add(entry.data.len());
        if !entries.is_empty() && next_payload_bytes > max_payload_bytes {
            break;
        }
        payload_bytes = next_payload_bytes;
        entries.push(entry);
        if payload_bytes >= max_payload_bytes {
            break;
        }
    }
    Ok(entries)
}

#[allow(clippy::type_complexity)]
pub fn build_logical_wal_seek_index(path: &Path) -> io::Result<(Vec<(u64, u64)>, u64, u64)> {
    if !path.exists() {
        return Ok((Vec::new(), 0, 0));
    }
    let mut file = OpenOptions::new().read(true).open(path)?;
    let mut index = Vec::new();
    let mut ordinal: u64 = 0;
    let mut write_offset: u64 = 0;
    loop {
        let record_start = file.stream_position()?;
        match read_logical_wal_frame(&mut file, record_start)? {
            Some(entry) => {
                if ordinal.is_multiple_of(LOGICAL_WAL_SEEK_INDEX_INTERVAL)
                    && index.last().map(|(l, _)| *l) != Some(entry.lsn)
                {
                    index.push((entry.lsn, record_start));
                }
                ordinal += 1;
                write_offset = file.stream_position()?;
            }
            None => break,
        }
    }
    Ok((index, write_offset, ordinal))
}

pub fn rewrite_logical_wal_entries(
    path: &Path,
    temp_path: &Path,
    entries: &[LogicalWalEntry],
) -> io::Result<u64> {
    let mut temp = File::create(temp_path)?;
    let mut current_lsn = 0;
    for entry in entries {
        let frame = encode_logical_wal_v3(
            entry.term,
            entry.ownership_epoch,
            entry.lsn,
            entry.timestamp_ms,
            &entry.data,
        )?;
        temp.write_all(&frame)?;
        current_lsn = current_lsn.max(entry.lsn);
    }
    temp.sync_all()?;
    #[cfg(feature = "full")]
    crate::primary_replica::crash_inject("logical_wal_rewrite_before_rename");
    fs::rename(temp_path, path)?;
    #[cfg(feature = "full")]
    crate::primary_replica::crash_inject("logical_wal_rewrite_after_rename");
    // Later records go to the new file. Without this, a power failure could
    // bring the old one back without them.
    fsync_parent_dir(path);
    Ok(current_lsn)
}

fn read_logical_wal_frame(
    file: &mut File,
    record_start: u64,
) -> io::Result<Option<LogicalWalEntry>> {
    let mut magic = [0u8; 4];
    match file.read_exact(&mut magic) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    if &magic != LOGICAL_WAL_SPOOL_MAGIC {
        return Ok(None);
    }
    let mut version = [0u8; 1];
    match file.read_exact(&mut version) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    let entry = match version[0] {
        LOGICAL_WAL_SPOOL_VERSION_V3 => read_one_v3(file, record_start),
        LOGICAL_WAL_SPOOL_VERSION_V2 => read_one_v2(file, record_start),
        LOGICAL_WAL_SPOOL_VERSION_V1 => read_one_v1(file, record_start),
        _ => return Ok(None),
    };
    Ok(entry.ok())
}

fn read_one_v3(file: &mut File, record_start: u64) -> Result<LogicalWalEntry, String> {
    let term = read_u64(file, "term", record_start)?;
    let ownership_epoch = read_u64(file, "ownership epoch", record_start)?;
    let lsn = read_u64(file, "lsn", record_start)?;
    let timestamp_ms = read_u64(file, "timestamp", record_start)?;
    let payload_len = read_u32(file, "payload length", record_start)? as usize;
    let payload = read_payload(file, payload_len, record_start)?;
    let stored_crc = read_u32(file, "crc", record_start)?;
    let expected_crc = compute_logical_v3_crc(
        LOGICAL_WAL_SPOOL_VERSION_V3,
        term,
        if ownership_epoch == 0 {
            None
        } else {
            Some(ownership_epoch)
        },
        lsn,
        timestamp_ms,
        &payload,
    );
    if stored_crc != expected_crc {
        return Err(format!(
            "crc mismatch at offset {record_start}: stored {stored_crc:#010x}, expected {expected_crc:#010x}"
        ));
    }
    Ok(LogicalWalEntry {
        term,
        ownership_epoch: if ownership_epoch == 0 {
            None
        } else {
            Some(ownership_epoch)
        },
        lsn,
        timestamp_ms,
        data: payload,
        version: LOGICAL_WAL_SPOOL_VERSION_V3,
    })
}

fn read_one_v2(file: &mut File, record_start: u64) -> Result<LogicalWalEntry, String> {
    let lsn = read_u64(file, "lsn", record_start)?;
    let timestamp_ms = read_u64(file, "timestamp", record_start)?;
    let payload_len = read_u32(file, "payload length", record_start)? as usize;
    let payload = read_payload(file, payload_len, record_start)?;
    let stored_crc = read_u32(file, "crc", record_start)?;
    let expected_crc =
        compute_logical_v2_crc(LOGICAL_WAL_SPOOL_VERSION_V2, lsn, timestamp_ms, &payload);
    if stored_crc != expected_crc {
        return Err(format!(
            "crc mismatch at offset {record_start}: stored {stored_crc:#010x}, expected {expected_crc:#010x}"
        ));
    }
    Ok(LogicalWalEntry {
        term: 0,
        ownership_epoch: None,
        lsn,
        timestamp_ms,
        data: payload,
        version: LOGICAL_WAL_SPOOL_VERSION_V2,
    })
}

fn read_one_v1(file: &mut File, record_start: u64) -> Result<LogicalWalEntry, String> {
    let lsn = read_u64(file, "v1 lsn", record_start)?;
    let payload_len = read_u64(file, "v1 payload length", record_start)? as usize;
    let payload = read_payload(file, payload_len, record_start)?;
    Ok(LogicalWalEntry {
        term: 0,
        ownership_epoch: None,
        lsn,
        timestamp_ms: 0,
        data: payload,
        version: LOGICAL_WAL_SPOOL_VERSION_V1,
    })
}

fn read_u64(file: &mut File, field: &'static str, record_start: u64) -> Result<u64, String> {
    let mut bytes = [0u8; 8];
    file.read_exact(&mut bytes)
        .map_err(|err| format!("torn {field} at offset {record_start}: {err}"))?;
    Ok(u64::from_le_bytes(bytes))
}

fn read_u32(file: &mut File, field: &'static str, record_start: u64) -> Result<u32, String> {
    let mut bytes = [0u8; 4];
    file.read_exact(&mut bytes)
        .map_err(|err| format!("torn {field} at offset {record_start}: {err}"))?;
    Ok(u32::from_le_bytes(bytes))
}

fn read_payload(file: &mut File, payload_len: usize, record_start: u64) -> Result<Vec<u8>, String> {
    if payload_len > RESERVED_PAYLOAD_BYTES {
        let left = file
            .metadata()
            .and_then(|file_now| Ok(file_now.len().saturating_sub(file.stream_position()?)))
            .map_err(|err| format!("read payload at offset {record_start}: {err}"))?;
        if payload_len as u64 > left {
            return Err(format!(
                "implausible payload_len {payload_len} at offset {record_start}: {left} bytes follow"
            ));
        }
    }
    let mut payload = vec![0u8; payload_len];
    file.read_exact(&mut payload).map_err(|err| {
        format!("torn payload at offset {record_start} (expected {payload_len} bytes): {err}")
    })?;
    Ok(payload)
}

fn compute_logical_v2_crc(version: u8, lsn: u64, timestamp_ms: u64, payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&[version]);
    hasher.update(&lsn.to_le_bytes());
    hasher.update(&timestamp_ms.to_le_bytes());
    hasher.update(&(payload.len() as u32).to_le_bytes());
    hasher.update(payload);
    hasher.finalize()
}

fn compute_logical_v3_crc(
    version: u8,
    term: u64,
    ownership_epoch: Option<u64>,
    lsn: u64,
    timestamp_ms: u64,
    payload: &[u8],
) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&[version]);
    hasher.update(&term.to_le_bytes());
    hasher.update(&ownership_epoch.unwrap_or(0).to_le_bytes());
    hasher.update(&lsn.to_le_bytes());
    hasher.update(&timestamp_ms.to_le_bytes());
    hasher.update(&(payload.len() as u32).to_le_bytes());
    hasher.update(payload);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_path(name: &str) -> std::path::PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!("reddb-file-logical-wal-{name}-{suffix}.wal"))
    }

    #[test]
    fn v3_roundtrip_preserves_framing_term_and_timestamp() {
        let path = temp_path("v3");
        let frame = encode_logical_wal_v3(7, None, 42, 99, b"payload").expect("encode");
        std::fs::write(&path, frame).expect("write");

        let entries = read_and_repair_logical_wal_entries(&path).expect("read");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].term, 7);
        assert_eq!(entries[0].lsn, 42);
        assert_eq!(entries[0].timestamp_ms, 99);
        assert_eq!(entries[0].data, b"payload");
        assert_eq!(entries[0].version, LOGICAL_WAL_SPOOL_VERSION_V3);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn bounded_reader_stops_at_payload_budget_and_surfaces_oversized_first_record() {
        let path = temp_path("bounded");
        let mut bytes = Vec::new();
        for lsn in 1..=3 {
            bytes.extend_from_slice(
                &encode_logical_wal_v3(
                    1,
                    None,
                    lsn,
                    lsn,
                    &vec![u8::try_from(lsn).expect("fixture LSN fits in u8"); 600],
                )
                .expect("encode"),
            );
        }
        std::fs::write(&path, bytes).expect("write");

        let first =
            read_logical_wal_entries_from_bounded(&path, 0, 0, 10, 1000).expect("bounded read");
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].lsn, 1);
        let second =
            read_logical_wal_entries_from_bounded(&path, 0, 1, 10, 500).expect("oversized read");
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].lsn, 2);
        assert!(second[0].data.len() > 500);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn repair_truncates_torn_tail_to_last_valid_record() {
        let path = temp_path("repair");
        let first = encode_logical_wal_v3(1, None, 1, 10, b"ok").expect("first");
        let mut bytes = first.clone();
        bytes.extend_from_slice(
            &encode_logical_wal_v3(1, None, 2, 11, b"torn").expect("second")[..12],
        );
        std::fs::write(&path, bytes).expect("write");

        let entries = read_and_repair_logical_wal_entries(&path).expect("repair");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].lsn, 1);
        assert_eq!(
            std::fs::metadata(&path).expect("metadata").len(),
            first.len() as u64
        );

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn v2_compat_roundtrip_marks_missing_framing_term() {
        let path = temp_path("v2");
        let frame = encode_logical_wal_v2_for_compat(3, 44, b"legacy").expect("encode");
        std::fs::write(&path, frame).expect("write");

        let entries = read_and_repair_logical_wal_entries(&path).expect("read");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].term, 0);
        assert_eq!(entries[0].lsn, 3);
        assert_eq!(entries[0].timestamp_ms, 44);
        assert_eq!(entries[0].version, LOGICAL_WAL_SPOOL_VERSION_V2);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn mixed_v2_v3_readback_surfaces_framing_term_and_epoch() {
        let path = temp_path("mixed-v2-v3-authority");
        let mut frames = encode_logical_wal_v2_for_compat(3, 44, b"legacy").expect("encode v2");
        frames.extend_from_slice(
            &encode_logical_wal_v3(7, Some(11), 4, 45, b"current").expect("encode v3"),
        );
        std::fs::write(&path, frames).expect("write");

        let entries = read_and_repair_logical_wal_entries(&path).expect("read");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].term, 0);
        assert_eq!(entries[0].ownership_epoch, None);
        assert_eq!(entries[0].version, LOGICAL_WAL_SPOOL_VERSION_V2);
        assert_eq!(entries[1].term, 7);
        assert_eq!(entries[1].ownership_epoch, Some(11));
        assert_eq!(entries[1].lsn, 4);
        assert_eq!(entries[1].data, b"current");
        assert_eq!(entries[1].version, LOGICAL_WAL_SPOOL_VERSION_V3);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn missing_paths_read_as_empty_wal() {
        let path = temp_path("missing");
        assert!(read_and_repair_logical_wal_entries(&path)
            .unwrap()
            .is_empty());
        assert!(read_logical_wal_entries_from(&path, 0).unwrap().is_empty());
        assert_eq!(
            build_logical_wal_seek_index(&path).unwrap(),
            (Vec::new(), 0, 0)
        );
    }

    #[test]
    fn read_from_seek_index_and_rewrite_round_trip_many_entries() {
        let path = temp_path("index");
        let mut bytes = Vec::new();
        let mut offset_64 = 0u64;
        for lsn in 1..=70u64 {
            if lsn == 65 {
                offset_64 = bytes.len() as u64;
            }
            bytes.extend_from_slice(
                &encode_logical_wal_v3(2, None, lsn, 1_000 + lsn, format!("p{lsn}").as_bytes())
                    .unwrap(),
            );
        }
        std::fs::write(&path, bytes).unwrap();

        let (index, write_offset, ordinal) = build_logical_wal_seek_index(&path).unwrap();
        assert_eq!(ordinal, 70);
        assert_eq!(write_offset, std::fs::metadata(&path).unwrap().len());
        assert_eq!(index, vec![(1, 0), (65, offset_64)]);

        let tail = read_logical_wal_entries_from(&path, offset_64).unwrap();
        assert_eq!(tail.first().unwrap().lsn, 65);
        assert_eq!(tail.len(), 6);

        let rewritten = temp_path("rewrite");
        let max_lsn = rewrite_logical_wal_entries(&path, &rewritten, &tail).unwrap();
        assert_eq!(max_lsn, 70);
        assert!(!rewritten.exists());
        assert_eq!(read_and_repair_logical_wal_entries(&path).unwrap(), tail);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn v1_legacy_frame_decodes_with_zero_term_and_timestamp() {
        let path = temp_path("v1");
        let mut frame = Vec::new();
        frame.extend_from_slice(LOGICAL_WAL_SPOOL_MAGIC);
        frame.push(LOGICAL_WAL_SPOOL_VERSION_V1);
        frame.extend_from_slice(&42u64.to_le_bytes());
        frame.extend_from_slice(&3u64.to_le_bytes());
        frame.extend_from_slice(b"old");
        std::fs::write(&path, frame).unwrap();

        let entries = read_and_repair_logical_wal_entries(&path).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].term, 0);
        assert_eq!(entries[0].timestamp_ms, 0);
        assert_eq!(entries[0].lsn, 42);
        assert_eq!(entries[0].data, b"old");
        assert_eq!(entries[0].version, LOGICAL_WAL_SPOOL_VERSION_V1);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn corruption_modes_truncate_to_last_good_record() {
        let valid = encode_logical_wal_v3(1, None, 1, 1, b"ok").unwrap();

        for (name, tail) in [
            ("bad-magic", b"NOPE".to_vec()),
            (
                "unknown-version",
                [LOGICAL_WAL_SPOOL_MAGIC.as_slice(), &[99]].concat(),
            ),
            ("torn-version", LOGICAL_WAL_SPOOL_MAGIC.to_vec()),
            ("torn-magic", LOGICAL_WAL_SPOOL_MAGIC[..2].to_vec()),
        ] {
            let path = temp_path(name);
            let mut bytes = valid.clone();
            bytes.extend_from_slice(&tail);
            std::fs::write(&path, bytes).unwrap();
            let entries = read_and_repair_logical_wal_entries(&path).unwrap();
            assert_eq!(entries.len(), 1, "{name}");
            assert_eq!(std::fs::metadata(&path).unwrap().len(), valid.len() as u64);
            let _ = std::fs::remove_file(path);
        }
    }

    #[test]
    fn checksum_and_implausible_payload_are_repaired_away() {
        let valid = encode_logical_wal_v3(1, None, 1, 1, b"ok").unwrap();

        let path = temp_path("bad-crc");
        let mut bad_crc = valid.clone();
        let mut corrupt = encode_logical_wal_v3(1, None, 2, 2, b"bad").unwrap();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0xff;
        bad_crc.extend_from_slice(&corrupt);
        std::fs::write(&path, bad_crc).unwrap();
        let entries = read_and_repair_logical_wal_entries(&path).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), valid.len() as u64);
        let _ = std::fs::remove_file(&path);

        let path = temp_path("implausible");
        let mut implausible = valid.clone();
        implausible.extend_from_slice(LOGICAL_WAL_SPOOL_MAGIC);
        implausible.push(LOGICAL_WAL_SPOOL_VERSION_V3);
        implausible.extend_from_slice(&1u64.to_le_bytes());
        implausible.extend_from_slice(&0u64.to_le_bytes());
        implausible.extend_from_slice(&2u64.to_le_bytes());
        implausible.extend_from_slice(&3u64.to_le_bytes());
        implausible.extend_from_slice(&(RESERVED_PAYLOAD_BYTES as u32 + 1).to_le_bytes());
        std::fs::write(&path, implausible).unwrap();
        let entries = read_and_repair_logical_wal_entries(&path).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), valid.len() as u64);
        let _ = std::fs::remove_file(path);
    }
}
