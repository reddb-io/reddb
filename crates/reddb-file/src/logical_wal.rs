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

pub const LOGICAL_WAL_SPOOL_MAGIC: &[u8; 4] = b"RDLW";
pub const LOGICAL_WAL_SPOOL_VERSION_V1: u8 = 1;
pub const LOGICAL_WAL_SPOOL_VERSION_V2: u8 = 2;
pub const LOGICAL_WAL_SPOOL_VERSION_V3: u8 = 3;
pub const LOGICAL_WAL_SPOOL_VERSION_CURRENT: u8 = LOGICAL_WAL_SPOOL_VERSION_V3;
pub const LOGICAL_WAL_V3_HEADER_LEN: u64 = 4 + 1 + 8 + 8 + 8 + 8 + 4;
pub const LOGICAL_WAL_CRC_LEN: u64 = 4;
pub const LOGICAL_WAL_SEEK_INDEX_INTERVAL: u64 = 64;

const MAX_PLAUSIBLE_PAYLOAD: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalWalEntry {
    pub term: u64,
    pub ownership_epoch: Option<u64>,
    pub lsn: u64,
    pub timestamp_ms: u64,
    pub data: Vec<u8>,
    pub version: u8,
}

fn write_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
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
    write_u64(&mut frame, term);
    write_u64(&mut frame, ownership_epoch.unwrap_or(0));
    write_u64(&mut frame, lsn);
    write_u64(&mut frame, timestamp_ms);
    frame.extend_from_slice(&(data.len() as u32).to_le_bytes());
    frame.extend_from_slice(data);
    let crc = crc32fast::hash(&frame[4..]);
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
    write_u64(&mut frame, lsn);
    write_u64(&mut frame, timestamp_ms);
    frame.extend_from_slice(&(data.len() as u32).to_le_bytes());
    frame.extend_from_slice(data);
    let crc = crc32fast::hash(&frame[4..]);
    frame.extend_from_slice(&crc.to_le_bytes());
    Ok(frame)
}

enum FrameRead {
    Eof,
    Entry(LogicalWalEntry),
    Corrupt,
}

fn read_frame_status(file: &mut File, record_start: u64) -> io::Result<FrameRead> {
    let mut magic = [0u8; 4];
    match file.read_exact(&mut magic) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(FrameRead::Eof),
        Err(err) => return Err(err),
    }
    if &magic != LOGICAL_WAL_SPOOL_MAGIC {
        return Ok(FrameRead::Corrupt);
    }
    let mut version = [0u8; 1];
    match file.read_exact(&mut version) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(FrameRead::Corrupt),
        Err(err) => return Err(err),
    }
    let entry = match version[0] {
        LOGICAL_WAL_SPOOL_VERSION_V3 => read_one_v2_or_v3(file, record_start, true),
        LOGICAL_WAL_SPOOL_VERSION_V2 => read_one_v2_or_v3(file, record_start, false),
        LOGICAL_WAL_SPOOL_VERSION_V1 => read_one_v1(file, record_start),
        _ => return Ok(FrameRead::Corrupt),
    };
    Ok(match entry {
        Ok(e) => FrameRead::Entry(e),
        Err(_) => FrameRead::Corrupt,
    })
}

pub fn read_and_repair_logical_wal_entries(path: &Path) -> io::Result<Vec<LogicalWalEntry>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut entries = Vec::new();
    let mut last_good_offset: u64 = 0;
    let mut corrupt = false;
    loop {
        let record_start = file.stream_position()?;
        match read_frame_status(&mut file, record_start)? {
            FrameRead::Eof => break,
            FrameRead::Entry(entry) => {
                entries.push(entry);
                last_good_offset = file.stream_position()?;
            }
            FrameRead::Corrupt => {
                corrupt = true;
                break;
            }
        }
    }
    if corrupt && last_good_offset < file.metadata()?.len() {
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
        match read_frame_status(&mut file, record_start)? {
            FrameRead::Entry(entry) => entries.push(entry),
            FrameRead::Eof | FrameRead::Corrupt => break,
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
        let FrameRead::Entry(entry) = read_frame_status(&mut file, record_start)? else {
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
    let (mut ordinal, mut write_offset) = (0u64, 0u64);
    loop {
        let record_start = file.stream_position()?;
        let FrameRead::Entry(entry) = read_frame_status(&mut file, record_start)? else {
            break;
        };
        if ordinal.is_multiple_of(LOGICAL_WAL_SEEK_INDEX_INTERVAL)
            && index.last().map(|(l, _)| *l) != Some(entry.lsn)
        {
            index.push((entry.lsn, record_start));
        }
        ordinal += 1;
        write_offset = file.stream_position()?;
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
    for e in entries {
        temp.write_all(&encode_logical_wal_v3(
            e.term,
            e.ownership_epoch,
            e.lsn,
            e.timestamp_ms,
            &e.data,
        )?)?;
        current_lsn = current_lsn.max(e.lsn);
    }
    temp.sync_all()?;
    fs::rename(temp_path, path)?;
    Ok(current_lsn)
}

fn read_one_v2_or_v3(
    file: &mut File,
    record_start: u64,
    is_v3: bool,
) -> Result<LogicalWalEntry, String> {
    let version = if is_v3 {
        LOGICAL_WAL_SPOOL_VERSION_V3
    } else {
        LOGICAL_WAL_SPOOL_VERSION_V2
    };
    let (term, raw_epoch) = if is_v3 {
        (
            read_u64(file, "term", record_start)?,
            read_u64(file, "ownership epoch", record_start)?,
        )
    } else {
        (0, 0)
    };
    let lsn = read_u64(file, "lsn", record_start)?;
    let timestamp_ms = read_u64(file, "timestamp", record_start)?;
    let payload_len = read_u32(file, "payload length", record_start)? as usize;
    let payload = read_payload(file, payload_len, record_start)?;
    let stored_crc = read_u32(file, "crc", record_start)?;
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&[version]);
    if is_v3 {
        hasher.update(&term.to_le_bytes());
        hasher.update(&raw_epoch.to_le_bytes());
    }
    hasher.update(&lsn.to_le_bytes());
    hasher.update(&timestamp_ms.to_le_bytes());
    hasher.update(&(payload.len() as u32).to_le_bytes());
    hasher.update(&payload);
    let expected_crc = hasher.finalize();
    if stored_crc != expected_crc {
        return Err(format!("crc mismatch at offset {record_start}: stored {stored_crc:#010x}, expected {expected_crc:#010x}"));
    }
    Ok(LogicalWalEntry {
        term,
        ownership_epoch: (is_v3 && raw_epoch != 0).then_some(raw_epoch),
        lsn,
        timestamp_ms,
        data: payload,
        version,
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
    if payload_len > MAX_PLAUSIBLE_PAYLOAD {
        return Err(format!(
            "implausible payload_len {payload_len} at offset {record_start}"
        ));
    }
    let mut payload = vec![0u8; payload_len];
    file.read_exact(&mut payload).map_err(|err| {
        format!("torn payload at offset {record_start} (expected {payload_len} bytes): {err}")
    })?;
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_temp(bytes: &[u8]) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("spool.wal");
        std::fs::write(&path, bytes).expect("write");
        (dir, path)
    }

    #[test]
    fn v3_roundtrip_preserves_framing_term_and_timestamp() {
        let (_dir, path) =
            write_temp(&encode_logical_wal_v3(7, None, 42, 99, b"payload").expect("encode"));
        let entries = read_and_repair_logical_wal_entries(&path).expect("read");
        assert_eq!(entries.len(), 1);
        assert_eq!(
            (
                entries[0].term,
                entries[0].lsn,
                entries[0].timestamp_ms,
                entries[0].version
            ),
            (7, 42, 99, LOGICAL_WAL_SPOOL_VERSION_V3)
        );
        assert_eq!(entries[0].data, b"payload");
    }

    #[test]
    fn bounded_reader_stops_at_payload_budget_and_surfaces_oversized_first_record() {
        let mut bytes = Vec::new();
        for lsn in 1..=3 {
            bytes.extend_from_slice(
                &encode_logical_wal_v3(1, None, lsn, lsn, &vec![lsn as u8; 600]).expect("encode"),
            );
        }
        let (_dir, path) = write_temp(&bytes);
        let first = read_logical_wal_entries_from_bounded(&path, 0, 0, 10, 1000).expect("bounded");
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].lsn, 1);
        let second =
            read_logical_wal_entries_from_bounded(&path, 0, 1, 10, 500).expect("oversized");
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].lsn, 2);
        assert!(second[0].data.len() > 500);
    }

    #[test]
    fn repair_truncates_torn_tail_to_last_valid_record() {
        let first = encode_logical_wal_v3(1, None, 1, 10, b"ok").expect("first");
        let mut bytes = first.clone();
        bytes.extend_from_slice(
            &encode_logical_wal_v3(1, None, 2, 11, b"torn").expect("second")[..12],
        );
        let (_dir, path) = write_temp(&bytes);
        let entries = read_and_repair_logical_wal_entries(&path).expect("repair");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].lsn, 1);
        assert_eq!(
            std::fs::metadata(&path).expect("meta").len(),
            first.len() as u64
        );
    }

    #[test]
    fn v2_compat_roundtrip_marks_missing_framing_term() {
        let (_dir, path) =
            write_temp(&encode_logical_wal_v2_for_compat(3, 44, b"legacy").expect("encode"));
        let entries = read_and_repair_logical_wal_entries(&path).expect("read");
        assert_eq!(entries.len(), 1);
        assert_eq!(
            (
                entries[0].term,
                entries[0].lsn,
                entries[0].timestamp_ms,
                entries[0].version
            ),
            (0, 3, 44, LOGICAL_WAL_SPOOL_VERSION_V2)
        );
    }

    #[test]
    fn mixed_v2_v3_readback_surfaces_framing_term_and_epoch() {
        let mut frames = encode_logical_wal_v2_for_compat(3, 44, b"legacy").expect("v2");
        frames
            .extend_from_slice(&encode_logical_wal_v3(7, Some(11), 4, 45, b"current").expect("v3"));
        let (_dir, path) = write_temp(&frames);
        let entries = read_and_repair_logical_wal_entries(&path).expect("read");
        assert_eq!(entries.len(), 2);
        assert_eq!(
            (
                entries[0].term,
                entries[0].ownership_epoch,
                entries[0].version
            ),
            (0, None, LOGICAL_WAL_SPOOL_VERSION_V2)
        );
        assert_eq!(
            (
                entries[1].term,
                entries[1].ownership_epoch,
                entries[1].lsn,
                entries[1].version
            ),
            (7, Some(11), 4, LOGICAL_WAL_SPOOL_VERSION_V3)
        );
        assert_eq!(entries[1].data, b"current");
    }

    #[test]
    fn missing_paths_read_as_empty_wal() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("missing.wal");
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
        let (dir, path) = write_temp(&bytes);
        let (index, write_offset, ordinal) = build_logical_wal_seek_index(&path).unwrap();
        assert_eq!(
            (ordinal, write_offset),
            (70, std::fs::metadata(&path).unwrap().len())
        );
        assert_eq!(index, vec![(1, 0), (65, offset_64)]);

        let tail = read_logical_wal_entries_from(&path, offset_64).unwrap();
        assert_eq!((tail.first().unwrap().lsn, tail.len()), (65, 6));

        let rewritten = dir.path().join("rewrite.wal");
        assert_eq!(
            rewrite_logical_wal_entries(&path, &rewritten, &tail).unwrap(),
            70
        );
        assert!(!rewritten.exists());
        assert_eq!(read_and_repair_logical_wal_entries(&path).unwrap(), tail);
    }

    #[test]
    fn v1_legacy_frame_decodes_with_zero_term_and_timestamp() {
        let mut frame = LOGICAL_WAL_SPOOL_MAGIC.to_vec();
        frame.push(LOGICAL_WAL_SPOOL_VERSION_V1);
        write_u64(&mut frame, 42);
        write_u64(&mut frame, 3);
        frame.extend_from_slice(b"old");
        let (_dir, path) = write_temp(&frame);
        let entries = read_and_repair_logical_wal_entries(&path).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            (
                entries[0].term,
                entries[0].timestamp_ms,
                entries[0].lsn,
                entries[0].version
            ),
            (0, 0, 42, LOGICAL_WAL_SPOOL_VERSION_V1)
        );
        assert_eq!(entries[0].data, b"old");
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
        ] {
            let mut bytes = valid.clone();
            bytes.extend_from_slice(&tail);
            let (_dir, path) = write_temp(&bytes);
            assert_eq!(
                read_and_repair_logical_wal_entries(&path).unwrap().len(),
                1,
                "{name}"
            );
            assert_eq!(std::fs::metadata(&path).unwrap().len(), valid.len() as u64);
        }
    }

    #[test]
    fn checksum_and_implausible_payload_are_repaired_away() {
        let valid = encode_logical_wal_v3(1, None, 1, 1, b"ok").unwrap();
        let mut corrupt = encode_logical_wal_v3(1, None, 2, 2, b"bad").unwrap();
        *corrupt.last_mut().unwrap() ^= 0xff;
        let mut implausible = LOGICAL_WAL_SPOOL_MAGIC.to_vec();
        implausible.push(LOGICAL_WAL_SPOOL_VERSION_V3);
        for v in [1u64, 0, 2, 3] {
            write_u64(&mut implausible, v);
        }
        implausible.extend_from_slice(&(MAX_PLAUSIBLE_PAYLOAD as u32 + 1).to_le_bytes());

        for tail in [corrupt, implausible] {
            let mut bytes = valid.clone();
            bytes.extend_from_slice(&tail);
            let (_dir, path) = write_temp(&bytes);
            assert_eq!(read_and_repair_logical_wal_entries(&path).unwrap().len(), 1);
            assert_eq!(std::fs::metadata(&path).unwrap().len(), valid.len() as u64);
        }
    }
}
