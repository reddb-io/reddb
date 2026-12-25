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
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Take, Write};
use std::path::{Path, PathBuf};

use crate::vfs::fsync_parent_dir;

pub const LOGICAL_WAL_SPOOL_MAGIC: &[u8; 4] = b"RDLW";
pub const LOGICAL_WAL_SPOOL_VERSION_V1: u8 = 1;
pub const LOGICAL_WAL_SPOOL_VERSION_V2: u8 = 2;
pub const LOGICAL_WAL_SPOOL_VERSION_V3: u8 = 3;
pub const LOGICAL_WAL_SPOOL_VERSION_CURRENT: u8 = LOGICAL_WAL_SPOOL_VERSION_V3;
pub const LOGICAL_WAL_V3_HEADER_LEN: u64 = 4 + 1 + 8 + 8 + 8 + 8 + 4;
pub const LOGICAL_WAL_CRC_LEN: u64 = 4;
pub const LOGICAL_WAL_SEEK_INDEX_INTERVAL: u64 = 64;

const READ_BUFFER_BYTES: usize = 256 * 1024;
const COPY_BUFFER_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalWalEntry {
    pub term: u64,
    pub ownership_epoch: Option<u64>,
    pub lsn: u64,
    pub timestamp_ms: u64,
    pub data: Vec<u8>,
    pub version: u8,
}

impl LogicalWalEntry {
    /// Bytes that this record takes in the file.
    fn framed_len(&self) -> u64 {
        let around_the_payload = match self.version {
            LOGICAL_WAL_SPOOL_VERSION_V1 => 4 + 1 + 8 + 8,
            LOGICAL_WAL_SPOOL_VERSION_V2 => 4 + 1 + 8 + 8 + 4 + LOGICAL_WAL_CRC_LEN,
            _ => LOGICAL_WAL_V3_HEADER_LEN + LOGICAL_WAL_CRC_LEN,
        };
        around_the_payload + self.data.len() as u64
    }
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

/// Where the records of a logical WAL spool are, without their contents.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogicalWalIndex {
    /// `(lsn, offset)` of one in every [`LOGICAL_WAL_SEEK_INDEX_INTERVAL`]
    /// records, ascending.
    pub checkpoints: Vec<(u64, u64)>,
    /// Offset behind the last record.
    pub end_offset: u64,
    pub record_count: u64,
    pub last_lsn: u64,
}

impl LogicalWalIndex {
    fn push(&mut self, lsn: u64, framed_len: u64) {
        if self
            .record_count
            .is_multiple_of(LOGICAL_WAL_SEEK_INDEX_INTERVAL)
            && self.checkpoints.last().map(|(l, _)| *l) != Some(lsn)
        {
            self.checkpoints.push((lsn, self.end_offset));
        }
        self.record_count += 1;
        self.end_offset += framed_len;
        self.last_lsn = lsn;
    }
}

/// Index the spool and cut off what follows its last whole record. Only one
/// record at a time is in memory, so a large log needs no more than a small one.
pub fn repair_and_index_logical_wal(path: &Path) -> io::Result<LogicalWalIndex> {
    let mut index = LogicalWalIndex::default();
    if !path.exists() {
        return Ok(index);
    }
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::with_capacity(READ_BUFFER_BYTES, &file).take(file_len);
    while let Some(entry) = read_logical_wal_frame(&mut reader)? {
        index.push(entry.lsn, entry.framed_len());
    }
    // Also when only one to three bytes of the next record are there.
    if index.end_offset < file_len {
        file.set_len(index.end_offset)?;
        file.sync_all()?;
    }
    Ok(index)
}

/// A reader that knows how many bytes follow in the file.
fn open_at(path: &Path, offset: u64) -> io::Result<Take<BufReader<File>>> {
    let mut file = File::open(path)?;
    let left = file.metadata()?.len().saturating_sub(offset);
    file.seek(SeekFrom::Start(offset))?;
    Ok(BufReader::with_capacity(READ_BUFFER_BYTES, file).take(left))
}

pub fn read_logical_wal_entries_from(
    path: &Path,
    start_offset: u64,
) -> io::Result<Vec<LogicalWalEntry>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let mut reader = open_at(path, start_offset)?;
    let mut entries = Vec::new();
    while let Some(entry) = read_logical_wal_frame(&mut reader)? {
        entries.push(entry);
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
    let mut reader = open_at(path, start_offset)?;
    let mut entries = Vec::new();
    let mut payload_bytes = 0usize;
    while entries.len() < max_count {
        let Some(entry) = read_logical_wal_frame(&mut reader)? else {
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

/// The new, shorter log of a cleanup: a copy of the records behind a position.
///
/// The copy is made while the log is still read and written. Only the last
/// step, [`Self::replace_log`], needs the log for itself. A copy that is
/// dropped before leaves the log as it is.
pub struct LogicalWalCopy {
    log: PathBuf,
    temp_path: PathBuf,
    temp: File,
    after_lsn: u64,
    copied_to: u64,
    synced: bool,
    index: LogicalWalIndex,
}

impl LogicalWalCopy {
    /// Records up to `after_lsn` stay out. `start_offset` is the start of a
    /// record that is not behind the first one to keep.
    pub fn begin(
        log: &Path,
        temp_path: &Path,
        start_offset: u64,
        after_lsn: u64,
    ) -> io::Result<Self> {
        // One can be left from a cleanup that a crash has ended.
        let _ = fs::remove_file(temp_path);
        let temp = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(temp_path)?;
        Ok(Self {
            log: log.to_path_buf(),
            temp_path: temp_path.to_path_buf(),
            temp,
            after_lsn,
            copied_to: start_offset,
            synced: false,
            index: LogicalWalIndex::default(),
        })
    }

    /// Offset in the log up to which the copy is complete.
    pub fn copied_to(&self) -> u64 {
        self.copied_to
    }

    /// Copy on to `end_offset`, the end of a record, but stop after about
    /// `max_bytes`. Records of older versions are written as version 3;
    /// `complete` fills in what they don't have.
    ///
    /// Drop the copy after an error. A record that can't be read is one: its
    /// followers would be lost.
    pub fn copy_until(
        &mut self,
        end_offset: u64,
        max_bytes: u64,
        mut complete: impl FnMut(&mut LogicalWalEntry),
    ) -> io::Result<()> {
        let stop = end_offset.min(self.copied_to.saturating_add(max_bytes));
        if self.copied_to >= stop {
            return Ok(());
        }
        let mut reader = open_at(&self.log, self.copied_to)?;
        let mut temp = BufWriter::with_capacity(COPY_BUFFER_BYTES, &self.temp);
        self.synced = false;
        while self.copied_to < stop {
            let Some(mut entry) = read_logical_wal_frame(&mut reader)? else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("no whole log record at offset {}", self.copied_to),
                ));
            };
            self.copied_to += entry.framed_len();
            if entry.lsn <= self.after_lsn {
                continue;
            }
            complete(&mut entry);
            let frame = encode_logical_wal_v3(
                entry.term,
                entry.ownership_epoch,
                entry.lsn,
                entry.timestamp_ms,
                &entry.data,
            )?;
            temp.write_all(&frame)?;
            self.index.push(entry.lsn, frame.len() as u64);
        }
        temp.flush()?;
        drop(temp);
        self.temp.sync_all()?;
        self.synced = true;
        Ok(())
    }

    /// Put the copy in the place of the log. Nobody may write to the log since
    /// the last [`Self::copy_until`], or have it open for writing.
    pub fn replace_log(mut self) -> io::Result<LogicalWalIndex> {
        if !self.synced {
            self.temp.sync_all()?;
        }
        #[cfg(feature = "full")]
        crate::primary_replica::crash_inject("logical_wal_rewrite_before_rename");
        fs::rename(&self.temp_path, &self.log)?;
        #[cfg(feature = "full")]
        crate::primary_replica::crash_inject("logical_wal_rewrite_after_rename");
        // Later records go to the new file. Without this, a power failure could
        // bring the old one back without them.
        fsync_parent_dir(&self.log);
        Ok(std::mem::take(&mut self.index))
    }
}

impl Drop for LogicalWalCopy {
    fn drop(&mut self) {
        // After `replace_log` there is none.
        let _ = fs::remove_file(&self.temp_path);
    }
}

/// The next whole record, or `None` at the end or where the file is damaged.
/// A read error is neither: the records behind it are still there.
fn read_logical_wal_frame(reader: &mut Take<impl Read>) -> io::Result<Option<LogicalWalEntry>> {
    match read_record(reader) {
        Ok(entry) => Ok(Some(entry)),
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData
            ) =>
        {
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

fn read_record(reader: &mut Take<impl Read>) -> io::Result<LogicalWalEntry> {
    let magic: [u8; 4] = read_bytes(reader)?;
    if &magic != LOGICAL_WAL_SPOOL_MAGIC {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let [version] = read_bytes(reader)?;
    match version {
        LOGICAL_WAL_SPOOL_VERSION_V3 => read_one_v3(reader),
        LOGICAL_WAL_SPOOL_VERSION_V2 => read_one_v2(reader),
        LOGICAL_WAL_SPOOL_VERSION_V1 => read_one_v1(reader),
        _ => Err(io::ErrorKind::InvalidData.into()),
    }
}

fn read_one_v3(reader: &mut Take<impl Read>) -> io::Result<LogicalWalEntry> {
    let term = read_u64(reader)?;
    let ownership_epoch = Some(read_u64(reader)?).filter(|epoch| *epoch != 0);
    let lsn = read_u64(reader)?;
    let timestamp_ms = read_u64(reader)?;
    let payload_len = read_u32(reader)?;
    let data = read_payload(reader, payload_len.into())?;
    let expected_crc = compute_logical_v3_crc(
        LOGICAL_WAL_SPOOL_VERSION_V3,
        term,
        ownership_epoch,
        lsn,
        timestamp_ms,
        &data,
    );
    if read_u32(reader)? != expected_crc {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(LogicalWalEntry {
        term,
        ownership_epoch,
        lsn,
        timestamp_ms,
        data,
        version: LOGICAL_WAL_SPOOL_VERSION_V3,
    })
}

fn read_one_v2(reader: &mut Take<impl Read>) -> io::Result<LogicalWalEntry> {
    let lsn = read_u64(reader)?;
    let timestamp_ms = read_u64(reader)?;
    let payload_len = read_u32(reader)?;
    let data = read_payload(reader, payload_len.into())?;
    let expected_crc =
        compute_logical_v2_crc(LOGICAL_WAL_SPOOL_VERSION_V2, lsn, timestamp_ms, &data);
    if read_u32(reader)? != expected_crc {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(LogicalWalEntry {
        term: 0,
        ownership_epoch: None,
        lsn,
        timestamp_ms,
        data,
        version: LOGICAL_WAL_SPOOL_VERSION_V2,
    })
}

fn read_one_v1(reader: &mut Take<impl Read>) -> io::Result<LogicalWalEntry> {
    let lsn = read_u64(reader)?;
    let payload_len = read_u64(reader)?;
    let data = read_payload(reader, payload_len)?;
    Ok(LogicalWalEntry {
        term: 0,
        ownership_epoch: None,
        lsn,
        timestamp_ms: 0,
        data,
        version: LOGICAL_WAL_SPOOL_VERSION_V1,
    })
}

fn read_bytes<const N: usize>(reader: &mut Take<impl Read>) -> io::Result<[u8; N]> {
    let mut bytes = [0u8; N];
    reader.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn read_u64(reader: &mut Take<impl Read>) -> io::Result<u64> {
    read_bytes(reader).map(u64::from_le_bytes)
}

fn read_u32(reader: &mut Take<impl Read>) -> io::Result<u32> {
    read_bytes(reader).map(u32::from_le_bytes)
}

fn read_payload(reader: &mut Take<impl Read>, payload_len: u64) -> io::Result<Vec<u8>> {
    // Before memory is reserved: a damaged length can be any number.
    if payload_len > reader.limit() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut payload = vec![0u8; payload_len as usize];
    reader.read_exact(&mut payload)?;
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

    fn repair_and_read(path: &Path) -> io::Result<Vec<LogicalWalEntry>> {
        let index = repair_and_index_logical_wal(path)?;
        let entries = read_logical_wal_entries_from(path, 0)?;
        assert_eq!(index.record_count, entries.len() as u64);
        assert_eq!(index.last_lsn, entries.last().map_or(0, |entry| entry.lsn));
        assert_eq!(
            index.end_offset,
            fs::metadata(path).map_or(0, |metadata| metadata.len())
        );
        Ok(entries)
    }

    #[test]
    fn v3_roundtrip_preserves_framing_term_and_timestamp() {
        let path = temp_path("v3");
        let frame = encode_logical_wal_v3(7, None, 42, 99, b"payload").expect("encode");
        std::fs::write(&path, frame).expect("write");

        let entries = repair_and_read(&path).expect("read");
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

        let entries = repair_and_read(&path).expect("repair");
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

        let entries = repair_and_read(&path).expect("read");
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

        let entries = repair_and_read(&path).expect("read");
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
        assert!(repair_and_read(&path).unwrap().is_empty());
        assert!(read_logical_wal_entries_from(&path, 0).unwrap().is_empty());
        assert!(!path.exists());
    }

    #[test]
    fn read_from_seek_index_starts_at_a_checkpoint() {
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

        let index = repair_and_index_logical_wal(&path).unwrap();
        assert_eq!(index.record_count, 70);
        assert_eq!(index.last_lsn, 70);
        assert_eq!(index.end_offset, std::fs::metadata(&path).unwrap().len());
        assert_eq!(index.checkpoints, vec![(1, 0), (65, offset_64)]);

        let tail = read_logical_wal_entries_from(&path, offset_64).unwrap();
        assert_eq!(tail.first().unwrap().lsn, 65);
        assert_eq!(tail.len(), 6);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn a_copy_follows_the_log_and_replaces_it() {
        let path = temp_path("copy");
        let copy_path = temp_path("copy-temp");
        let mut bytes = encode_logical_wal_v2_for_compat(1, 0, b"gone").unwrap();
        let start_offset = bytes.len() as u64;
        for lsn in 2..=100u64 {
            bytes.extend_from_slice(&match lsn {
                2..=5 => encode_logical_wal_v2_for_compat(lsn, 0, b"old").unwrap(),
                _ => encode_logical_wal_v3(3, Some(9), lsn, lsn, &[7; 50]).unwrap(),
            });
        }
        std::fs::write(&path, &bytes).unwrap();
        std::fs::write(&copy_path, b"left from a crash").unwrap();

        let complete = |entry: &mut LogicalWalEntry| {
            entry.term = entry.term.max(1);
            entry.timestamp_ms = entry.timestamp_ms.max(1);
        };
        let mut copy = LogicalWalCopy::begin(&path, &copy_path, start_offset, 3).unwrap();
        let end = bytes.len() as u64;
        while copy.copied_to() < end {
            let before = copy.copied_to();
            copy.copy_until(end, 500, complete).unwrap();
            assert!(copy.copied_to() > before && copy.copied_to() < before + 700);
        }
        // Written while the copy was made.
        for lsn in 101..=150u64 {
            bytes.extend_from_slice(&encode_logical_wal_v3(3, None, lsn, lsn, b"new").unwrap());
        }
        std::fs::write(&path, &bytes).unwrap();
        copy.copy_until(bytes.len() as u64, u64::MAX, complete)
            .unwrap();
        let index = copy.replace_log().unwrap();

        assert!(!copy_path.exists());
        assert_eq!(index, repair_and_index_logical_wal(&path).unwrap());
        assert_eq!(index.record_count, 147);
        assert_eq!(index.last_lsn, 150);
        let entries = read_logical_wal_entries_from(&path, 0).unwrap();
        assert!(entries.iter().map(|entry| entry.lsn).eq(4..=150));
        assert_eq!((entries[0].term, entries[0].timestamp_ms), (1, 1));
        assert_eq!(entries[0].data, b"old");
        assert_eq!(entries[2].ownership_epoch, Some(9));
        assert_eq!(entries[2].data, [7; 50]);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn a_copy_never_skips_a_damaged_record() {
        let path = temp_path("copy-damaged");
        let copy_path = temp_path("copy-damaged-temp");
        let mut bytes = Vec::new();
        for lsn in 1..=9u64 {
            bytes.extend_from_slice(&encode_logical_wal_v3(1, None, lsn, lsn, b"value").unwrap());
        }
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();

        let mut copy = LogicalWalCopy::begin(&path, &copy_path, 0, 1).unwrap();
        assert!(copy
            .copy_until(bytes.len() as u64, u64::MAX, |_| {})
            .is_err());
        drop(copy);
        assert!(!copy_path.exists());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);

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

        let entries = repair_and_read(&path).unwrap();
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
            let entries = repair_and_read(&path).unwrap();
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
        let entries = repair_and_read(&path).unwrap();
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
        implausible.extend_from_slice(&(256 * 1024 * 1024u32 + 1).to_le_bytes());
        std::fs::write(&path, implausible).unwrap();
        let entries = repair_and_read(&path).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), valid.len() as u64);
        let _ = std::fs::remove_file(path);
    }
}
