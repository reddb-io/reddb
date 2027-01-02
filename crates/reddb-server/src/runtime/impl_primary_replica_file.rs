use super::*;
use crate::replication::cdc::ChangeOperation;
use crate::replication::logical::{ApplyMode, LogicalChangeApplier, ReplicaProgressPublisher};
use crate::replication::primary::PrimaryReplication;
use crate::storage::unified::store::StoreWalAction;
use crate::storage::unified::{DeferredStoreWalActions, UnifiedStoreConfig};
use reddb_types::encoding::hex;

const DEFAULT_REPLICA_RELAY_MAX_SEGMENTS: usize = 64;
const COALESCED_RELAY_MAX_RECORDS: usize = 8;
const COALESCED_RELAY_MAX_BYTES: usize = 16 * 1024;
const STAGE_RELAY_SEAL_RECORDS: u64 = 131_072;
const STAGE_RELAY_SEAL_BYTES: u64 = 32 * 1024 * 1024;
const STAGE_RELAY_BOOKMARK_MAGIC: &[u8; 4] = b"RRP1";
const STAGE_RELAY_BOOKMARK_LEN: usize = 56;
const REPLICA_STAGE_WAL_MAGIC: &[u8; 4] = b"RRW1";
const REPLICA_STAGE_WAL_HEADER_LEN: usize = 28;
const REPLICA_STAGE_WAL_PAD_MAGIC: &[u8; 4] = b"RRW0";
const REPLICA_STAGE_WAL_PAD_HEADER_LEN: usize = 20;

pub(crate) fn staged_len(record: &[u8]) -> u64 {
    (REPLICA_STAGE_WAL_HEADER_LEN + record.len()) as u64
}

const REPLICA_STAGE_WAL_INITIAL_PREALLOC_BYTES: u64 = 8 * 1024 * 1024;
const REPLICA_STAGE_WAL_RESET_THRESHOLD_BYTES: u64 = 8 * 1024 * 1024;

#[cfg(all(feature = "server", not(target_family = "wasm")))]
#[derive(Debug)]
pub(crate) enum NewCopyError {
    NeedsUpdate(u32),
    Interrupted(String),
    Failed(RedDBError),
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl std::fmt::Display for NewCopyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NeedsUpdate(version) => write!(
                f,
                "this replica needs an update: the copy from the primary has version {version}, \
                 which this server cannot read. It has stopped copying and keeps its old rows. \
                 Install the version of the primary on this server"
            ),
            Self::Interrupted(err) => write!(f, "replication snapshot: {err}"),
            Self::Failed(err) => write!(f, "{err}"),
        }
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl From<RedDBError> for NewCopyError {
    fn from(err: RedDBError) -> Self {
        Self::Failed(err)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StageRelayBookmark {
    pub timeline: u64,
    pub start_lsn: u64,
    pub end_lsn: u64,
    pub stage_start_offset: u64,
    pub stage_end_offset: u64,
    pub record_count: u64,
}

impl StageRelayBookmark {
    pub(crate) fn encode(self) -> [u8; STAGE_RELAY_BOOKMARK_LEN] {
        let mut out = [0u8; STAGE_RELAY_BOOKMARK_LEN];
        out[0..4].copy_from_slice(STAGE_RELAY_BOOKMARK_MAGIC);
        out[4..12].copy_from_slice(&self.timeline.to_le_bytes());
        out[12..20].copy_from_slice(&self.start_lsn.to_le_bytes());
        out[20..28].copy_from_slice(&self.end_lsn.to_le_bytes());
        out[28..36].copy_from_slice(&self.stage_start_offset.to_le_bytes());
        out[36..44].copy_from_slice(&self.stage_end_offset.to_le_bytes());
        out[44..52].copy_from_slice(&self.record_count.to_le_bytes());
        let crc = crc32fast::hash(&out[0..52]);
        out[52..56].copy_from_slice(&crc.to_le_bytes());
        out
    }
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != STAGE_RELAY_BOOKMARK_LEN || &bytes[0..4] != STAGE_RELAY_BOOKMARK_MAGIC {
            return None;
        }
        let expected_crc = u32::from_le_bytes(bytes[52..56].try_into().ok()?);
        if crc32fast::hash(&bytes[0..52]) != expected_crc {
            return None;
        }
        let timeline = u64::from_le_bytes(bytes[4..12].try_into().ok()?);
        let start_lsn = u64::from_le_bytes(bytes[12..20].try_into().ok()?);
        let end_lsn = u64::from_le_bytes(bytes[20..28].try_into().ok()?);
        let stage_start_offset = u64::from_le_bytes(bytes[28..36].try_into().ok()?);
        let stage_end_offset = u64::from_le_bytes(bytes[36..44].try_into().ok()?);
        let record_count = u64::from_le_bytes(bytes[44..52].try_into().ok()?);
        if start_lsn == 0
            || end_lsn < start_lsn
            || stage_end_offset <= stage_start_offset
            || record_count == 0
        {
            return None;
        }
        Some(Self {
            timeline,
            start_lsn,
            end_lsn,
            stage_start_offset,
            stage_end_offset,
            record_count,
        })
    }
    pub(crate) fn is_seal_ready(&self) -> bool {
        self.record_count >= STAGE_RELAY_SEAL_RECORDS
            || self
                .stage_end_offset
                .saturating_sub(self.stage_start_offset)
                >= STAGE_RELAY_SEAL_BYTES
    }
}

pub(crate) struct ReplicaStageWal {
    file: std::fs::File,
    #[cfg(target_os = "linux")]
    wt_file: Option<std::fs::File>,
    #[cfg(target_os = "linux")]
    direct_file: Option<(std::fs::File, usize)>,
    #[cfg(target_os = "linux")]
    aligned_buf: crate::storage::wal::writer::AlignedWalBuf,
    scratch: Vec<u8>,
    write_offset: u64,
    preallocated_bytes: u64,
    #[cfg(target_os = "linux")]
    wrapped_high_water: u64,
    max_staged_lsn: u64,
}

fn parse_stage_wal_pad(bytes: &[u8], cursor: usize, prev_lsn: u64) -> Option<usize> {
    if prev_lsn == 0 || cursor + REPLICA_STAGE_WAL_PAD_HEADER_LEN > bytes.len() {
        return None;
    }
    if &bytes[cursor..cursor + 4] != REPLICA_STAGE_WAL_PAD_MAGIC {
        return None;
    }
    let pad_lsn = u64::from_le_bytes(bytes[cursor + 4..cursor + 12].try_into().ok()?);
    if pad_lsn != prev_lsn {
        return None;
    }
    let pad_body_len =
        u32::from_le_bytes(bytes[cursor + 12..cursor + 16].try_into().ok()?) as usize;
    let expected_crc = u32::from_le_bytes(bytes[cursor + 16..cursor + 20].try_into().ok()?);
    let pad_end = cursor
        .checked_add(REPLICA_STAGE_WAL_PAD_HEADER_LEN)?
        .checked_add(pad_body_len)?;
    if pad_end > bytes.len() {
        return None;
    }
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(REPLICA_STAGE_WAL_PAD_MAGIC);
    hasher.update(&pad_lsn.to_le_bytes());
    hasher.update(&(pad_body_len as u32).to_le_bytes());
    if hasher.finalize() != expected_crc {
        return None;
    }
    Some(pad_end)
}

#[cfg(any(target_os = "linux", test))]
fn append_stage_wal_sector_pad(scratch: &mut Vec<u8>, batch_max_lsn: u64, sector_align: usize) {
    debug_assert!(sector_align >= REPLICA_STAGE_WAL_PAD_HEADER_LEN);
    debug_assert!(batch_max_lsn > 0);
    let rem = scratch.len() % sector_align;
    if rem == 0 {
        return;
    }
    let mut pad_total = sector_align - rem;
    if pad_total < REPLICA_STAGE_WAL_PAD_HEADER_LEN {
        pad_total += sector_align;
    }
    let pad_body_len = u32::try_from(pad_total - REPLICA_STAGE_WAL_PAD_HEADER_LEN)
        .expect("sector padding fits in u32");
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(REPLICA_STAGE_WAL_PAD_MAGIC);
    hasher.update(&batch_max_lsn.to_le_bytes());
    hasher.update(&pad_body_len.to_le_bytes());
    let crc = hasher.finalize();
    scratch.extend_from_slice(REPLICA_STAGE_WAL_PAD_MAGIC);
    scratch.extend_from_slice(&batch_max_lsn.to_le_bytes());
    scratch.extend_from_slice(&pad_body_len.to_le_bytes());
    scratch.extend_from_slice(&crc.to_le_bytes());
    scratch.resize(scratch.len() + pad_body_len as usize, 0u8);
    debug_assert_eq!(scratch.len() % sector_align, 0);
}

fn scan_stage_wal_valid_end(file: &mut std::fs::File) -> std::io::Result<u64> {
    use std::io::{Read, Seek};
    file.seek(std::io::SeekFrom::Start(0))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let mut cursor = 0usize;
    let mut prev_lsn = 0u64;
    while cursor < bytes.len() {
        if bytes.len() - cursor >= 4 && &bytes[cursor..cursor + 4] == REPLICA_STAGE_WAL_PAD_MAGIC {
            let Some(pad_end) = parse_stage_wal_pad(&bytes, cursor, prev_lsn) else {
                break;
            };
            cursor = pad_end;
            continue;
        }
        if cursor + REPLICA_STAGE_WAL_HEADER_LEN > bytes.len()
            || &bytes[cursor..cursor + 4] != REPLICA_STAGE_WAL_MAGIC
        {
            break;
        }
        let lsn = u64::from_le_bytes(
            bytes[cursor + 4..cursor + 12]
                .try_into()
                .expect("8-byte lsn"),
        );
        if lsn <= prev_lsn {
            break;
        }
        let term = u64::from_le_bytes(
            bytes[cursor + 12..cursor + 20]
                .try_into()
                .expect("8-byte term"),
        );
        let len = u32::from_le_bytes(
            bytes[cursor + 20..cursor + 24]
                .try_into()
                .expect("4-byte len"),
        ) as usize;
        let expected_crc = u32::from_le_bytes(
            bytes[cursor + 24..cursor + 28]
                .try_into()
                .expect("4-byte crc"),
        );
        let payload_start = cursor + REPLICA_STAGE_WAL_HEADER_LEN;
        let Some(payload_end) = payload_start.checked_add(len) else {
            break;
        };
        if payload_end > bytes.len() {
            break;
        }
        let payload = &bytes[payload_start..payload_end];
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&lsn.to_le_bytes());
        hasher.update(&term.to_le_bytes());
        hasher.update(&(len as u32).to_le_bytes());
        hasher.update(payload);
        if hasher.finalize() != expected_crc {
            break;
        }
        prev_lsn = lsn;
        cursor = payload_end;
    }
    Ok(cursor as u64)
}

fn zero_fill_file_to(file: &mut std::fs::File, target_len: u64) -> std::io::Result<u64> {
    use std::io::{Seek, Write};
    let current_len = file.seek(std::io::SeekFrom::End(0))?;
    if current_len >= target_len {
        return Ok(current_len);
    }
    static ZERO_CHUNK: [u8; 64 * 1024] = [0u8; 64 * 1024];
    let mut remaining = target_len - current_len;
    while remaining > 0 {
        let to_write =
            usize::try_from(remaining.min(ZERO_CHUNK.len() as u64)).unwrap_or(ZERO_CHUNK.len());
        file.write_all(&ZERO_CHUNK[..to_write])?;
        remaining -= to_write as u64;
    }
    file.sync_all()?;
    Ok(target_len)
}

impl ReplicaStageWal {
    pub(crate) fn open(path: &std::path::Path, initial_lsn: u64) -> std::io::Result<Self> {
        use std::io::Seek;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        let file_len = file.seek(std::io::SeekFrom::End(0))?;
        #[cfg_attr(not(target_os = "linux"), allow(unused_variables))]
        let (write_offset, preallocated_bytes, wrapped_high_water) = if file_len == 0 {
            let prealloc = zero_fill_file_to(&mut file, REPLICA_STAGE_WAL_INITIAL_PREALLOC_BYTES)?;
            (0, prealloc, 0)
        } else {
            let valid_end = scan_stage_wal_valid_end(&mut file)?;
            let prealloc = if file_len < REPLICA_STAGE_WAL_INITIAL_PREALLOC_BYTES {
                zero_fill_file_to(&mut file, REPLICA_STAGE_WAL_INITIAL_PREALLOC_BYTES)?
            } else {
                file_len
            };
            (valid_end, prealloc, file_len)
        };
        #[cfg(target_os = "linux")]
        let (direct_file, wt_file) = {
            let fs_profile = reddb_file::FsProfile::probe_path(path);
            if fs_profile.fua_write_through_safe {
                let direct = crate::storage::wal::writer::try_open_direct_dsync(
                    path,
                    &fs_profile,
                    preallocated_bytes,
                );
                let wt = {
                    use std::os::unix::fs::OpenOptionsExt;
                    std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .custom_flags(libc::O_DSYNC)
                        .open(path)
                        .ok()
                };
                (direct, wt)
            } else {
                (None, None)
            }
        };
        Ok(Self {
            file,
            #[cfg(target_os = "linux")]
            wt_file,
            #[cfg(target_os = "linux")]
            direct_file,
            #[cfg(target_os = "linux")]
            aligned_buf: crate::storage::wal::writer::AlignedWalBuf::new(),
            scratch: Vec::with_capacity(16 * 1024),
            write_offset,
            preallocated_bytes,
            #[cfg(target_os = "linux")]
            wrapped_high_water,
            max_staged_lsn: initial_lsn,
        })
    }
    fn ensure_preallocated(&mut self, needed_end: u64) -> std::io::Result<()> {
        if needed_end <= self.preallocated_bytes {
            return Ok(());
        }
        let chunk = REPLICA_STAGE_WAL_INITIAL_PREALLOC_BYTES;
        let target = needed_end
            .checked_add(chunk - 1)
            .map(|v| (v / chunk) * chunk)
            .unwrap_or(needed_end);
        self.preallocated_bytes = zero_fill_file_to(&mut self.file, target)?;
        Ok(())
    }
    pub(crate) fn append_batch_and_sync(
        &mut self,
        records: &[(u64, u64, &[u8])],
    ) -> std::io::Result<(u64, u64, u64)> {
        if records.is_empty() {
            return Ok((self.max_staged_lsn, self.write_offset, self.write_offset));
        }
        self.scratch.clear();
        let est_bytes: usize = records
            .iter()
            .map(|(_, _, payload)| REPLICA_STAGE_WAL_HEADER_LEN + payload.len())
            .sum::<usize>()
            .saturating_add(reddb_file::WAL_DIRECT_SECTOR_BYTES * 2);
        self.scratch.reserve(est_bytes);
        let mut batch_max = self.max_staged_lsn;
        for &(lsn, term, payload) in records {
            let len = u32::try_from(payload.len()).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "replica stage WAL record exceeds u32 length",
                )
            })?;
            let mut hasher = crc32fast::Hasher::new();
            let lsn_bytes = lsn.to_le_bytes();
            let term_bytes = term.to_le_bytes();
            let len_bytes = len.to_le_bytes();
            hasher.update(&lsn_bytes);
            hasher.update(&term_bytes);
            hasher.update(&len_bytes);
            hasher.update(payload);
            let crc = hasher.finalize();
            self.scratch.extend_from_slice(REPLICA_STAGE_WAL_MAGIC);
            self.scratch.extend_from_slice(&lsn_bytes);
            self.scratch.extend_from_slice(&term_bytes);
            self.scratch.extend_from_slice(&len_bytes);
            self.scratch.extend_from_slice(&crc.to_le_bytes());
            self.scratch.extend_from_slice(payload);
            batch_max = batch_max.max(lsn);
        }
        let start_offset = self.write_offset;
        #[cfg(target_os = "linux")]
        if let Some((_, sector_align)) = self.direct_file {
            if start_offset % (sector_align as u64) == 0 {
                use std::os::unix::fs::FileExt;
                append_stage_wal_sector_pad(&mut self.scratch, batch_max, sector_align);
                let payload_written = self.scratch.len() as u64;
                let end_offset = start_offset.checked_add(payload_written).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "replica stage WAL offset overflow",
                    )
                })?;
                if end_offset < self.wrapped_high_water {
                    self.scratch.resize(self.scratch.len() + sector_align, 0u8);
                }
                let io_end = start_offset.saturating_add(self.scratch.len() as u64);
                self.ensure_preallocated(io_end)?;
                let aligned = self.aligned_buf.copy_aligned(&self.scratch)?;
                if let Some((ref direct_file, _)) = self.direct_file {
                    direct_file.write_all_at(aligned, start_offset)?;
                }
                self.aligned_buf.shrink_if_oversized();
                self.write_offset = end_offset;
                self.max_staged_lsn = batch_max;
                return Ok((batch_max, start_offset, end_offset));
            }
        }
        let payload_written = self.scratch.len() as u64;
        self.scratch.extend_from_slice(&[0u8; 4]);
        let end_offset = start_offset.checked_add(payload_written).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "replica stage WAL offset overflow",
            )
        })?;
        self.ensure_preallocated(end_offset.saturating_add(4))?;
        #[cfg(target_os = "linux")]
        if let Some(ref wt_file) = self.wt_file {
            use std::os::unix::fs::FileExt;
            wt_file.write_all_at(&self.scratch, start_offset)?;
        } else {
            use std::io::{Seek, Write};
            self.file.seek(std::io::SeekFrom::Start(start_offset))?;
            self.file.write_all(&self.scratch)?;
            self.file.sync_data()?;
        }
        #[cfg(not(target_os = "linux"))]
        {
            use std::io::{Seek, Write};
            self.file.seek(std::io::SeekFrom::Start(start_offset))?;
            self.file.write_all(&self.scratch)?;
            self.file.sync_data()?;
        }
        self.write_offset = end_offset;
        self.max_staged_lsn = batch_max;
        Ok((batch_max, start_offset, end_offset))
    }
    pub(crate) fn rewind_before_write_if_caught_up(&mut self, safe_reset_lsn: u64) -> bool {
        if safe_reset_lsn >= self.max_staged_lsn
            && self.write_offset >= REPLICA_STAGE_WAL_RESET_THRESHOLD_BYTES
        {
            #[cfg(target_os = "linux")]
            {
                self.wrapped_high_water = self.wrapped_high_water.max(self.write_offset);
            }
            self.write_offset = 0;
            return true;
        }
        false
    }
    pub(crate) fn truncate_all(&mut self) -> std::io::Result<()> {
        use std::io::Seek;
        self.file.set_len(0)?;
        self.file.seek(std::io::SeekFrom::Start(0))?;
        self.file.sync_all()?;
        self.write_offset = 0;
        self.preallocated_bytes = 0;
        #[cfg(target_os = "linux")]
        {
            self.wrapped_high_water = 0;
        }
        Ok(())
    }
}

pub(super) fn read_staged_wal_range(
    path: &std::path::Path,
    start_offset: u64,
    end_offset: u64,
    expected_start_lsn: u64,
    expected_end_lsn: u64,
) -> std::io::Result<Vec<(u64, Vec<u8>)>> {
    use std::io::{Read, Seek};
    crate::bail_if!(
        end_offset <= start_offset,
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "empty replica stage WAL byte range",
        )
    );
    let slice_len = usize::try_from(end_offset - start_offset).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "replica stage WAL range exceeds addressable memory",
        )
    })?;
    let mut file = std::fs::File::open(path)?;
    file.seek(std::io::SeekFrom::Start(start_offset))?;
    let mut bytes = vec![0u8; slice_len];
    file.read_exact(&mut bytes)?;
    let mut out = Vec::new();
    let mut cursor = 0usize;
    let mut prev_lsn = 0u64;
    while cursor < bytes.len() {
        if bytes.len() - cursor >= 4 && &bytes[cursor..cursor + 4] == REPLICA_STAGE_WAL_PAD_MAGIC {
            let Some(pad_end) = parse_stage_wal_pad(&bytes, cursor, prev_lsn) else {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "corrupt padding inside replica stage WAL bookmark range",
                ));
            };
            cursor = pad_end;
            continue;
        }
        crate::bail_if!(
            cursor + REPLICA_STAGE_WAL_HEADER_LEN > bytes.len()
                || &bytes[cursor..cursor + 4] != REPLICA_STAGE_WAL_MAGIC,
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "corrupt header inside replica stage WAL bookmark range",
            )
        );
        let lsn = u64::from_le_bytes(
            bytes[cursor + 4..cursor + 12]
                .try_into()
                .expect("8-byte lsn"),
        );
        let term = u64::from_le_bytes(
            bytes[cursor + 12..cursor + 20]
                .try_into()
                .expect("8-byte term"),
        );
        let len = u32::from_le_bytes(
            bytes[cursor + 20..cursor + 24]
                .try_into()
                .expect("4-byte len"),
        ) as usize;
        let expected_crc = u32::from_le_bytes(
            bytes[cursor + 24..cursor + 28]
                .try_into()
                .expect("4-byte crc"),
        );
        let payload_start = cursor + REPLICA_STAGE_WAL_HEADER_LEN;
        let payload_end = payload_start.checked_add(len).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "stage WAL length overflow")
        })?;
        crate::bail_if!(
            payload_end > bytes.len(),
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "truncated payload inside replica stage WAL bookmark range",
            )
        );
        let payload = &bytes[payload_start..payload_end];
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&lsn.to_le_bytes());
        hasher.update(&term.to_le_bytes());
        hasher.update(&(len as u32).to_le_bytes());
        hasher.update(payload);
        crate::bail_if!(
            hasher.finalize() != expected_crc,
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "CRC32 mismatch inside replica stage WAL bookmark range",
            )
        );
        crate::bail_if!(
            lsn <= prev_lsn,
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "non-monotonic LSN inside replica stage WAL bookmark range",
            )
        );
        prev_lsn = lsn;
        out.push((lsn, payload.to_vec()));
        cursor = payload_end;
    }
    let Some((first_lsn, _)) = out.first() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "no records found in replica stage WAL bookmark range",
        ));
    };
    let last_lsn = out.last().map(|(lsn, _)| *lsn).unwrap_or(0);
    crate::bail_if!(*first_lsn != expected_start_lsn || last_lsn != expected_end_lsn, std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "replica stage WAL bookmark range LSN mismatch: expected {expected_start_lsn}..={expected_end_lsn}, got {first_lsn}..={last_lsn}"
            ),
        ));
    Ok(out)
}

pub(crate) fn read_staged_wal_records_after(
    path: &std::path::Path,
    after_lsn: u64,
) -> std::io::Result<Vec<(u64, Vec<u8>)>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut out: Vec<(u64, Vec<u8>)> = Vec::new();
    let mut cursor = 0usize;
    let mut prev_lsn = 0u64;
    let mut highest = after_lsn;
    while cursor < bytes.len() {
        if bytes.len() - cursor >= 4 && &bytes[cursor..cursor + 4] == REPLICA_STAGE_WAL_PAD_MAGIC {
            let Some(pad_end) = parse_stage_wal_pad(&bytes, cursor, prev_lsn) else {
                break;
            };
            cursor = pad_end;
            continue;
        }
        if cursor + REPLICA_STAGE_WAL_HEADER_LEN > bytes.len()
            || &bytes[cursor..cursor + 4] != REPLICA_STAGE_WAL_MAGIC
        {
            break;
        }
        let lsn = u64::from_le_bytes(
            bytes[cursor + 4..cursor + 12]
                .try_into()
                .expect("8-byte lsn"),
        );
        if lsn <= prev_lsn {
            break;
        }
        prev_lsn = lsn;
        let term = u64::from_le_bytes(
            bytes[cursor + 12..cursor + 20]
                .try_into()
                .expect("8-byte term"),
        );
        let len = u32::from_le_bytes(
            bytes[cursor + 20..cursor + 24]
                .try_into()
                .expect("4-byte len"),
        ) as usize;
        let expected_crc = u32::from_le_bytes(
            bytes[cursor + 24..cursor + 28]
                .try_into()
                .expect("4-byte crc"),
        );
        let payload_start = cursor + REPLICA_STAGE_WAL_HEADER_LEN;
        let Some(payload_end) = payload_start.checked_add(len) else {
            break;
        };
        if payload_end > bytes.len() {
            break;
        }
        let payload = &bytes[payload_start..payload_end];
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&lsn.to_le_bytes());
        hasher.update(&term.to_le_bytes());
        hasher.update(&(len as u32).to_le_bytes());
        hasher.update(payload);
        if hasher.finalize() != expected_crc {
            break;
        }
        if lsn > highest {
            out.push((lsn, payload.to_vec()));
            highest = lsn;
        }
        cursor = payload_end;
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RelayDeferral {
    Synced,
    Buffered,
    SealReady,
}

fn replica_relay_max_segments() -> usize {
    std::env::var("RED_REPLICA_RELAY_MAX_SEGMENTS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .map(|v| v.max(1))
        .unwrap_or(DEFAULT_REPLICA_RELAY_MAX_SEGMENTS)
}

fn remove_pruned_relay_segments(paths: &[std::path::PathBuf]) {
    for path in paths {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(
                    path = %path.display(),
                    %error,
                    "failed to remove pruned replica relay segment"
                );
            }
        }
    }
}

fn replica_relay_wal_key(replica_id: &str) -> String {
    format!("replication.relay.pending.{}", hex::encode(replica_id))
}

struct PendingReplicaRelay {
    path: std::path::PathBuf,
    bytes: Vec<u8>,
    segment: reddb_file::ReplicaRelayLogSegment,
}

impl PendingReplicaRelay {
    fn materialize(&self) -> RedDBResult<()> {
        match std::fs::read(&self.path) {
            Ok(bytes) if bytes == self.bytes => return Ok(()),
            Ok(_) => {
                return Err(RedDBError::internal(
                    "replica relay file differs from its WAL-backed segment",
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        self.segment
            .write_verified_to_path(&self.path)
            .map_err(RedDBError::internal)?;
        Ok(())
    }
}

impl RedDBRuntime {
    pub fn replica_relay_manifest_path(&self, replica_id: &str) -> Option<std::path::PathBuf> {
        let plan = self.primary_replica_file_plan()?;
        Some(plan.relay_manifest_path(replica_id))
    }
    pub fn replica_relay_manifest(
        &self,
        replica_id: &str,
    ) -> RedDBResult<Option<reddb_file::ReplicaRelayLogManifest>> {
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let key = format!("replication.relay.{}", hex::encode(replica_id));
        if let Some(bytes) =
            crate::replication::metadata::read(&store, &key).map_err(RedDBError::internal)?
        {
            return reddb_file::ReplicaRelayLogManifest::decode(&bytes)
                .map(Some)
                .map_err(RedDBError::internal);
        }
        let Some(path) = self.replica_relay_manifest_path(replica_id) else {
            return Ok(None);
        };
        match reddb_file::ReplicaRelayLogManifest::read_from_path(path) {
            Ok(manifest) => Ok(Some(manifest)),
            Err(reddb_file::RdbFileError::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(None)
            }
            Err(error) => Err(RedDBError::Internal(error.to_string())),
        }
    }
    fn current_replica_relay_manifest(
        &self,
        replica_id: &str,
        timeline: reddb_file::TimelineId,
    ) -> RedDBResult<reddb_file::ReplicaRelayLogManifest> {
        let manifest = match self.replica_relay_manifest(replica_id)? {
            Some(manifest) => manifest,
            None => reddb_file::ReplicaRelayLogManifest::new(replica_id, timeline),
        };
        crate::bail_if!(
            manifest.replica_id != replica_id,
            Internal,
            "relay manifest replica_id {} does not match {}",
            manifest.replica_id,
            replica_id
        );
        crate::bail_if!(
            manifest.timeline != timeline,
            Internal,
            "relay manifest timeline {} is not current timeline {}",
            manifest.timeline.0,
            timeline.0
        );
        Ok(manifest)
    }
    pub(crate) fn replica_stage_wal_plan(
        &self,
        replica_id: &str,
    ) -> Option<(std::path::PathBuf, reddb_file::TimelineId)> {
        let plan = self.primary_replica_file_plan()?;
        Some((
            plan.relay_dir(replica_id).join("wal_stage.bin"),
            plan.timeline,
        ))
    }
    pub(crate) fn replica_stage_wal_path(&self, replica_id: &str) -> Option<std::path::PathBuf> {
        self.replica_stage_wal_plan(replica_id)
            .map(|(path, _)| path)
    }
    pub(crate) fn recover_replica_stage_wal(&self, replica_id: &str) -> RedDBResult<u64> {
        let _relay = self.inner.replica_relay_materialization.lock();
        let _ = self.seal_stage_backed_replica_relay_locked(replica_id)?;
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(self.config_u64("replication.last_applied_lsn", 0));
        };
        let stage_path = plan.relay_dir(replica_id).join("wal_stage.bin");
        let applied_before = self.config_u64("replication.last_applied_lsn", 0);
        let staged = read_staged_wal_records_after(&stage_path, applied_before)
            .map_err(|err| crate::err!(Internal, "read replica stage WAL: {err}"))?;
        if staged.is_empty() {
            if stage_path.is_file() {
                if let Ok(mut wal) = ReplicaStageWal::open(&stage_path, applied_before) {
                    let _ = wal.truncate_all();
                }
            }
            return Ok(applied_before);
        }
        let mut replayed_wal = self
            .replica_replay_watermark()?
            .filter(|applied| applied.last_lsn == applied_before);
        let starting_term = replayed_wal
            .map_or(crate::replication::DEFAULT_REPLICATION_TERM, |w| w.term)
            .max(self.current_replication_term());
        let applier = LogicalChangeApplier::with_watermark_and_term_store(
            applied_before,
            starting_term,
            self.shared_term_store(),
            self.inner.replica_apply_metrics.clone(),
        );
        let range_authority = self.inner.write_gate.primary_replica_range_authority();
        let mut changes = Vec::with_capacity(staged.len());
        for (_, raw) in &staged {
            let change = crate::replication::cdc::ChangeRecord::decode(raw)
                .map_err(|err| crate::err!(Internal, "decode staged replica WAL record: {err}"))?;
            changes.push(change);
        }
        let primary_lsn = changes
            .last()
            .map(|c| c.lsn)
            .unwrap_or(applied_before)
            .max(self.config_u64("replication.last_seen_primary_lsn", 0));
        let oldest_available = self.config_u64("replication.last_seen_oldest_lsn", 0);
        let oldest_opt = (oldest_available > 0).then_some(oldest_available);
        let all_plain = changes.iter().all(|c| {
            matches!(
                c.operation,
                ChangeOperation::Insert | ChangeOperation::Update | ChangeOperation::Delete
            )
        });
        let waves = std::iter::once(0..changes.len());
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        let waves = if all_plain {
            super::replica_saves::waves(&changes)
        } else {
            waves.collect()
        };
        let mut last_lsn = applied_before;
        for wave in waves {
            let changes = &changes[wave.clone()];
            let relay_records = &staged[wave];
            for change in changes {
                replayed_wal = Some(super::replica_replay::ReplicaReplayWatermark::including(
                    replayed_wal,
                    change,
                ));
                last_lsn = last_lsn.max(change.lsn);
            }
            let cursor =
                Self::replica_cursor_config(last_lsn, replayed_wal, primary_lsn, oldest_opt)?;
            if all_plain {
                let mut publish_progress = |actions: DeferredStoreWalActions| {
                    self.record_replica_relay_batch_with_cursor(
                        replica_id,
                        relay_records,
                        last_lsn,
                        Some(&cursor),
                        actions,
                        true,
                    )
                    .map(|_| ())
                };
                applier
                    .apply_replica_batch_with_progress(
                        self.inner.db.snapshot().as_ref(),
                        changes,
                        range_authority.as_ref(),
                        Some(&mut publish_progress as &mut ReplicaProgressPublisher<'_>),
                    )
                    .map_err(|err| {
                        crate::err!(Internal, "replay staged replica WAL batch: {err}")
                    })?;
                for change in changes {
                    self.sync_replicated_aux_state(
                        &change.collection,
                        change.entity_id,
                        &change.entity_kind,
                        change.operation,
                    );
                }
                self.drop_own_sketch_rows(changes);
            } else {
                for change in changes {
                    applier
                        .apply_fenced_with_progress(
                            self.inner.db.snapshot().as_ref(),
                            change,
                            ApplyMode::Replica,
                            range_authority.as_ref(),
                            None,
                        )
                        .map_err(|err| {
                            crate::err!(Internal, "replay staged replica WAL record: {err}")
                        })?;
                    self.sync_replicated_aux_state(
                        &change.collection,
                        change.entity_id,
                        &change.entity_kind,
                        change.operation,
                    );
                    self.drop_own_sketch_rows(std::slice::from_ref(change));
                }
                self.record_replica_relay_batch_with_cursor(
                    replica_id,
                    relay_records,
                    last_lsn,
                    Some(&cursor),
                    DeferredStoreWalActions::default(),
                    false,
                )?;
            }
            self.publish_replica_watermark(replayed_wal.filter(|w| w.last_lsn == last_lsn));
        }
        if let Ok(mut wal) = ReplicaStageWal::open(&stage_path, last_lsn) {
            let _ = wal.truncate_all();
        }
        Ok(last_lsn)
    }
    pub(crate) fn validate_replica_relay_history(&self, replica_id: &str) -> RedDBResult<()> {
        let _relay = self.inner.replica_relay_materialization.lock();
        self.recover_replica_stage_wal(replica_id)?;
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        if let Some(pending) = self.pending_replica_relay(replica_id)? {
            pending.materialize()?;
        }
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(());
        };
        self.current_replica_relay_manifest(replica_id, plan.timeline)?
            .validate_segments(plan.relay_dir(replica_id))
            .map_err(|err| {
                crate::err!(
                    Internal,
                    "validate replica {replica_id} relay history: {err}"
                )
            })
    }
    pub(crate) fn materialize_pending_replica_relay(&self, replica_id: &str) -> RedDBResult<()> {
        let _relay = self.inner.replica_relay_materialization.lock();
        let _ = self.seal_stage_backed_replica_relay_locked(replica_id)?;
        let Some(pending) = self.pending_replica_relay(replica_id)? else {
            return Ok(());
        };
        pending.materialize()
    }
    pub(crate) fn seal_stage_backed_replica_relay(&self, replica_id: &str) -> RedDBResult<u64> {
        let _relay = self.inner.replica_relay_materialization.lock();
        self.seal_stage_backed_replica_relay_locked(replica_id)
    }
    fn seal_stage_backed_replica_relay_locked(&self, replica_id: &str) -> RedDBResult<u64> {
        let store = self.inner.db.snapshot().store();
        let pending_key = replica_relay_wal_key(replica_id);
        let bookmark = {
            let _publication = store.vault_publication_lock.lock();
            let Some(bytes) = crate::replication::metadata::read(&store, &pending_key)? else {
                return Ok(0);
            };
            let Some(bm) = StageRelayBookmark::decode(&bytes) else {
                return Ok(0);
            };
            bm
        };
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Err(RedDBError::internal(
                "stage-backed relay bookmark requires a primary-replica file plan",
            ));
        };
        crate::bail_if!(
            bookmark.timeline != plan.timeline.0,
            Internal,
            "stage-backed relay bookmark timeline {} does not match current timeline {}",
            bookmark.timeline,
            plan.timeline.0
        );
        let stage_path = plan.relay_dir(replica_id).join("wal_stage.bin");
        let staged_records = read_staged_wal_range(
            &stage_path,
            bookmark.stage_start_offset,
            bookmark.stage_end_offset,
            bookmark.start_lsn,
            bookmark.end_lsn,
        )
        .map_err(|err| crate::err!(Internal, "seal stage-backed relay bookmark: {err}"))?;
        let relay_records: Vec<reddb_file::ReplicaRelayLogRecord> = staged_records
            .into_iter()
            .map(|(lsn, payload)| reddb_file::ReplicaRelayLogRecord::new(lsn, payload))
            .collect();
        let segment =
            reddb_file::ReplicaRelayLogSegment::from_records(plan.timeline, relay_records)
                .map_err(RedDBError::internal)?;
        let start_lsn = segment.start_lsn;
        let end_lsn = segment.end_lsn;
        let relative_path = reddb_file::layout::relay_segment_relative_path(start_lsn, end_lsn);
        let seg_path = plan.relay_dir(replica_id).join(&relative_path);
        let checksum = segment
            .write_verified_to_path(&seg_path)
            .map_err(RedDBError::internal)?;
        let segment_ref =
            reddb_file::RelayLogSegmentRef::new(relative_path, start_lsn, end_lsn, checksum)
                .map_err(RedDBError::internal)?;
        let applied_lsn = self
            .config_u64("replication.last_applied_lsn", 0)
            .max(end_lsn);
        let max_segments = replica_relay_max_segments();
        let relay_dir = plan.relay_dir(replica_id);
        let manifest_path = plan.relay_manifest_path(replica_id);
        let manifest_key = format!("replication.relay.{}", hex::encode(replica_id));
        let mut pruned_segment_paths = Vec::new();
        {
            let _publication = store.vault_publication_lock.lock();
            let current_raw = crate::replication::metadata::read(&store, &pending_key)?;
            if current_raw.as_deref() != Some(&bookmark.encode()[..]) {
                let referenced = self
                    .replica_relay_manifest(replica_id)
                    .ok()
                    .flatten()
                    .is_some_and(|manifest| {
                        manifest
                            .segments
                            .iter()
                            .any(|seg| seg.relative_path == segment_ref.relative_path)
                    });
                if !referenced {
                    let _ = std::fs::remove_file(&seg_path);
                }
                store
                    .sync_control_metadata()
                    .map_err(RedDBError::internal)?;
                return Ok(0);
            }
            let mut manifest = self.current_replica_relay_manifest(replica_id, plan.timeline)?;
            if end_lsn > manifest.flushed_lsn {
                manifest
                    .push_segment(segment_ref)
                    .map_err(RedDBError::internal)?;
            }
            manifest
                .mark_applied(applied_lsn.min(manifest.flushed_lsn))
                .map_err(RedDBError::internal)?;
            while manifest.segments.len() > max_segments
                && manifest
                    .segments
                    .first()
                    .is_some_and(|seg| seg.end_lsn < manifest.applied_lsn)
            {
                let removed = manifest.segments.remove(0);
                pruned_segment_paths.push(relay_dir.join(removed.relative_path));
            }
            let manifest_bytes = manifest.encode().map_err(RedDBError::internal)?;
            crate::replication::metadata::write_many(
                &store,
                &[
                    (manifest_key.as_str(), manifest_bytes.as_slice()),
                    (pending_key.as_str(), &[]),
                ],
            )
            .map_err(RedDBError::internal)?;
        }
        remove_pruned_relay_segments(&pruned_segment_paths);
        if let Err(error) = crate::replication::metadata::retire_legacy(&manifest_path) {
            tracing::warn!(%error, "failed to retire legacy replica relay manifest");
        }
        Ok(end_lsn)
    }
    fn resolve_replica_session_timeline(
        store: &crate::storage::unified::UnifiedStore,
        fallback: reddb_file::TimelineId,
    ) -> RedDBResult<reddb_file::TimelineId> {
        if let Some(bytes) =
            crate::replication::metadata::read(store, crate::replication::metadata::TIMELINE)
                .map_err(RedDBError::internal)?
        {
            let history =
                reddb_file::TimelineHistory::decode(&bytes).map_err(RedDBError::internal)?;
            return Ok(history
                .current()
                .unwrap_or_else(reddb_file::TimelineId::initial));
        }
        Ok(fallback)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_replica_stage_backed_relay_with_cursor(
        &self,
        replica_id: &str,
        wave_first_lsn: u64,
        wave_last_lsn: u64,
        wave_record_count: u64,
        wave_start_offset: u64,
        wave_end_offset: u64,
        cursor: &crate::serde_json::Value,
        replay_wal: crate::storage::unified::DeferredStoreWalActions,
    ) -> RedDBResult<RelayDeferral> {
        let timeline = self
            .primary_replica_file_plan_result()?
            .map(|plan| plan.timeline);
        self.record_replica_stage_backed_relay_with_cursor_on_timeline(
            replica_id,
            timeline,
            wave_first_lsn,
            wave_last_lsn,
            wave_record_count,
            wave_start_offset,
            wave_end_offset,
            cursor,
            replay_wal,
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_replica_stage_backed_relay_with_cursor_on_timeline(
        &self,
        replica_id: &str,
        fallback_timeline: Option<reddb_file::TimelineId>,
        wave_first_lsn: u64,
        wave_last_lsn: u64,
        wave_record_count: u64,
        wave_start_offset: u64,
        wave_end_offset: u64,
        cursor: &crate::serde_json::Value,
        replay_wal: crate::storage::unified::DeferredStoreWalActions,
    ) -> RedDBResult<RelayDeferral> {
        let store = self.inner.db.snapshot().store();
        let Some(fallback_timeline) = fallback_timeline else {
            store.publish_replica_control_with_wal(&[], cursor, replay_wal)?;
            return Ok(RelayDeferral::Synced);
        };
        let pending_key = replica_relay_wal_key(replica_id);
        let force_seal = super::replica_replay::replica_loop_has_relay_crash_injection();
        let mut publication = store.vault_publication_lock.lock();
        let mut timeline = Self::resolve_replica_session_timeline(&store, fallback_timeline)?;
        let existing_raw = crate::replication::metadata::read(&store, &pending_key)?;
        let (need_pre_seal, mut existing_bm) = match existing_raw.as_deref() {
            Some(bytes) if !bytes.is_empty() => match StageRelayBookmark::decode(bytes) {
                Some(prev) => {
                    let disjoint = prev.timeline != timeline.0
                        || prev.stage_end_offset != wave_start_offset
                        || prev.end_lsn >= wave_first_lsn;
                    (disjoint, (!disjoint).then_some(prev))
                }
                None => (true, None),
            },
            _ => (false, None),
        };
        if need_pre_seal {
            drop(publication);
            self.materialize_pending_replica_relay(replica_id)?;
            publication = store.vault_publication_lock.lock();
            timeline = Self::resolve_replica_session_timeline(&store, fallback_timeline)?;
            existing_bm = crate::replication::metadata::read(&store, &pending_key)?
                .filter(|b| !b.is_empty())
                .and_then(|b| StageRelayBookmark::decode(&b));
        }
        let _publication = publication;
        let next_bm = match existing_bm {
            Some(prev)
                if prev.timeline == timeline.0
                    && prev.stage_end_offset == wave_start_offset
                    && wave_first_lsn > prev.end_lsn =>
            {
                StageRelayBookmark {
                    timeline: timeline.0,
                    start_lsn: prev.start_lsn,
                    end_lsn: wave_last_lsn,
                    stage_start_offset: prev.stage_start_offset,
                    stage_end_offset: wave_end_offset,
                    record_count: prev.record_count.saturating_add(wave_record_count),
                }
            }
            _ => StageRelayBookmark {
                timeline: timeline.0,
                start_lsn: wave_first_lsn,
                end_lsn: wave_last_lsn,
                stage_start_offset: wave_start_offset,
                stage_end_offset: wave_end_offset,
                record_count: wave_record_count,
            },
        };
        let encoded = next_bm.encode().to_vec();
        let metadata = [(pending_key.as_str(), reddb_types::Value::Blob(encoded))];
        super::replica_replay::maybe_crash_replica_loop(
            super::replica_replay::REPLICA_LOOP_BEFORE_PROGRESS_COMMIT,
            wave_last_lsn,
        );
        let seal_ready = force_seal || next_bm.is_seal_ready();
        if seal_ready {
            store.publish_replica_control_values_with_wal(&metadata, cursor, replay_wal)?;
            Ok(RelayDeferral::SealReady)
        } else {
            store.publish_stage_backed_replica_control_values_with_wal(
                &metadata, cursor, replay_wal,
            )?;
            Ok(RelayDeferral::Buffered)
        }
    }
    fn pending_replica_relay(&self, replica_id: &str) -> RedDBResult<Option<PendingReplicaRelay>> {
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let Some(bytes) =
            crate::replication::metadata::read(&store, &replica_relay_wal_key(replica_id))?
        else {
            return Ok(None);
        };
        if bytes.is_empty() || StageRelayBookmark::decode(&bytes).is_some() {
            return Ok(None);
        }
        let plan = self
            .primary_replica_file_plan_result()?
            .ok_or_else(|| RedDBError::internal("WAL-backed relay requires a file plan"))?;
        let segment =
            reddb_file::ReplicaRelayLogSegment::decode(&bytes).map_err(RedDBError::internal)?;
        let manifest = self.current_replica_relay_manifest(replica_id, plan.timeline)?;
        if segment.timeline == manifest.timeline
            && !segment.records.is_empty()
            && segment.end_lsn < manifest.applied_lsn
            && manifest
                .segments
                .first()
                .is_some_and(|first| segment.end_lsn < first.start_lsn)
        {
            return Ok(None);
        }
        let path = manifest
            .segments
            .iter()
            .find(|entry| {
                entry.start_lsn == segment.start_lsn
                    && entry.end_lsn == segment.end_lsn
                    && entry.checksum == crc32fast::hash(&bytes)
            })
            .filter(|_| segment.timeline == manifest.timeline && !segment.records.is_empty())
            .ok_or_else(|| RedDBError::internal("WAL-backed relay does not match its manifest"))?
            .relative_path
            .clone();
        Ok(Some(PendingReplicaRelay {
            path: plan.relay_dir(replica_id).join(path),
            bytes,
            segment,
        }))
    }
    pub fn primary_replica_file_plan(&self) -> Option<reddb_file::PrimaryReplicaFilePlan> {
        self.primary_replica_file_plan_result().ok().flatten()
    }
    fn primary_replica_root(&self) -> Option<std::path::PathBuf> {
        let db = self.db();
        let data_path = db.options().data_path.as_ref()?;
        Some(PrimaryReplication::primary_replica_root_for(data_path))
    }
    pub fn primary_replica_file_plan_result(
        &self,
    ) -> RedDBResult<Option<reddb_file::PrimaryReplicaFilePlan>> {
        let Some(root) = self.primary_replica_root() else {
            return Ok(None);
        };
        let timeline = self.primary_replica_current_timeline(&root)?;
        Ok(Some(reddb_file::PrimaryReplicaFilePlan::new(
            root, timeline,
        )))
    }
    fn primary_replica_current_timeline(
        &self,
        root: &std::path::Path,
    ) -> RedDBResult<reddb_file::TimelineId> {
        let path = reddb_file::PrimaryReplicaFilePlan::new(root, reddb_file::TimelineId::initial())
            .timeline_history_path();
        crate::replication::metadata::timeline(&self.inner.db.snapshot().store(), &path)
            .map(|history| {
                history
                    .current()
                    .unwrap_or_else(reddb_file::TimelineId::initial)
            })
            .map_err(RedDBError::internal)
    }
    pub fn create_primary_replica_basebackup(
        &self,
        chunk_bytes: usize,
    ) -> RedDBResult<Option<reddb_file::PrimaryReplicaBaseBackupManifest>> {
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(None);
        };
        if let Some(repl) = self.primary_replication() {
            repl.sync_durable_projections()
                .map_err(RedDBError::internal)?;
        }
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        self.flush()?;
        let checkpoint_lsn = self
            .primary_logical_head_lsn()
            .max(self.replication_commit_lsn());
        let backup = reddb_file::BaseBackupPlan::new(plan.timeline, 0, checkpoint_lsn);
        let path = plan.basebackup_path(&backup);
        if self.primary_replication().is_some() && path.try_exists()? {
            let manifest = reddb_file::PrimaryReplicaBaseBackupManifest::read_from_path(&path)
                .map_err(RedDBError::internal)?;
            crate::bail_if!(
                (
                    manifest.timeline,
                    manifest.start_lsn,
                    manifest.checkpoint_lsn,
                ) != (backup.timeline, backup.start_lsn, backup.checkpoint_lsn),
                RedDBError::internal("basebackup manifest frontier mismatch")
            );
            manifest
                .verify_snapshot_parts(plan.basebackup_dir())
                .map_err(RedDBError::internal)?;
            return Ok(Some(manifest));
        }
        if store.is_paged() && self.primary_replication().is_some() {
            use crate::replication::metadata::{read, write, SOURCE_CODEC};
            let codec = store.format_version().to_le_bytes();
            if read(&store, SOURCE_CODEC)?.as_deref() != Some(codec.as_slice()) {
                write(&store, SOURCE_CODEC, &codec)?;
            }
        }
        let snapshot = store.basebackup_dump_bytes()?;
        let manifest = plan
            .write_basebackup_snapshot_parts(backup, &snapshot, chunk_bytes)
            .map_err(RedDBError::internal)?;
        manifest.write_to_path(path).map_err(RedDBError::internal)?;
        Ok(Some(manifest))
    }
    pub fn materialize_primary_replica_basebackup_snapshot(
        &self,
        manifest: &reddb_file::PrimaryReplicaBaseBackupManifest,
        parts_root: impl AsRef<std::path::Path>,
        destination: impl AsRef<std::path::Path>,
    ) -> RedDBResult<u64> {
        self.materialize_primary_replica_basebackup_snapshot_for_replica(
            manifest,
            parts_root,
            destination,
            None,
            None,
        )
    }
    pub(crate) fn materialize_primary_replica_basebackup_snapshot_for_replica(
        &self,
        manifest: &reddb_file::PrimaryReplicaBaseBackupManifest,
        parts_root: impl AsRef<std::path::Path>,
        destination: impl AsRef<std::path::Path>,
        replica_id: Option<&str>,
        snapshot_token: Option<&str>,
    ) -> RedDBResult<u64> {
        let snapshot = manifest
            .read_snapshot_parts(parts_root)
            .map_err(RedDBError::internal)?;
        let loaded = crate::storage::unified::UnifiedStore::load_from_bytes_with_config(
            &snapshot,
            UnifiedStoreConfig::default(),
        )
        .map_err(|err| crate::err!(Internal, "validate basebackup snapshot: {err}"))?;
        loaded
            .normalize_red_config_keys()
            .map_err(RedDBError::from)?;
        super::sealed_timeseries::discard_snapshot_archive_addresses(&loaded)?;
        loaded.try_set_config_tree(
            "replication",
            &crate::json!({
                "last_applied_lsn": manifest.checkpoint_lsn,
                "replayed_wal": "",
                "state": "healthy",
                "last_error": "",
            }),
        )?;
        if let Some(replica_id) = replica_id {
            loaded.set_config_tree(
                "replication",
                &crate::json!({
                    "replica_id": replica_id,
                }),
            );
        }
        if let Some(snapshot_token) = snapshot_token {
            loaded.set_config_tree(
                "replication",
                &crate::json!({
                    "rebootstrap_snapshot_token": snapshot_token,
                }),
            );
        }
        let snapshot = loaded.to_binary_dump_bytes()?;
        let destination = destination.as_ref();
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        crate::storage::EmbeddedRdbArtifact::create_with_snapshot(destination, &snapshot)?;
        Ok(manifest.checkpoint_lsn)
    }
    pub fn replica_rebootstrap_staging_root(&self) -> Option<std::path::PathBuf> {
        let db = self.db();
        let data_path = db.options().data_path.as_ref()?;
        Some(reddb_file::layout::rebootstrap_staging_root(data_path))
    }
    pub fn replica_rebootstrap_pending_path(&self) -> Option<std::path::PathBuf> {
        let db = self.db();
        let data_path = db.options().data_path.as_ref()?;
        Some(reddb_file::layout::rebootstrap_pending_path(data_path))
    }
    pub fn primary_replica_slot_catalog(
        &self,
    ) -> RedDBResult<Option<reddb_file::ReplicationSlotCatalog>> {
        if let Some(primary) = self.primary_replication() {
            primary
                .ensure_slot_metadata_durable()
                .map_err(RedDBError::internal)?;
            if primary.has_dirty_slots() {
                primary.flush_dirty_slots();
                primary
                    .ensure_slot_metadata_durable()
                    .map_err(RedDBError::internal)?;
            }
        }
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        if let Some(primary) = self.primary_replication() {
            primary
                .ensure_slot_metadata_durable()
                .map_err(RedDBError::internal)?;
        }
        if let Some(bytes) = crate::replication::metadata::read(
            &self.inner.db.snapshot().store(),
            crate::replication::metadata::SLOTS,
        )
        .map_err(RedDBError::internal)?
        {
            return reddb_file::ReplicationSlotCatalog::decode(&bytes)
                .map(Some)
                .map_err(RedDBError::internal);
        }
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(None);
        };
        match reddb_file::ReplicationSlotCatalog::read_from_path(plan.slots_path()) {
            Ok(catalog) => Ok(Some(catalog)),
            Err(reddb_file::RdbFileError::Io(err))
                if err.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(None)
            }
            Err(err) => Err(RedDBError::Internal(err.to_string())),
        }
    }
    fn primary_replica_fork_lsns(&self) -> RedDBResult<Vec<u64>> {
        let db = self.db();
        let Some(data_path) = db.options().data_path.as_ref() else {
            return Ok(Vec::new());
        };
        db.store()
            .operational_manifest_for_path(data_path)
            .list_forks()
            .map(|forks| forks.into_iter().map(|fork| fork.fork_lsn).collect())
            .map_err(RedDBError::internal)
    }
    pub fn primary_replica_wal_retention_plan(
        &self,
    ) -> RedDBResult<Option<reddb_file::WalRetentionPlan>> {
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(None);
        };
        let Some(catalog) = self.primary_replica_slot_catalog()? else {
            return Ok(None);
        };
        let current_lsn = self
            .primary_logical_head_lsn()
            .max(self.replication_commit_lsn());
        let fork_lsns = self.primary_replica_fork_lsns()?;
        Ok(Some(
            plan.plan_wal_retention_with_fork_lsns(&catalog, &fork_lsns, current_lsn)
                .map_err(RedDBError::internal)?,
        ))
    }
    pub fn primary_replica_catchup_mode(
        &self,
        available_from_lsn: u64,
        replica_lsn: u64,
    ) -> RedDBResult<Option<reddb_file::ReplicaCatchupMode>> {
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(None);
        };
        let basebackups = plan.list_basebackups().map_err(RedDBError::internal)?;
        Ok(Some(plan.catchup_mode_with_basebackups(
            available_from_lsn,
            replica_lsn,
            &basebackups,
        )))
    }
    pub fn primary_replica_timeline_history_path(&self) -> Option<std::path::PathBuf> {
        let root = self.primary_replica_root()?;
        Some(
            reddb_file::PrimaryReplicaFilePlan::new(root, reddb_file::TimelineId::initial())
                .timeline_history_path(),
        )
    }
    pub fn primary_replica_timeline_history(
        &self,
    ) -> RedDBResult<Option<reddb_file::TimelineHistory>> {
        let Some(path) = self.primary_replica_timeline_history_path() else {
            return Ok(None);
        };
        crate::replication::metadata::timeline(&self.inner.db.snapshot().store(), &path)
            .map(Some)
            .map_err(RedDBError::internal)
    }
    pub fn primary_replica_rejoin_decision(
        &self,
        node_timeline: reddb_file::TimelineId,
        node_flushed_lsn: u64,
        available_from_lsn: u64,
    ) -> RedDBResult<Option<reddb_file::RejoinDecision>> {
        let Some(history) = self.primary_replica_timeline_history()? else {
            return Ok(None);
        };
        Ok(Some(history.rejoin_decision(
            node_timeline,
            node_flushed_lsn,
            available_from_lsn,
        )))
    }
    pub fn persist_primary_replica_rejoin_plan(
        &self,
        node_timeline: reddb_file::TimelineId,
        node_flushed_lsn: u64,
        available_from_lsn: u64,
    ) -> RedDBResult<Option<reddb_file::RejoinDecision>> {
        let Some(decision) = self.primary_replica_rejoin_decision(
            node_timeline,
            node_flushed_lsn,
            available_from_lsn,
        )?
        else {
            return Ok(None);
        };
        let (state, target_timeline, rewind_to_lsn, start_lsn) = match decision {
            reddb_file::RejoinDecision::AlreadyCurrent => {
                ("timeline_current", node_timeline.0, 0, node_flushed_lsn)
            }
            reddb_file::RejoinDecision::FollowNewTimeline {
                target_timeline,
                start_lsn,
            } => ("rejoin_follow_wal", target_timeline.0, 0, start_lsn),
            reddb_file::RejoinDecision::Rewind {
                target_timeline,
                rewind_to_lsn,
            } => (
                "rejoin_rewind_required",
                target_timeline.0,
                rewind_to_lsn,
                0,
            ),
            reddb_file::RejoinDecision::Reclone => ("reclone_required", 0, 0, 0),
        };
        let store = self.inner.db.snapshot().store();
        if decision != reddb_file::RejoinDecision::AlreadyCurrent {
            store.try_set_config_tree("replication", &crate::json!({ "replayed_wal": "" }))?;
        }
        store.try_set_config_tree(
            "replication",
            &crate::json!({
                "state": state,
                "rejoin_node_timeline": node_timeline.0,
                "rejoin_node_flushed_lsn": node_flushed_lsn,
                "rejoin_available_from_lsn": available_from_lsn,
                "rejoin_target_timeline": target_timeline,
                "rejoin_rewind_to_lsn": rewind_to_lsn,
                "rejoin_start_lsn": start_lsn,
                "rejoin_rewind_confirmed_timeline": 0,
                "rejoin_rewind_confirmed_lsn": 0,
            }),
        )?;
        Ok(Some(decision))
    }
    pub fn prune_primary_replica_wal_segments(
        &self,
    ) -> RedDBResult<Option<reddb_file::WalPruneResult>> {
        let current_lsn = self
            .primary_logical_head_lsn()
            .max(self.replication_commit_lsn());
        self.prune_primary_replica_wal_segments_at(current_lsn)
    }
    fn prune_primary_replica_wal_segments_at(
        &self,
        current_lsn: u64,
    ) -> RedDBResult<Option<reddb_file::WalPruneResult>> {
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(None);
        };
        let Some(catalog) = self.primary_replica_slot_catalog()? else {
            return Ok(None);
        };
        let fork_lsns = self.primary_replica_fork_lsns()?;
        let retention = plan
            .plan_wal_retention_with_fork_lsns(&catalog, &fork_lsns, current_lsn)
            .map_err(RedDBError::internal)?;
        if retention.removable_segments.is_empty() {
            return Ok(Some(reddb_file::WalPruneResult {
                oldest_required_lsn: retention.oldest_required_lsn,
                retained_bytes_before_prune: retention.retained_bytes_before_prune,
                retained_bytes_after_prune: retention.retained_bytes_after_prune,
                removed_segments: Vec::new(),
            }));
        }
        if let Some(repl) = self.primary_replication() {
            repl.clear_wal_append_cache();
        }
        Ok(Some(
            plan.prune_wal_segments_with_fork_lsns(&catalog, &fork_lsns, current_lsn)
                .map_err(RedDBError::internal)?,
        ))
    }
    pub fn ack_primary_replica_lsn_and_prune(
        &self,
        replica_id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        apply_errors_total: u64,
        divergence_total: u64,
    ) -> RedDBResult<Option<reddb_file::WalPruneResult>> {
        let Some(repl) = self.primary_replication() else {
            return Ok(None);
        };
        repl.ack_replica_lsn_with_observability(
            replica_id,
            applied_lsn,
            durable_lsn,
            apply_errors_total,
            divergence_total,
        );
        self.refresh_replication_flow_control();
        let current_lsn = self
            .primary_logical_head_lsn()
            .max(self.replication_commit_lsn())
            .max(applied_lsn)
            .max(durable_lsn);
        let result = self.prune_primary_replica_wal_segments_at(current_lsn)?;
        if let Some(due) = repl.begin_due_log_cleanup(current_lsn) {
            self.clean_replication_log(due, current_lsn)?;
        }
        Ok(result)
    }
    pub(crate) fn ack_primary_replica_lsn_from_rpc(
        &self,
        repl: &PrimaryReplication,
        replica_id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        apply_errors_total: u64,
        divergence_total: u64,
    ) {
        repl.ack_replica_lsn_from_rpc(
            replica_id,
            applied_lsn,
            durable_lsn,
            apply_errors_total,
            divergence_total,
        );
        self.refresh_replication_flow_control();
        let current_lsn = self
            .primary_logical_head_lsn()
            .max(self.replication_commit_lsn())
            .max(applied_lsn)
            .max(durable_lsn);
        if let Some(due) = repl.begin_due_log_cleanup(current_lsn) {
            let runtime = self.clone();
            tokio::task::spawn_blocking(move || {
                if let Err(error) = runtime.clean_replication_log(due, current_lsn) {
                    tracing::warn!(%error, "failed to clean up the replication log");
                }
            });
        }
    }
    pub(crate) fn prune_archived_replication_log(&self, archived_lsn: u64) -> RedDBResult<()> {
        let Some(repl) = self.primary_replication() else {
            return Ok(());
        };
        let forks = self.primary_replica_fork_lsns()?;
        let released = forks.into_iter().fold(archived_lsn, u64::min);
        repl.prune_archived_wal_through(released)
            .map_err(RedDBError::internal)?;
        Ok(())
    }
    pub(crate) fn clean_replication_log(
        &self,
        due: crate::replication::primary::DueLogCleanup,
        current_lsn: u64,
    ) -> RedDBResult<()> {
        let Some(repl) = self.primary_replication() else {
            return Ok(());
        };
        if due.segments {
            self.prune_primary_replica_wal_segments_at(current_lsn)?;
        }
        if due.spool {
            let mut held_lsns = self.primary_replica_fork_lsns()?;
            let archived_lsn = self.config_u64("timeline.last_archived_lsn", 0);
            if archived_lsn > 0 && self.db().remote_backend.is_some() {
                held_lsns.push(archived_lsn);
            }
            if let Err(error) = repl.maybe_prune_logical_wal_spool(&held_lsns) {
                tracing::warn!(%error, "failed to prune logical WAL spool after replica ACK");
            }
        }
        Ok(())
    }
    pub fn record_failover_timeline_promotion(
        &self,
        replica_id: &str,
        applied_lsn: u64,
    ) -> RedDBResult<reddb_file::TimelineHistory> {
        let _relay = self.inner.replica_relay_materialization.lock();
        let recovered_lsn = self.recover_replica_stage_wal(replica_id)?;
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        self.validate_replica_relay_history(replica_id)?;
        self.record_verified_failover_timeline_promotion(replica_id, applied_lsn.max(recovered_lsn))
    }
    pub(crate) fn record_verified_failover_timeline_promotion(
        &self,
        replica_id: &str,
        applied_lsn: u64,
    ) -> RedDBResult<reddb_file::TimelineHistory> {
        let _relay = self.inner.replica_relay_materialization.lock();
        let _ = self.seal_stage_backed_replica_relay_locked(replica_id)?;
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        if let Some(pending) = self.pending_replica_relay(replica_id)? {
            pending.materialize()?;
        }
        let Some(history) = self.primary_replica_timeline_history()? else {
            return Ok(reddb_file::TimelineHistory::new(
                crate::utils::now_unix_millis(),
            ));
        };
        let now_ms = crate::utils::now_unix_millis();
        let parent = history
            .current()
            .unwrap_or_else(reddb_file::TimelineId::initial);
        let candidate = reddb_file::PromotionCandidate {
            replica_id: replica_id.to_string(),
            timeline: parent,
            received_lsn: applied_lsn,
            flushed_lsn: applied_lsn,
            applied_lsn,
        };
        let promoted = history
            .promotion_history(&candidate, parent.next(), now_ms)
            .map_err(RedDBError::internal)?;
        if let Some(mut catalog) = self.primary_replica_slot_catalog()? {
            crate::bail_if!(
                !history
                    .entries
                    .iter()
                    .any(|entry| entry.timeline == catalog.timeline),
                Internal,
                "slot catalog timeline {} is outside the promotion history",
                catalog.timeline.0
            );
            let previous_count = catalog.slots.len();
            catalog.slots.retain(|slot| slot.replica_id != replica_id);
            if catalog.slots.len() != previous_count {
                crate::replication::metadata::write(
                    &store,
                    crate::replication::metadata::SLOTS,
                    &catalog.encode().map_err(RedDBError::internal)?,
                )
                .map_err(RedDBError::internal)?;
            }
        }
        crate::replication::metadata::write(
            &self.inner.db.snapshot().store(),
            crate::replication::metadata::TIMELINE,
            &promoted.encode(),
        )
        .map_err(RedDBError::internal)?;
        if let Some(path) = self.primary_replica_timeline_history_path() {
            crate::replication::metadata::retire_legacy(&path).map_err(RedDBError::internal)?;
        }
        Ok(promoted)
    }
    pub fn record_replica_relay_batch<T: AsRef<[u8]>>(
        &self,
        replica_id: &str,
        records: &[(u64, T)],
        applied_lsn: u64,
    ) -> RedDBResult<()> {
        self.record_replica_relay_batch_with_cursor(
            replica_id,
            records,
            applied_lsn,
            None,
            DeferredStoreWalActions::default(),
            false,
        )
        .map(|_| ())
    }
    pub(crate) fn record_replica_relay_batch_with_cursor<T: AsRef<[u8]>>(
        &self,
        replica_id: &str,
        records: &[(u64, T)],
        applied_lsn: u64,
        cursor: Option<&crate::serde_json::Value>,
        replay_wal: crate::storage::unified::DeferredStoreWalActions,
        defer_segment: bool,
    ) -> RedDBResult<RelayDeferral> {
        assert!(cursor.is_some() || replay_wal.is_empty());
        let defer_segment = defer_segment && !replay_wal.is_empty();
        let _ = self.seal_stage_backed_replica_relay(replica_id)?;
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            if let Some(cursor) = cursor {
                store.publish_replica_control_with_wal(&[], cursor, replay_wal)?;
            }
            return Ok(RelayDeferral::Synced);
        };
        let path = plan.relay_manifest_path(replica_id);
        let Some((first_lsn, _)) = records.first() else {
            assert!(replay_wal.is_empty());
            return Ok(RelayDeferral::Synced);
        };
        let end_lsn = records
            .iter()
            .map(|(lsn, _)| *lsn)
            .max()
            .unwrap_or(*first_lsn);
        let mut manifest = self.current_replica_relay_manifest(replica_id, plan.timeline)?;
        let mut pending: Option<reddb_types::Value> = None;
        let mut deferral = RelayDeferral::Synced;
        if end_lsn > manifest.flushed_lsn {
            let new_records = records
                .iter()
                .filter(|(lsn, _)| *lsn > manifest.flushed_lsn)
                .map(|(lsn, payload)| {
                    reddb_file::ReplicaRelayLogRecord::new(*lsn, payload.as_ref().to_vec())
                })
                .collect::<Vec<_>>();
            let force_seal = super::replica_replay::replica_loop_has_relay_crash_injection();
            if defer_segment {
                let prev_pending = self.pending_replica_relay(replica_id)?;
                let mut coalesced = false;
                if let Some(prev) = prev_pending {
                    let prev_checksum = crc32fast::hash(&prev.bytes);
                    let matches_tail = manifest.segments.last().is_some_and(|last| {
                        last.start_lsn == prev.segment.start_lsn
                            && last.end_lsn == prev.segment.end_lsn
                            && last.checksum == prev_checksum
                    });
                    let combined_records_len =
                        prev.segment.records.len().saturating_add(new_records.len());
                    let new_bytes_est: usize = new_records
                        .iter()
                        .map(|r| r.payload.len().saturating_add(12))
                        .sum();
                    if !force_seal
                        && matches_tail
                        && !prev.path.exists()
                        && combined_records_len <= COALESCED_RELAY_MAX_RECORDS
                        && prev.bytes.len().saturating_add(new_bytes_est)
                            <= COALESCED_RELAY_MAX_BYTES
                    {
                        let mut merged_records = prev.segment.records;
                        merged_records.extend(new_records.iter().cloned());
                        let merged = reddb_file::ReplicaRelayLogSegment::from_records(
                            plan.timeline,
                            merged_records,
                        )
                        .map_err(RedDBError::internal)?;
                        let bytes = merged.encode().map_err(RedDBError::internal)?;
                        let checksum = crc32fast::hash(&bytes);
                        let rel = reddb_file::layout::relay_segment_relative_path(
                            merged.start_lsn,
                            merged.end_lsn,
                        );
                        let updated_ref = reddb_file::RelayLogSegmentRef::new(
                            rel,
                            merged.start_lsn,
                            merged.end_lsn,
                            checksum,
                        )
                        .map_err(RedDBError::internal)?;
                        if let Some(last) = manifest.segments.last_mut() {
                            *last = updated_ref;
                        }
                        manifest.received_lsn = manifest.received_lsn.max(merged.end_lsn);
                        manifest.flushed_lsn = manifest.flushed_lsn.max(merged.end_lsn);
                        let ready = merged.records.len() >= COALESCED_RELAY_MAX_RECORDS
                            || bytes.len() >= COALESCED_RELAY_MAX_BYTES;
                        pending = Some(reddb_types::Value::Blob(bytes));
                        deferral = if ready {
                            RelayDeferral::SealReady
                        } else {
                            RelayDeferral::Buffered
                        };
                        coalesced = true;
                    } else if matches_tail {
                        prev.materialize()?;
                    }
                }
                if !coalesced {
                    let segment = reddb_file::ReplicaRelayLogSegment::from_records(
                        plan.timeline,
                        new_records,
                    )
                    .map_err(RedDBError::internal)?;
                    let start_lsn = segment.start_lsn;
                    let end_lsn = segment.end_lsn;
                    let relative_path =
                        reddb_file::layout::relay_segment_relative_path(start_lsn, end_lsn);
                    let bytes = segment.encode().map_err(RedDBError::internal)?;
                    let checksum = crc32fast::hash(&bytes);
                    let ready = force_seal
                        || segment.records.len() >= COALESCED_RELAY_MAX_RECORDS
                        || bytes.len() >= COALESCED_RELAY_MAX_BYTES;
                    pending = Some(reddb_types::Value::Blob(bytes));
                    let segment_ref = reddb_file::RelayLogSegmentRef::new(
                        relative_path,
                        start_lsn,
                        end_lsn,
                        checksum,
                    )
                    .map_err(RedDBError::internal)?;
                    manifest
                        .push_segment(segment_ref)
                        .map_err(RedDBError::internal)?;
                    deferral = if ready {
                        RelayDeferral::SealReady
                    } else {
                        RelayDeferral::Buffered
                    };
                }
            } else {
                if let Some(prev) = self.pending_replica_relay(replica_id)? {
                    prev.materialize()?;
                }
                let segment =
                    reddb_file::ReplicaRelayLogSegment::from_records(plan.timeline, new_records)
                        .map_err(RedDBError::internal)?;
                let start_lsn = segment.start_lsn;
                let end_lsn = segment.end_lsn;
                let relative_path =
                    reddb_file::layout::relay_segment_relative_path(start_lsn, end_lsn);
                let checksum = segment
                    .write_verified_to_path(&plan.relay_dir(replica_id).join(&relative_path))
                    .map_err(RedDBError::internal)?;
                let segment_ref = reddb_file::RelayLogSegmentRef::new(
                    relative_path,
                    start_lsn,
                    end_lsn,
                    checksum,
                )
                .map_err(RedDBError::internal)?;
                manifest
                    .push_segment(segment_ref)
                    .map_err(RedDBError::internal)?;
            }
        }
        manifest
            .mark_applied(applied_lsn.min(manifest.flushed_lsn))
            .map_err(RedDBError::internal)?;
        let max_segments = replica_relay_max_segments();
        let relay_dir = plan.relay_dir(replica_id);
        let mut pruned_segment_paths = Vec::new();
        while manifest.segments.len() > max_segments
            && manifest
                .segments
                .first()
                .is_some_and(|seg| seg.end_lsn < manifest.applied_lsn)
        {
            let removed = manifest.segments.remove(0);
            pruned_segment_paths.push(relay_dir.join(removed.relative_path));
        }
        let bytes = manifest.encode().map_err(RedDBError::internal)?;
        let key = format!("replication.relay.{}", hex::encode(replica_id));
        if let Some(cursor) = cursor {
            super::replica_replay::maybe_crash_replica_loop(
                super::replica_replay::REPLICA_LOOP_BEFORE_PROGRESS_COMMIT,
                applied_lsn,
            );
            let pending_key = replica_relay_wal_key(replica_id);
            let mut metadata = Vec::with_capacity(if pending.is_some() { 2 } else { 1 });
            metadata.push((key.as_str(), reddb_types::Value::Blob(bytes)));
            if let Some(value) = pending {
                metadata.push((pending_key.as_str(), value));
            }
            store.publish_replica_control_values_with_wal(&metadata, cursor, replay_wal)?;
            remove_pruned_relay_segments(&pruned_segment_paths);
            if let Err(error) = crate::replication::metadata::retire_legacy(&path) {
                tracing::warn!(%error, "failed to retire legacy replica relay manifest");
            }
            return Ok(deferral);
        }
        crate::replication::metadata::write(&store, &key, &bytes).map_err(RedDBError::internal)?;
        remove_pruned_relay_segments(&pruned_segment_paths);
        crate::replication::metadata::retire_legacy(&path).map_err(RedDBError::internal)?;
        Ok(RelayDeferral::Synced)
    }
}

#[cfg(test)]
#[test]
fn pending_replica_relay_distinguishes_pruned_and_missing_segments() {
    let dir = tempfile::tempdir().unwrap();
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("relay.rdb"))).unwrap();
    let replica = "replica-pending";
    let plan = runtime.primary_replica_file_plan().unwrap();
    runtime
        .record_replica_relay_batch(replica, &[(2, b"retained".to_vec())], 2)
        .unwrap();
    let store = runtime.db().store();
    let set_pending = |lsn, data: &[u8]| {
        let segment = reddb_file::ReplicaRelayLogSegment::from_records(
            plan.timeline,
            vec![reddb_file::ReplicaRelayLogRecord::new(lsn, data)],
        )
        .unwrap();
        crate::replication::metadata::write(
            &store,
            &replica_relay_wal_key(replica),
            &segment.encode().unwrap(),
        )
        .unwrap();
    };
    set_pending(1, b"retired");
    runtime.validate_replica_relay_history(replica).unwrap();
    assert!(!plan
        .relay_dir(replica)
        .join(reddb_file::layout::relay_segment_relative_path(1, 1))
        .exists());
    set_pending(2, b"wrong bytes");
    assert!(runtime.validate_replica_relay_history(replica).is_err());
    set_pending(3, b"not published");
    assert!(runtime.validate_replica_relay_history(replica).is_err());
    set_pending(2, b"retained");
    let path = plan
        .relay_dir(replica)
        .join(reddb_file::layout::relay_segment_relative_path(2, 2));
    std::fs::remove_file(&path).unwrap();
    runtime.validate_replica_relay_history(replica).unwrap();
    assert!(path.is_file());
}

#[cfg(test)]
#[test]
fn coalesced_wal_backed_relay_batches_and_recovers_via_validate_history() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(
        dir.path().join("coalesced_relay.rdb"),
    ))
    .unwrap();
    let replica = "replica-coalesced";
    let plan = runtime.primary_replica_file_plan().unwrap();
    let dummy_action = || {
        let mut actions = DeferredStoreWalActions::default();
        let row = UnifiedEntity::table_row(
            EntityId::new(1),
            "test_coalesced",
            1,
            vec![Value::Integer(1)],
        );
        actions.push(StoreWalAction::upsert_entity(
            "test_coalesced",
            &row,
            None,
            runtime.db().store().format_version(),
        ));
        actions
    };
    let cursor1 = crate::json!({ "last_applied_lsn": 2 });
    let d1 = runtime
        .record_replica_relay_batch_with_cursor(
            replica,
            &[(1, b"r1".as_slice()), (2, b"r2".as_slice())],
            2,
            Some(&cursor1),
            dummy_action(),
            true,
        )
        .expect("");
    assert_eq!(d1, RelayDeferral::Buffered);
    let cursor2 = crate::json!({ "last_applied_lsn": 4 });
    let d2 = runtime
        .record_replica_relay_batch_with_cursor(
            replica,
            &[(3, b"r3".as_slice()), (4, b"r4".as_slice())],
            4,
            Some(&cursor2),
            dummy_action(),
            true,
        )
        .expect("");
    assert_eq!(d2, RelayDeferral::Buffered);
    let manifest = runtime
        .replica_relay_manifest(replica)
        .expect("")
        .expect("");
    assert_eq!(manifest.segments.len(), 1);
    assert_eq!(manifest.segments[0].start_lsn, 1);
    assert_eq!(manifest.segments[0].end_lsn, 4);
    let seg_path = plan
        .relay_dir(replica)
        .join(&manifest.segments[0].relative_path);
    assert!(!seg_path.exists());
    runtime.validate_replica_relay_history(replica).expect("");
    assert!(seg_path.is_file());
    let decoded = reddb_file::ReplicaRelayLogSegment::read_from_path(&seg_path).expect("");
    assert_eq!(decoded.records.len(), 4);
    assert_eq!(decoded.start_lsn, 1);
    assert_eq!(decoded.end_lsn, 4);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::ReplicationConfig;
    use crate::storage::StorageDeployPreset;
    use crate::RedDBOptions;
    use std::time::Duration;
    #[test]
    fn basebackup_preserves_existing_v11_primary_across_reopen() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("primary.rdb");
        let store = UnifiedStore::open(&path).expect("");
        let row = UnifiedEntity::table_row(EntityId::new(1), "items", 1, vec![Value::Integer(7)]);
        let id = store.insert_auto("items", row).expect("");
        store.persist().expect("");
        let legacy = reddb_file::STORE_VERSION_V11;
        assert_eq!(store.format_version(), legacy);
        drop(store);
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("")
            .with_replication(ReplicationConfig::primary());
        let primary = RedDBRuntime::with_options(options.clone()).expect("");
        assert_eq!(primary.db().store().format_version(), legacy);
        let backup = primary
            .create_primary_replica_basebackup(64 * 1024)
            .expect("")
            .expect("");
        let plan = primary.primary_replica_file_plan().expect("");
        let bytes = backup.read_snapshot_parts(plan.basebackup_dir()).expect("");
        let restored = UnifiedStore::load_from_bytes(&bytes).expect("");
        assert_eq!(restored.format_version(), reddb_file::STORE_VERSION_CURRENT);
        assert!(restored.get("items", id).is_some());
        assert_eq!(primary.db().store().format_version(), legacy);
        primary.checkpoint().expect("");
        drop(primary);
        let reopened = RedDBRuntime::with_options(options).expect("");
        assert_eq!(reopened.db().store().format_version(), legacy);
        assert!(reopened.db().store().get("items", id).is_some());
    }
    #[test]
    fn paged_basebackup_restore_preserves_timeseries_fields() {
        let dir = tempfile::tempdir().unwrap();
        let options = |name: &str| {
            RedDBOptions::persistent(dir.path().join(name))
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
                .unwrap()
        };
        let primary = RedDBRuntime::with_options(
            options("primary.rdb").with_replication(ReplicationConfig::primary()),
        )
        .unwrap();
        primary.exec("CREATE TIMESERIES latency");
        let id = primary
            .insert_timeseries_point(
                "latency",
                vec![
                    ("metric".into(), Value::text("sale_ms")),
                    ("value".into(), Value::Integer(21)),
                    ("region".into(), Value::text("south")),
                ],
                vec![],
            )
            .unwrap();
        let backup = primary
            .create_primary_replica_basebackup(64 * 1024)
            .unwrap()
            .unwrap();
        let plan = primary.primary_replica_file_plan().unwrap();
        primary
            .materialize_primary_replica_basebackup_snapshot(
                &backup,
                plan.basebackup_dir(),
                dir.path().join("restored.rdb"),
            )
            .unwrap();
        let restored = RedDBRuntime::with_options(
            options("restored.rdb")
                .with_replication(ReplicationConfig::replica("http://127.0.0.1:1"))
                .with_replica_loop_enabled(false),
        )
        .unwrap();
        let point = restored.db().store().get("latency", id).unwrap();
        let EntityData::TimeSeries(data) = &point.data else {
            panic!("expected a time-series point");
        };
        assert_eq!(data.fields.get("region"), Some(&Value::text("south")));
        assert_eq!(
            restored.db().store().format_version(),
            primary.db().store().format_version()
        );
    }
    fn create_logged_rows(runtime: &RedDBRuntime) {
        let rows: Vec<String> = (0..100)
            .map(|id| format!("({id}, {id}, 'v-{id}', 0)"))
            .collect();
        for sql in [
            "CREATE TABLE logged (id BIGINT PRIMARY KEY, grp BIGINT, val TEXT, n BIGINT)",
            "CREATE INDEX logged_grp ON logged (grp) USING BTREE",
            "CREATE INDEX logged_val ON logged (val) USING HASH",
            &format!(
                "INSERT INTO logged (id, grp, val, n) VALUES {}",
                rows.join(",")
            ),
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        runtime.checkpoint().expect("publish the table");
    }
    fn during_a_logged_update(runtime: &RedDBRuntime, during: impl FnOnce()) {
        use crate::runtime::MutationTestPhase;
        use std::sync::{mpsc, Mutex};
        let wait = Duration::from_secs(60);
        let (logged, is_logged) = mpsc::channel::<Result<(), String>>();
        let (go_on, may_go_on) = mpsc::channel::<()>();
        let may_go_on = Mutex::new(may_go_on);
        let hook_logged = logged.clone();
        let hooks = runtime.index_store_ref();
        hooks.set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == MutationTestPhase::LoggedBeforeCommit {
                let _ = hook_logged.send(Ok(()));
                let _ = may_go_on.lock().expect("receiver").recv_timeout(wait);
            }
        })));
        std::thread::scope(|scope| {
            let writer = scope.spawn(move || {
                let res = runtime.execute_query("UPDATE logged SET n = n + 1 WHERE val = 'v-8'");
                let _ = logged.send(Err(format!(
                    "writer finished without LoggedBeforeCommit: {res:?}"
                )));
                res
            });
            is_logged
                .recv_timeout(wait)
                .expect("the update is logged")
                .expect("update reached LoggedBeforeCommit");
            during();
            go_on.send(()).expect("writer waits");
            let result = writer.join().expect("writer").expect("update");
            assert_eq!((result.engine, result.affected_rows), ("runtime-dml", 1));
        });
        hooks.set_mutation_test_hook(None);
    }
    fn check_logged_rows(runtime: &RedDBRuntime, allowed: &[i64], when: &str) {
        for (condition, rows) in [
            ("", 100),
            ("WHERE id = 8", 1),
            ("WHERE grp = 8", 1),
            ("WHERE val = 'v-8'", 1),
        ] {
            let sql = format!("SELECT id, n FROM logged {condition}");
            let found = runtime.execute_query(&sql).expect(&sql).result.records;
            assert_eq!(found.len(), rows, "{when}: {sql}");
            for row in found {
                let number = |name: &str| match row.get(name) {
                    Some(Value::Integer(n) | Value::BigInt(n)) => *n,
                    other => panic!("{when}: {sql}: {other:?}"),
                };
                let right = if number("id") == 8 { allowed } else { &[0] };
                assert!(right.contains(&number("n")), "{when}: {sql}: {row:?}");
            }
        }
    }
    fn copy_folder(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).expect("folder");
        for entry in std::fs::read_dir(from).expect("list files") {
            let entry = entry.expect("entry");
            let target = to.join(entry.file_name());
            if entry.file_type().expect("file type").is_dir() {
                copy_folder(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).expect("copy");
            }
        }
    }
    #[test]
    fn a_primary_repairs_an_old_index_at_its_start() {
        let dir = tempfile::tempdir().expect("tempdir");
        let open = || {
            let options = RedDBOptions::persistent(dir.path().join("data.rdb"))
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
                .expect("primary/replica profile")
                .with_replication(ReplicationConfig::primary());
            RedDBRuntime::with_options(options).expect("primary")
        };
        let insert = "INSERT INTO t DOCUMENT VALUES ({\"level\":\"a\"})";
        let primary = open();
        for sql in [
            "CREATE DOCUMENT t",
            "CREATE UNIQUE INDEX i ON t (\"LEVEL\") USING HASH",
            insert,
        ] {
            primary.execute_query(sql).expect(sql);
        }
        let head = primary.primary_logical_head_lsn();
        drop(primary);
        let primary = open();
        assert_eq!(
            primary.index_store_ref().list_indices("t")[0].columns,
            ["level"]
        );
        assert!(
            primary.primary_logical_head_lsn() > head,
            "the replicas must get the new definition"
        );
        assert!(primary.execute_query(insert).is_err());
    }
    #[test]
    fn a_checkpoint_saves_a_logged_update_of_a_primary() {
        let dir = tempfile::tempdir().expect("");
        let open = |folder: &std::path::Path| {
            let options = RedDBOptions::persistent(folder.join("data.rdb"))
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
                .expect("")
                .with_replication(ReplicationConfig::primary());
            let mut runtime = RedDBRuntime::with_options(options).expect("");
            runtime.stop_background_tasks_for_test();
            runtime
        };
        let (live, killed) = (dir.path().join("live"), dir.path().join("killed"));
        std::fs::create_dir_all(&live).expect("");
        let primary = open(&live);
        create_logged_rows(&primary);
        during_a_logged_update(&primary, || {
            primary.checkpoint().expect("");
            copy_folder(&live, &killed);
        });
        check_logged_rows(&primary, &[1], "running primary");
        check_logged_rows(&open(&killed), &[1], "primary after a kill");
    }
    #[test]
    fn a_backup_made_during_a_logged_update_has_every_row() {
        use crate::storage::{backend::LocalBackend, wal::PointInTimeRecovery};
        let dir = tempfile::tempdir().expect("");
        let folder = |name: &str| {
            let folder = dir.path().join(name);
            std::fs::create_dir_all(&folder).expect("");
            folder
        };
        let remote = folder("remote");
        let snapshots = format!("{}/", remote.join("snapshots").display());
        let wal = format!("{}/", remote.join("wal").display());
        let options = RedDBOptions::persistent(folder("source").join("data.rdb"))
            .with_group_commit_window_ms(1)
            .with_remote_backend(
                Arc::new(LocalBackend),
                remote.join("head.rdb").to_string_lossy(),
            )
            .with_metadata("red.config.backup.snapshot_prefix", &snapshots)
            .with_metadata("red.config.wal.archive.prefix", &wal)
            .with_metadata(
                "red.config.backup.head_key",
                remote.join("HEAD.json").to_string_lossy(),
            );
        let runtime = RedDBRuntime::with_options(options).expect("");
        create_logged_rows(&runtime);
        let restore_a_backup = |name: &str, allowed: &[i64]| {
            let backup = runtime.trigger_backup().expect("");
            assert!(backup.uploaded);
            let path = folder(name).join("data.rdb");
            PointInTimeRecovery::new(Arc::new(LocalBackend), &snapshots, &wal)
                .restore_to(0, &path)
                .expect("");
            let restored = RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("");
            check_logged_rows(&restored, allowed, name);
        };
        during_a_logged_update(&runtime, || restore_a_backup("during", &[0, 1]));
        restore_a_backup("after", &[1]);
    }
    #[test]
    fn replica_relay_control_records_store_raw_blob_and_read_legacy_hex() {
        let dir = tempfile::tempdir().expect("tempdir");
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("blob_relay.rdb")))
                .expect("open runtime");
        let store = runtime.db().store();
        let legacy_key = "replication.test.legacy_hex";
        let payload = b"legacy-hex-payload-bytes";
        store
            .try_set_storage_metadata(
                legacy_key,
                &crate::serde_json::Value::String(hex::encode(payload)),
            )
            .expect("write legacy hex");
        assert_eq!(
            crate::replication::metadata::read(&store, legacy_key).expect("read legacy"),
            Some(payload.to_vec())
        );
        let blob_key = "replication.test.raw_blob";
        crate::replication::metadata::write(&store, blob_key, payload).expect("write blob");
        assert_eq!(
            store
                .try_get_storage_metadata(blob_key)
                .expect("raw storage value"),
            Some(Value::Blob(payload.to_vec()))
        );
        assert_eq!(
            crate::replication::metadata::read(&store, blob_key).expect("read blob"),
            Some(payload.to_vec())
        );
        let replica = "replica-blob";
        let cursor = crate::json!({ "last_applied_lsn": 1u64 });
        let mut replay_wal = crate::storage::unified::DeferredStoreWalActions::default();
        replay_wal.push(
            crate::storage::unified::store::StoreWalAction::DeleteEntityRecord {
                collection: "dummy".into(),
                entity_id: 999999,
            },
        );
        runtime
            .record_replica_relay_batch_with_cursor(
                replica,
                &[(1, b"row-payload".to_vec())],
                1,
                Some(&cursor),
                replay_wal,
                true,
            )
            .expect("record coalesced blob relay");
        let manifest_key = format!("replication.relay.{}", hex::encode(replica));
        let pending_key = replica_relay_wal_key(replica);
        assert!(
            matches!(
                store
                    .try_get_storage_metadata(&manifest_key)
                    .expect("manifest value"),
                Some(Value::Blob(_))
            ),
            "relay manifest must be stored as Value::Blob"
        );
        assert!(
            matches!(
                store
                    .try_get_storage_metadata(&pending_key)
                    .expect("pending value"),
                Some(Value::Blob(_))
            ),
            "pending relay tail must be stored as Value::Blob"
        );
        assert!(runtime.replica_relay_manifest(replica).unwrap().is_some());
        runtime.validate_replica_relay_history(replica).unwrap();
    }
    #[test]
    fn replica_stage_wal_recovers_torn_tail_and_replays_unapplied_records_on_validate() {
        use std::io::Write;
        let dir = tempfile::tempdir().expect("");
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("");
        primary.exec("CREATE TABLE stage_t (id INTEGER PRIMARY KEY, v TEXT)");
        for i in 1..=4i64 {
            primary.exec(&format!("INSERT INTO stage_t (id, v) VALUES ({i}, 'v{i}')"));
        }
        let repl = primary.primary_replication().expect("");
        repl.sync_durable_projections().expect("");
        let head = primary.primary_logical_head_lsn();
        assert!(head >= 5);
        assert!(repl.durable_projection_lsn() >= head);
        let records = repl.wal_buffer.read_since(0, 64);
        assert_eq!(records.len() as u64, head);
        let replica = RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_path)
                .with_replication(crate::replication::ReplicationConfig::replica(
                    "http://127.0.0.1:1",
                ))
                .with_replica_loop_enabled(false),
        )
        .expect("");
        let replica_id = replica.resolve_replica_id();
        let stage_path = replica.replica_stage_wal_path(&replica_id).expect("");
        {
            let mut stage_wal = ReplicaStageWal::open(&stage_path, 0).expect("");
            let refs: Vec<(u64, u64, &[u8])> = records
                .iter()
                .map(|(lsn, raw)| (*lsn, 1u64, raw.as_slice()))
                .collect();
            let (staged, start_off, end_off) = stage_wal.append_batch_and_sync(&refs).expect("");
            assert_eq!(staged, head);
            assert_eq!(start_off, 0);
            assert!(end_off > 0);
        }
        {
            use std::io::Seek;
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&stage_path)
                .expect("");
            let valid_end = scan_stage_wal_valid_end(&mut f).expect("");
            f.seek(std::io::SeekFrom::Start(valid_end)).expect("");
            f.write_all(b"RRW1\x99\x00\x00\x00\x00\x00\x00\x00truncated-tail")
                .expect("");
        }
        let decoded_staged = read_staged_wal_records_after(&stage_path, 0).expect("");
        assert_eq!(decoded_staged.len(), records.len());
        replica
            .validate_replica_relay_history(&replica_id)
            .expect("");
        assert_eq!(replica.config_u64("replication.last_applied_lsn", 0), head);
        let count_res = replica.exec("SELECT COUNT(*) AS cnt FROM stage_t");
        assert_eq!(
            count_res.result.records[0].get("cnt"),
            Some(&Value::Integer(4))
        );
        assert_eq!(std::fs::metadata(&stage_path).expect("").len(), 0);
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn staged_recovery_commits_only_complete_waves_before_a_gap_and_resumes_on_reopen() {
        use crate::replication::cdc::{change_record_from_entity, ChangeOperation};
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(dir.path().join("replica.rdb"))
                    .with_replication(ReplicationConfig::replica("http://127.0.0.1:1"))
                    .with_replica_loop_enabled(false),
            )
            .unwrap()
        };
        let replica = open();
        let id = replica.resolve_replica_id();
        let path = replica.replica_stage_wal_path(&id).unwrap();
        let version = replica.db().store().format_version();
        let records: Vec<_> = (1..=1_026)
            .map(|lsn| {
                let row = UnifiedEntity::table_row(
                    EntityId::new(100_000 + lsn),
                    "items",
                    lsn,
                    vec![Value::UnsignedInteger(lsn)],
                );
                let change = change_record_from_entity(
                    lsn,
                    lsn,
                    ChangeOperation::Insert,
                    "items",
                    "row",
                    &row,
                    version,
                    None,
                );
                (lsn, change.term, change.encode())
            })
            .collect();
        let frames: Vec<_> = records
            .iter()
            .map(|(lsn, term, raw)| (*lsn, *term, raw.as_slice()))
            .collect();
        let mut with_gap = frames.clone();
        with_gap.remove(1_024);
        let mut wal = ReplicaStageWal::open(&path, 0).unwrap();
        wal.append_batch_and_sync(&with_gap).unwrap();
        drop(wal);
        let error = replica.recover_replica_stage_wal(&id).unwrap_err();
        assert!(error.to_string().contains("LSN gap"), "{error}");
        assert_eq!(replica.config_u64("replication.last_applied_lsn", 0), 1_024);
        let watermark = replica.inner.replica_watermark_signal.current().unwrap();
        assert_eq!((watermark.first_lsn, watermark.last_lsn), (1, 1_024));
        let relay = replica.replica_relay_manifest(&id).unwrap().unwrap();
        assert_eq!((relay.applied_lsn, relay.flushed_lsn), (1_024, 1_024));
        assert_eq!(
            read_staged_wal_records_after(&path, 1_024).unwrap().len(),
            1
        );
        drop(replica);
        let mut wal = ReplicaStageWal::open(&path, 1_024).unwrap();
        wal.truncate_all().unwrap();
        wal.append_batch_and_sync(&frames[1_024..]).unwrap();
        drop(wal);
        let replica = open();
        replica.validate_replica_relay_history(&id).unwrap();
        let watermark = replica.replica_replay_watermark().unwrap().unwrap();
        assert_eq!((watermark.first_lsn, watermark.last_lsn), (1, 1_026));
        let relay = replica.replica_relay_manifest(&id).unwrap().unwrap();
        assert_eq!((relay.applied_lsn, relay.flushed_lsn), (1_026, 1_026));
        assert_eq!(
            replica
                .db()
                .store()
                .get_collection("items")
                .unwrap()
                .count(),
            1_026
        );
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
    }
    #[test]
    fn a_replica_starts_after_a_staged_change_that_removes_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let open = |name: &str, replication| {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(dir.path().join(name))
                    .with_replication(replication)
                    .with_replica_loop_enabled(false),
            )
            .expect(name)
        };
        let primary = open(
            "primary.rdb",
            crate::replication::ReplicationConfig::primary(),
        );
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            primary.primary_logical_head_lsn()
        };
        run("CREATE TABLE items (id INT)");
        let applied = run("INSERT INTO items (id) VALUES (1)");
        let head = run("DELETE FROM items WHERE id = 1");
        let records = primary
            .primary_replication()
            .expect("primary replication")
            .wal_buffer
            .read_since(0, 64);
        assert_eq!(records.len() as u64, head);
        let (before, removal) = records.split_at(usize::try_from(applied).expect("records"));
        assert!(!removal.is_empty());
        let start = || {
            open(
                "replica.rdb",
                crate::replication::ReplicationConfig::replica("http://127.0.0.1:1"),
            )
        };
        let replica = start();
        let replica_id = replica.resolve_replica_id();
        let stage_path = replica
            .replica_stage_wal_path(&replica_id)
            .expect("stage wal path");
        replica
            .record_replica_relay_batch_with_cursor(
                &replica_id,
                before,
                applied,
                Some(&crate::json!({ "last_applied_lsn": applied })),
                crate::storage::unified::DeferredStoreWalActions::default(),
                false,
            )
            .expect("record the position");
        let staged: Vec<(u64, u64, &[u8])> = removal
            .iter()
            .map(|(lsn, raw)| (*lsn, 1u64, raw.as_slice()))
            .collect();
        ReplicaStageWal::open(&stage_path, applied)
            .expect("open stage wal")
            .append_batch_and_sync(&staged)
            .expect("stage the removal");
        drop(replica);
        for round in 1..=2 {
            let replica = start();
            assert_eq!(
                replica.config_u64("replication.last_applied_lsn", 0),
                head,
                "start {round}"
            );
            replica
                .validate_replica_relay_history(&replica_id)
                .expect("relay history");
            assert!(read_staged_wal_records_after(&stage_path, 0)
                .expect("read stage wal")
                .is_empty());
        }
    }
    #[test]
    fn stage_backed_rrp1_bookmark_stays_56_bytes_and_recovers_with_later_staged_frames() {
        let dir = tempfile::tempdir().expect("");
        let primary_path = dir.path().join("primary_rrp1.rdb");
        let replica_path = dir.path().join("replica_rrp1.rdb");
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("");
        primary.exec("CREATE TABLE rrp_t (id INTEGER PRIMARY KEY, v TEXT)");
        let ddl_lsn = primary.primary_logical_head_lsn();
        for i in 1..=20i64 {
            primary.exec(&format!(
                "INSERT INTO rrp_t (id, v) VALUES ({i}, 'row-{i}')"
            ));
        }
        let repl = primary.primary_replication().expect("");
        repl.sync_durable_projections().expect("");
        let head = primary.primary_logical_head_lsn();
        let all_records = repl.wal_buffer.read_since(0, 64);
        assert_eq!(all_records.len() as u64, head);
        assert_eq!(head, ddl_lsn + 20);
        let (ddl, dml) = all_records.split_at(usize::try_from(ddl_lsn).expect(""));
        let replica = RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_path)
                .with_replication(crate::replication::ReplicationConfig::replica(
                    "http://127.0.0.1:1",
                ))
                .with_replica_loop_enabled(false),
        )
        .expect("");
        let replica_id = replica.resolve_replica_id();
        let stage_path = replica.replica_stage_wal_path(&replica_id).expect("");
        let plan = replica.primary_replica_file_plan().expect("");
        let applier = crate::replication::logical::LogicalChangeApplier::new(0);
        for (_, raw) in ddl {
            let ddl_change = crate::replication::cdc::ChangeRecord::decode(raw).expect("");
            applier
                .apply_fenced_with_progress(
                    replica.inner.db.snapshot().as_ref(),
                    &ddl_change,
                    crate::replication::logical::ApplyMode::Replica,
                    None,
                    None,
                )
                .expect("");
        }
        let ddl_records: Vec<(u64, &[u8])> = ddl
            .iter()
            .map(|(lsn, raw)| (*lsn, raw.as_slice()))
            .collect();
        let ddl_cursor = crate::json!({ "last_applied_lsn": ddl_lsn });
        replica
            .record_replica_relay_batch_with_cursor(
                &replica_id,
                &ddl_records,
                ddl_lsn,
                Some(&ddl_cursor),
                crate::storage::unified::DeferredStoreWalActions::default(),
                false,
            )
            .expect("");
        let mut stage_wal = ReplicaStageWal::open(&stage_path, ddl_lsn).expect("");
        assert_eq!(
            std::fs::metadata(&stage_path).expect("").len(),
            REPLICA_STAGE_WAL_INITIAL_PREALLOC_BYTES
        );
        let mut prev_end_off = 0u64;
        for wave in dml[..15].chunks(5) {
            let refs: Vec<(u64, u64, &[u8])> = wave
                .iter()
                .map(|(lsn, raw)| (*lsn, 1u64, raw.as_slice()))
                .collect();
            let (staged_lsn, start_off, end_off) =
                stage_wal.append_batch_and_sync(&refs).expect("");
            assert_eq!(start_off, prev_end_off);
            prev_end_off = end_off;
            let wave_first = wave.first().unwrap().0;
            let wave_last = wave.last().unwrap().0;
            assert_eq!(staged_lsn, wave_last);
            let changes: Vec<_> = wave
                .iter()
                .map(|(_, raw)| crate::replication::cdc::ChangeRecord::decode(raw).unwrap())
                .collect();
            let mut publish = |actions: crate::storage::unified::DeferredStoreWalActions| {
                let cursor = crate::json!({ "last_applied_lsn": wave_last });
                let deferral = replica.record_replica_stage_backed_relay_with_cursor(
                    &replica_id,
                    wave_first,
                    wave_last,
                    wave.len() as u64,
                    start_off,
                    end_off,
                    &cursor,
                    actions,
                )?;
                assert_eq!(deferral, RelayDeferral::Buffered);
                Ok(())
            };
            applier
                .apply_replica_batch_with_progress(
                    replica.inner.db.snapshot().as_ref(),
                    &changes,
                    None,
                    Some(
                        &mut publish
                            as &mut crate::replication::logical::ReplicaProgressPublisher<'_>,
                    ),
                )
                .expect("");
            let pending_bytes = crate::replication::metadata::read(
                &replica.inner.db.snapshot().store(),
                &replica_relay_wal_key(&replica_id),
            )
            .expect("")
            .expect("");
            assert_eq!(pending_bytes.len(), STAGE_RELAY_BOOKMARK_LEN);
            let bm = StageRelayBookmark::decode(&pending_bytes).expect("");
            assert_eq!(bm.start_lsn, ddl_lsn + 1);
            assert_eq!(bm.end_lsn, wave_last);
            assert_eq!(bm.stage_start_offset, 0);
            assert_eq!(bm.stage_end_offset, end_off);
        }
        let tail = &dml[15..];
        let tail_refs: Vec<(u64, u64, &[u8])> = tail
            .iter()
            .map(|(lsn, raw)| (*lsn, 1u64, raw.as_slice()))
            .collect();
        let (tail_lsn, _, _) = stage_wal.append_batch_and_sync(&tail_refs).expect("");
        assert_eq!(tail_lsn, head);
        drop(stage_wal);
        replica
            .validate_replica_relay_history(&replica_id)
            .expect("");
        assert_eq!(replica.config_u64("replication.last_applied_lsn", 0), head);
        let count_res = replica.exec("SELECT COUNT(*) AS cnt FROM rrp_t");
        assert_eq!(
            count_res.result.records[0].get("cnt"),
            Some(&Value::Integer(20))
        );
        let manifest = replica
            .replica_relay_manifest(&replica_id)
            .expect("")
            .expect("");
        assert_eq!(manifest.applied_lsn, head);
        assert!(manifest
            .segments
            .iter()
            .any(|s| s.start_lsn == ddl_lsn + 1 && s.end_lsn == ddl_lsn + 15));
        manifest
            .validate_segments(plan.relay_dir(&replica_id))
            .expect("");
    }
    #[test]
    fn strict_replica_wal_only_stage2_control_recovers_rows_and_cursor_on_reopen() {
        let dir = tempfile::tempdir().expect("");
        let primary_path = dir.path().join("primary_strict_s2.rdb");
        let replica_path = dir.path().join("replica_strict_s2.rdb");
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path)
                .with_durability_mode(crate::api::DurabilityMode::Strict)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("");
        primary.exec("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER)");
        let ddl_lsn = primary.primary_logical_head_lsn();
        for i in 1..=16i64 {
            primary.exec(&format!(
                "INSERT INTO orders (id, amount) VALUES ({i}, {})",
                i * 10
            ));
        }
        let repl = primary.primary_replication().expect("");
        repl.sync_durable_projections().expect("");
        let head = primary.primary_logical_head_lsn();
        let all_records = repl.wal_buffer.read_since(0, 64);
        assert_eq!(head, ddl_lsn + 16);
        let (ddl, dml) = all_records.split_at(usize::try_from(ddl_lsn).expect(""));
        let replica_opts = || {
            RedDBOptions::persistent(&replica_path)
                .with_durability_mode(crate::api::DurabilityMode::Strict)
                .with_replication(crate::replication::ReplicationConfig::replica(
                    "http://127.0.0.1:1",
                ))
                .with_replica_loop_enabled(false)
        };
        let replica_id = {
            let replica = RedDBRuntime::with_options(replica_opts()).expect("");
            let replica_id = replica.resolve_replica_id();
            let stage_path = replica.replica_stage_wal_path(&replica_id).expect("");
            let applier = crate::replication::logical::LogicalChangeApplier::new(0);
            for (_, raw) in ddl {
                let ddl_change = crate::replication::cdc::ChangeRecord::decode(raw).expect("");
                applier
                    .apply_fenced_with_progress(
                        replica.inner.db.snapshot().as_ref(),
                        &ddl_change,
                        crate::replication::logical::ApplyMode::Replica,
                        None,
                        None,
                    )
                    .expect("");
            }
            let ddl_refs: Vec<(u64, &[u8])> = ddl.iter().map(|(l, r)| (*l, r.as_slice())).collect();
            let ddl_cursor = crate::json!({ "last_applied_lsn": ddl_lsn });
            replica
                .record_replica_relay_batch_with_cursor(
                    &replica_id,
                    &ddl_refs,
                    ddl_lsn,
                    Some(&ddl_cursor),
                    crate::storage::unified::DeferredStoreWalActions::default(),
                    false,
                )
                .expect("");
            let mut stage_wal = ReplicaStageWal::open(&stage_path, ddl_lsn).expect("");
            for wave in dml.chunks(4) {
                let refs: Vec<(u64, u64, &[u8])> =
                    wave.iter().map(|(l, r)| (*l, 1u64, r.as_slice())).collect();
                let (_, start_off, end_off) = stage_wal.append_batch_and_sync(&refs).expect("");
                let wave_first = wave.first().expect("wave").0;
                let wave_last = wave.last().expect("wave").0;
                let changes: Vec<_> = wave
                    .iter()
                    .map(|(_, r)| crate::replication::cdc::ChangeRecord::decode(r).expect(""))
                    .collect();
                let mut publish = |actions: crate::storage::unified::DeferredStoreWalActions| {
                    let cursor = crate::json!({ "last_applied_lsn": wave_last });
                    let deferral = replica.record_replica_stage_backed_relay_with_cursor(
                        &replica_id,
                        wave_first,
                        wave_last,
                        wave.len() as u64,
                        start_off,
                        end_off,
                        &cursor,
                        actions,
                    )?;
                    assert_eq!(deferral, RelayDeferral::Buffered);
                    Ok(())
                };
                applier
                    .apply_replica_batch_with_progress(
                        replica.inner.db.snapshot().as_ref(),
                        &changes,
                        None,
                        Some(
                            &mut publish
                                as &mut crate::replication::logical::ReplicaProgressPublisher<'_>,
                        ),
                    )
                    .expect("");
            }
            drop(stage_wal);
            replica_id
        };
        let reopened = RedDBRuntime::with_options(replica_opts()).expect("");
        assert_eq!(reopened.config_u64("replication.last_applied_lsn", 0), head);
        let res = reopened.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders");
        assert_eq!(res.result.records[0].get("n"), Some(&Value::Integer(16)));
        assert_eq!(res.result.records[0].get("s"), Some(&Value::Integer(1_360)));
        reopened
            .validate_replica_relay_history(&replica_id)
            .expect("");
        let manifest = reopened
            .replica_relay_manifest(&replica_id)
            .expect("")
            .expect("sealed relay manifest after WAL-only strict Stage-2 reopen");
        assert_eq!(manifest.applied_lsn, head);
        assert!(manifest
            .segments
            .iter()
            .any(|s| s.start_lsn == ddl_lsn + 1 && s.end_lsn == head));
        let plan = reopened.primary_replica_file_plan().expect("");
        manifest
            .validate_segments(plan.relay_dir(&replica_id))
            .expect("");
    }
    #[test]
    fn replica_stage_wal_wrap_without_rezeroing_stops_at_lower_lsn_tail() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("wal_stage.bin");
        let mut wal = ReplicaStageWal::open(&path, 0).expect("open stage wal");
        let initial_len = std::fs::metadata(&path).expect("meta").len();
        assert_eq!(initial_len, REPLICA_STAGE_WAL_INITIAL_PREALLOC_BYTES);
        let big = vec![b'A'; 512 * 1024];
        let records_to_wrap = (REPLICA_STAGE_WAL_RESET_THRESHOLD_BYTES / (big.len() as u64)) + 1;
        for lsn in 1..=records_to_wrap {
            let (staged, _, _) = wal
                .append_batch_and_sync(&[(lsn, 1, big.as_slice())])
                .expect("append before wrap");
            assert_eq!(staged, lsn);
        }
        assert!(!wal.rewind_before_write_if_caught_up(records_to_wrap - 1));
        assert!(wal.rewind_before_write_if_caught_up(records_to_wrap));
        assert_eq!(wal.write_offset, 0);
        let small = b"post-wrap-payload";
        let wrapped_lsn = records_to_wrap + 1;
        let (staged, start, end) = wal
            .append_batch_and_sync(&[(wrapped_lsn, 1, small.as_slice())])
            .expect("append after wrap");
        assert_eq!(staged, wrapped_lsn);
        assert_eq!(start, 0);
        assert!(
            end <= reddb_file::WAL_DIRECT_SECTOR_BYTES as u64,
            "expected wrapped end within one sector, got {end}"
        );
        drop(wal);
        let recovered =
            read_staged_wal_records_after(&path, records_to_wrap).expect("recover after wrap");
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].0, wrapped_lsn);
        assert_eq!(recovered[0].1, small);
        let reopened = ReplicaStageWal::open(&path, wrapped_lsn).expect("reopen after wrap");
        assert_eq!(reopened.write_offset, end);
    }
    #[test]
    fn replica_stage_wal_sector_padded_waves_and_stale_pad_rejection() {
        use std::io::Write;
        let dir = tempfile::tempdir().expect("tempdir");
        for align in [
            reddb_file::WAL_DIRECT_MIN_SECTOR_BYTES,
            reddb_file::WAL_DIRECT_SECTOR_BYTES,
        ] {
            let path = dir.path().join(format!("padded_{align}.bin"));
            let mut raw = Vec::new();
            let push_rrw1 = |buf: &mut Vec<u8>, lsn: u64, term: u64, payload: &[u8]| {
                let len = payload.len() as u32;
                let mut hasher = crc32fast::Hasher::new();
                hasher.update(&lsn.to_le_bytes());
                hasher.update(&term.to_le_bytes());
                hasher.update(&len.to_le_bytes());
                hasher.update(payload);
                buf.extend_from_slice(REPLICA_STAGE_WAL_MAGIC);
                buf.extend_from_slice(&lsn.to_le_bytes());
                buf.extend_from_slice(&term.to_le_bytes());
                buf.extend_from_slice(&len.to_le_bytes());
                buf.extend_from_slice(&hasher.finalize().to_le_bytes());
                buf.extend_from_slice(payload);
            };
            let tight_payload = vec![b'x'; align - REPLICA_STAGE_WAL_HEADER_LEN - 8];
            let wave1_start = 0u64;
            push_rrw1(&mut raw, 10, 1, &tight_payload);
            append_stage_wal_sector_pad(&mut raw, 10, align);
            let wave1_end = raw.len() as u64;
            assert_eq!(wave1_end % (align as u64), 0);
            assert_eq!(wave1_end, (align * 2) as u64);
            push_rrw1(&mut raw, 11, 1, b"rec-11");
            let mid_end = raw.len() as u64;
            push_rrw1(&mut raw, 12, 1, b"rec-12");
            append_stage_wal_sector_pad(&mut raw, 12, align);
            let wave2_end = raw.len() as u64;
            assert_eq!(wave2_end % (align as u64), 0);
            let stale_start = raw.len();
            let mut stale = vec![0u8; 4];
            append_stage_wal_sector_pad(&mut stale, 3, align);
            raw.extend_from_slice(&stale[4..]);
            {
                let mut f = std::fs::File::create(&path).expect("create");
                f.write_all(&raw).expect("write");
                f.sync_all().expect("sync");
            }
            let mut f = std::fs::File::open(&path).expect("open");
            assert_eq!(
                scan_stage_wal_valid_end(&mut f).expect("scan"),
                wave2_end,
                "scanner must accept valid RRW0 waves and stop before stale-LSN RRW0"
            );
            let all = read_staged_wal_records_after(&path, 0).expect("read all");
            assert_eq!(all.len(), 3);
            assert_eq!(all[0].0, 10);
            assert_eq!(all[1], (11, b"rec-11".to_vec()));
            assert_eq!(all[2], (12, b"rec-12".to_vec()));
            let ranged =
                read_staged_wal_range(&path, wave1_start, wave2_end, 10, 12).expect("range all");
            assert_eq!(ranged.len(), 3);
            let split1 =
                read_staged_wal_range(&path, wave1_end, mid_end, 11, 11).expect("range split1");
            assert_eq!(split1, vec![(11, b"rec-11".to_vec())]);
            let split2 =
                read_staged_wal_range(&path, mid_end, wave2_end, 12, 12).expect("range split2");
            assert_eq!(split2, vec![(12, b"rec-12".to_vec())]);
            assert!(
                read_staged_wal_range(&path, wave1_start, raw.len() as u64, 10, 12).is_err(),
                "stale RRW0 must fail closed inside bookmark range"
            );
            let mut corrupt = raw[..stale_start].to_vec();
            let pad_crc_offset = REPLICA_STAGE_WAL_HEADER_LEN + tight_payload.len() + 16;
            corrupt[pad_crc_offset] ^= 0xff;
            let corrupt_path = dir.path().join(format!("corrupt_{align}.bin"));
            std::fs::write(&corrupt_path, &corrupt).expect("write corrupt");
            assert!(
                read_staged_wal_range(&corrupt_path, wave1_start, wave2_end, 10, 12).is_err(),
                "corrupt RRW0 CRC must fail closed"
            );
            let mut cf = std::fs::File::open(&corrupt_path).expect("open corrupt");
            assert_eq!(
                scan_stage_wal_valid_end(&mut cf).expect("scan corrupt"),
                (REPLICA_STAGE_WAL_HEADER_LEN + tight_payload.len()) as u64
            );
        }
    }
    #[test]
    fn replica_stage_wal_extends_in_4mib_chunks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("wal_stage_grow.bin");
        let mut wal = ReplicaStageWal::open(&path, 0).expect("open");
        assert_eq!(
            std::fs::metadata(&path).expect("meta").len(),
            REPLICA_STAGE_WAL_INITIAL_PREALLOC_BYTES
        );
        let chunk = vec![b'B'; 1024 * 1024];
        let records_to_grow = (REPLICA_STAGE_WAL_INITIAL_PREALLOC_BYTES / (chunk.len() as u64)) + 1;
        for lsn in 1..=records_to_grow {
            wal.append_batch_and_sync(&[(lsn, 1, chunk.as_slice())])
                .expect("append");
        }
        let grown_len = std::fs::metadata(&path).expect("grown meta").len();
        assert_eq!(
            grown_len,
            REPLICA_STAGE_WAL_INITIAL_PREALLOC_BYTES * 2,
            "growing past initial prealloc must extend in prealloc-sized chunks"
        );
        let recovered = read_staged_wal_records_after(&path, 0).expect("read grown");
        assert_eq!(recovered.len(), records_to_grow as usize);
    }
    #[test]
    fn stage_backed_relay_on_timeline_skips_legacy_probe_and_tracks_store_promotion() {
        let dir = tempfile::tempdir().expect("tempdir");
        let replica_path = dir.path().join("replica.rdb");
        let replica = RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_path)
                .with_replication(crate::replication::ReplicationConfig::replica(
                    "http://127.0.0.1:1",
                ))
                .with_replica_loop_enabled(false),
        )
        .expect("replica runtime");
        let replica_id = replica.resolve_replica_id();
        let (stage_path, initial_timeline) =
            replica.replica_stage_wal_plan(&replica_id).expect("plan");
        assert_eq!(initial_timeline, reddb_file::TimelineId::initial());

        let legacy_timeline_path = replica
            .primary_replica_timeline_history_path()
            .expect("timeline history path");
        std::fs::create_dir_all(legacy_timeline_path.parent().expect("parent")).expect("mkdir");
        std::fs::write(&legacy_timeline_path, b"corrupt-legacy-timeline").expect("write");

        let mut stage_wal = ReplicaStageWal::open(&stage_path, 0).expect("stage wal");
        let (_, start1, end1) = stage_wal
            .append_batch_and_sync(&[(1, 1, b"rec-1".as_slice())])
            .expect("append 1");
        let cursor1 = crate::json!({ "last_applied_lsn": 1 });
        let deferral = replica
            .record_replica_stage_backed_relay_with_cursor_on_timeline(
                &replica_id,
                Some(initial_timeline),
                1,
                1,
                1,
                start1,
                end1,
                &cursor1,
                crate::storage::unified::DeferredStoreWalActions::default(),
            )
            .expect("hot path must not re-probe legacy timeline file");
        assert_eq!(deferral, RelayDeferral::Buffered);
        let store = replica.inner.db.snapshot().store();
        let pending_key = replica_relay_wal_key(&replica_id);
        let bm1 = StageRelayBookmark::decode(
            &crate::replication::metadata::read(&store, &pending_key)
                .expect("read bm1")
                .expect("bm1 present"),
        )
        .expect("decode bm1");
        assert_eq!(bm1.timeline, initial_timeline.0);
        assert_eq!(bm1.end_lsn, 1);

        // Cold paths (metrics/timeline inspection) still observe the corrupt legacy file.
        assert!(replica.primary_replica_timeline_history().is_err());

        // Clear the pending bookmark and write a promoted timeline into red.storage.metadata.
        // The hot path must immediately observe the promoted timeline from in-memory metadata.
        crate::replication::metadata::write(&store, &pending_key, &[]).expect("clear bm");
        let history = reddb_file::TimelineHistory::new(0);
        let promoted_id = initial_timeline.next();
        let candidate = reddb_file::PromotionCandidate {
            replica_id: replica_id.clone(),
            timeline: initial_timeline,
            received_lsn: 1,
            flushed_lsn: 1,
            applied_lsn: 1,
        };
        let promoted = history
            .promotion_history(&candidate, promoted_id, 1)
            .expect("promote");
        crate::replication::metadata::write(
            &store,
            crate::replication::metadata::TIMELINE,
            &promoted.encode(),
        )
        .expect("write timeline");

        let (_, start2, end2) = stage_wal
            .append_batch_and_sync(&[(2, 2, b"rec-2".as_slice())])
            .expect("append 2");
        let cursor2 = crate::json!({ "last_applied_lsn": 2 });
        replica
            .record_replica_stage_backed_relay_with_cursor_on_timeline(
                &replica_id,
                Some(initial_timeline),
                2,
                2,
                1,
                start2,
                end2,
                &cursor2,
                crate::storage::unified::DeferredStoreWalActions::default(),
            )
            .expect("hot path must follow promoted store timeline");
        let bm2 = StageRelayBookmark::decode(
            &crate::replication::metadata::read(&store, &pending_key)
                .expect("read bm2")
                .expect("bm2 present"),
        )
        .expect("decode bm2");
        assert_eq!(bm2.timeline, promoted_id.0);
        assert_eq!(bm2.start_lsn, 2);
        assert_eq!(bm2.end_lsn, 2);
    }
    #[test]
    fn stage_backed_replica_defers_uwal_fsync_until_seal_and_recovers_on_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("primary_stage_defer.rdb");
        let replica_path = dir.path().join("replica_stage_defer.rdb");
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path)
                .with_durability_mode(crate::api::DurabilityMode::Strict)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("primary");
        primary.exec("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER, payload TEXT)");
        let ddl_lsn = primary.primary_logical_head_lsn();
        for i in 1..=24i64 {
            let mut state = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15).max(1);
            let payload: String = (0..7_000)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (b'a' + (state % 26) as u8) as char
                })
                .collect();
            primary.exec(&format!(
                "INSERT INTO orders (id, amount, payload) VALUES ({i}, {}, '{payload}')",
                i * 10
            ));
        }
        let repl = primary.primary_replication().expect("repl");
        repl.sync_durable_projections().expect("sync projections");
        let head = primary.primary_logical_head_lsn();
        let all_records = repl.wal_buffer.read_since(0, 64);
        assert_eq!(head, ddl_lsn + 24);
        let (ddl, dml) = all_records.split_at(usize::try_from(ddl_lsn).expect("ddl_lsn"));
        let replica_opts = || {
            RedDBOptions::persistent(&replica_path)
                .with_storage_profile(crate::storage::StorageProfileSelection {
                    deploy_profile: crate::storage::DeployProfile::Embedded,
                    packaging: crate::storage::StoragePackaging::OperationalDirectory,
                    replica_count: 1,
                    managed_backup: false,
                    wal_retention: false,
                })
                .expect("operational directory profile")
                .with_durability_mode(crate::api::DurabilityMode::Strict)
                .with_group_commit_max_wal_bytes(64 * 1024)
                .with_replication(crate::replication::ReplicationConfig::replica(
                    "http://127.0.0.1:1",
                ))
                .with_replica_loop_enabled(false)
        };
        let replica_id = {
            let replica = RedDBRuntime::with_options(replica_opts()).expect("replica");
            assert!(
                replica.inner.db.snapshot().store().wal_lane_count() > 0,
                "test requires paged StoreCommitCoordinator WAL"
            );
            let replica_id = replica.resolve_replica_id();
            let (stage_path, session_timeline) =
                replica.replica_stage_wal_plan(&replica_id).expect("plan");
            let applier = crate::replication::logical::LogicalChangeApplier::new(0);
            for (_, raw) in ddl {
                let ddl_change = crate::replication::cdc::ChangeRecord::decode(raw).expect("ddl");
                applier
                    .apply_fenced_with_progress(
                        replica.inner.db.snapshot().as_ref(),
                        &ddl_change,
                        crate::replication::logical::ApplyMode::Replica,
                        None,
                        None,
                    )
                    .expect("apply ddl");
            }
            let ddl_refs: Vec<(u64, &[u8])> = ddl.iter().map(|(l, r)| (*l, r.as_slice())).collect();
            let ddl_cursor = crate::json!({ "last_applied_lsn": ddl_lsn });
            replica
                .record_replica_relay_batch_with_cursor(
                    &replica_id,
                    &ddl_refs,
                    ddl_lsn,
                    Some(&ddl_cursor),
                    crate::storage::unified::DeferredStoreWalActions::default(),
                    false,
                )
                .expect("record ddl");
            let mut stage_wal = ReplicaStageWal::open(&stage_path, ddl_lsn).expect("stage wal");
            let store = replica.inner.db.snapshot().store();
            let fsyncs_before_small = store.wal_fsync_count();
            // First 3 waves (12 rows, ~52 KiB < 64 KiB watermark) stay coalesced
            // in lane.queue with zero per-wave -uwal fsyncs.
            for wave in dml[..12].chunks(4) {
                let refs: Vec<(u64, u64, &[u8])> =
                    wave.iter().map(|(l, r)| (*l, 1u64, r.as_slice())).collect();
                let (_, start_off, end_off) =
                    stage_wal.append_batch_and_sync(&refs).expect("stage");
                let wave_first = wave.first().expect("first").0;
                let wave_last = wave.last().expect("last").0;
                let changes: Vec<_> = wave
                    .iter()
                    .map(|(_, r)| crate::replication::cdc::ChangeRecord::decode(r).expect("decode"))
                    .collect();
                let mut publish = |actions: crate::storage::unified::DeferredStoreWalActions| {
                    let cursor = crate::json!({ "last_applied_lsn": wave_last });
                    let deferral = replica
                        .record_replica_stage_backed_relay_with_cursor_on_timeline(
                            &replica_id,
                            Some(session_timeline),
                            wave_first,
                            wave_last,
                            wave.len() as u64,
                            start_off,
                            end_off,
                            &cursor,
                            actions,
                        )?;
                    assert_eq!(deferral, RelayDeferral::Buffered);
                    Ok(())
                };
                applier
                    .apply_replica_batch_with_progress(
                        replica.inner.db.snapshot().as_ref(),
                        &changes,
                        None,
                        Some(
                            &mut publish
                                as &mut crate::replication::logical::ReplicaProgressPublisher<'_>,
                        ),
                    )
                    .expect("apply small wave");
            }
            assert_eq!(
                store.wal_fsync_count(),
                fsyncs_before_small,
                "stage-backed Stage-2 waves below watermark must do zero -uwal fsyncs"
            );
            // Next 2 waves (8 rows, ~35 KiB) cross the 64 KiB watermark and
            // flush+sync inline as a single coalesced v4 WAL wave (1 fsync, not 5).
            for wave in dml[12..20].chunks(4) {
                let refs: Vec<(u64, u64, &[u8])> =
                    wave.iter().map(|(l, r)| (*l, 1u64, r.as_slice())).collect();
                let (_, start_off, end_off) =
                    stage_wal.append_batch_and_sync(&refs).expect("stage");
                let wave_first = wave.first().expect("first").0;
                let wave_last = wave.last().expect("last").0;
                let changes: Vec<_> = wave
                    .iter()
                    .map(|(_, r)| crate::replication::cdc::ChangeRecord::decode(r).expect("decode"))
                    .collect();
                let mut publish = |actions: crate::storage::unified::DeferredStoreWalActions| {
                    let cursor = crate::json!({ "last_applied_lsn": wave_last });
                    let deferral = replica
                        .record_replica_stage_backed_relay_with_cursor_on_timeline(
                            &replica_id,
                            Some(session_timeline),
                            wave_first,
                            wave_last,
                            wave.len() as u64,
                            start_off,
                            end_off,
                            &cursor,
                            actions,
                        )?;
                    assert_eq!(deferral, RelayDeferral::Buffered);
                    Ok(())
                };
                applier
                    .apply_replica_batch_with_progress(
                        replica.inner.db.snapshot().as_ref(),
                        &changes,
                        None,
                        Some(
                            &mut publish
                                as &mut crate::replication::logical::ReplicaProgressPublisher<'_>,
                        ),
                    )
                    .expect("apply watermark wave");
            }
            let fsyncs_after_20 = store.wal_fsync_count();
            assert_eq!(
                fsyncs_after_20 - fsyncs_before_small,
                1,
                "5 waves crossing the 64 KiB watermark must coalesce into 1 synced flush"
            );
            let live_res = replica.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders");
            assert_eq!(
                live_res.result.records[0].get("n"),
                Some(&Value::Integer(20))
            );
            assert_eq!(
                live_res.result.records[0].get("s"),
                Some(&Value::Integer(2_100))
            );
            let sealed = replica
                .seal_stage_backed_replica_relay(&replica_id)
                .expect("seal");
            assert_eq!(sealed, ddl_lsn + 20);
            assert!(
                store.wal_fsync_count() > fsyncs_after_20,
                "sealing must sync remaining coalesced Stage-2 -uwal writes before advancing safe_reset"
            );
            // Apply final 4 rows without explicit seal to verify clean Drop flush + reopen.
            let tail = &dml[20..];
            let tail_refs: Vec<(u64, u64, &[u8])> =
                tail.iter().map(|(l, r)| (*l, 1u64, r.as_slice())).collect();
            let (_, start_off, end_off) =
                stage_wal.append_batch_and_sync(&tail_refs).expect("tail");
            let wave_first = tail.first().expect("first").0;
            let wave_last = tail.last().expect("last").0;
            let changes: Vec<_> = tail
                .iter()
                .map(|(_, r)| crate::replication::cdc::ChangeRecord::decode(r).expect("decode"))
                .collect();
            let fsyncs_before_tail = store.wal_fsync_count();
            let mut publish_tail = |actions: crate::storage::unified::DeferredStoreWalActions| {
                let cursor = crate::json!({ "last_applied_lsn": wave_last });
                let deferral = replica.record_replica_stage_backed_relay_with_cursor_on_timeline(
                    &replica_id,
                    Some(session_timeline),
                    wave_first,
                    wave_last,
                    tail.len() as u64,
                    start_off,
                    end_off,
                    &cursor,
                    actions,
                )?;
                assert_eq!(deferral, RelayDeferral::Buffered);
                Ok(())
            };
            applier
                .apply_replica_batch_with_progress(
                    replica.inner.db.snapshot().as_ref(),
                    &changes,
                    None,
                    Some(
                        &mut publish_tail
                            as &mut crate::replication::logical::ReplicaProgressPublisher<'_>,
                    ),
                )
                .expect("apply tail");
            assert_eq!(store.wal_fsync_count(), fsyncs_before_tail);
            drop(stage_wal);
            replica_id
        };
        let reopened = RedDBRuntime::with_options(replica_opts()).expect("reopen");
        assert_eq!(reopened.config_u64("replication.last_applied_lsn", 0), head);
        let res = reopened.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders");
        assert_eq!(res.result.records[0].get("n"), Some(&Value::Integer(24)));
        assert_eq!(res.result.records[0].get("s"), Some(&Value::Integer(3_000)));
        reopened
            .validate_replica_relay_history(&replica_id)
            .expect("validate relay");
        let manifest = reopened
            .replica_relay_manifest(&replica_id)
            .expect("manifest result")
            .expect("manifest");
        assert_eq!(manifest.applied_lsn, head);
        let plan = reopened.primary_replica_file_plan().expect("plan");
        manifest
            .validate_segments(plan.relay_dir(&replica_id))
            .expect("segments valid");
    }
    #[test]
    fn replica_startup_recovers_stage_wal_synchronously_before_ready() {
        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("primary_sync_boot.rdb");
        let replica_path = dir.path().join("replica_sync_boot.rdb");
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path)
                .with_durability_mode(crate::api::DurabilityMode::Strict)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("primary");
        primary.exec("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER)");
        let ddl_lsn = primary.primary_logical_head_lsn();
        for i in 1..=4i64 {
            primary.exec(&format!(
                "INSERT INTO orders (id, amount) VALUES ({i}, {})",
                i * 100
            ));
        }
        let repl = primary.primary_replication().expect("repl");
        repl.sync_durable_projections().expect("sync projections");
        let head = primary.primary_logical_head_lsn();
        let all_records = repl.wal_buffer.read_since(0, 32);
        let (ddl, dml) = all_records.split_at(usize::try_from(ddl_lsn).expect("ddl_lsn"));
        let make_opts = |loop_enabled: bool| {
            RedDBOptions::persistent(&replica_path)
                .with_storage_profile(crate::storage::StorageProfileSelection {
                    deploy_profile: crate::storage::DeployProfile::Embedded,
                    packaging: crate::storage::StoragePackaging::OperationalDirectory,
                    replica_count: 1,
                    managed_backup: false,
                    wal_retention: false,
                })
                .expect("operational directory profile")
                .with_durability_mode(crate::api::DurabilityMode::Strict)
                .with_replication(crate::replication::ReplicationConfig::replica(
                    "http://127.0.0.1:1",
                ))
                .with_replica_loop_enabled(loop_enabled)
        };
        {
            let replica = RedDBRuntime::with_options(make_opts(false)).expect("replica");
            let replica_id = replica.resolve_replica_id();
            let stage_path = replica.replica_stage_wal_path(&replica_id).expect("stage");
            let applier = crate::replication::logical::LogicalChangeApplier::new(0);
            for (_, raw) in ddl {
                let ddl_change = crate::replication::cdc::ChangeRecord::decode(raw).expect("ddl");
                applier
                    .apply_fenced_with_progress(
                        replica.inner.db.snapshot().as_ref(),
                        &ddl_change,
                        crate::replication::logical::ApplyMode::Replica,
                        None,
                        None,
                    )
                    .expect("apply ddl");
            }
            let ddl_refs: Vec<(u64, &[u8])> = ddl.iter().map(|(l, r)| (*l, r.as_slice())).collect();
            let ddl_cursor = crate::json!({ "last_applied_lsn": ddl_lsn });
            replica
                .record_replica_relay_batch_with_cursor(
                    &replica_id,
                    &ddl_refs,
                    ddl_lsn,
                    Some(&ddl_cursor),
                    crate::storage::unified::DeferredStoreWalActions::default(),
                    false,
                )
                .expect("record ddl");
            // Stage DML records into wal_stage.bin without applying Stage 2
            // (simulating SIGKILL between Stage-1 ACK and Stage-2 -uwal flush).
            let mut stage_wal = ReplicaStageWal::open(&stage_path, ddl_lsn).expect("stage wal");
            let refs: Vec<(u64, u64, &[u8])> =
                dml.iter().map(|(l, r)| (*l, 1u64, r.as_slice())).collect();
            stage_wal.append_batch_and_sync(&refs).expect("stage dml");
            drop(stage_wal);
        }
        // Reopen as live replica: with_options must replay wal_stage.bin synchronously
        // before mark_ready() so the very first query sees all acknowledged rows.
        let reopened = RedDBRuntime::with_options(make_opts(true)).expect("reopen live replica");
        assert_eq!(reopened.config_u64("replication.last_applied_lsn", 0), head);
        let res = reopened.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders");
        assert_eq!(res.result.records[0].get("n"), Some(&Value::Integer(4)));
        assert_eq!(res.result.records[0].get("s"), Some(&Value::Integer(1_000)));
        reopened.stop_replica_loop();
    }
    #[test]
    fn standalone_reopen_of_crashed_replica_recovers_staged_stage_wal_records() {
        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("primary_standalone_reopen.rdb");
        let replica_path = dir.path().join("replica_standalone_reopen.rdb");
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path)
                .with_durability_mode(crate::api::DurabilityMode::Strict)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("primary");
        primary.exec("CREATE KV late");
        let ddl_lsn = primary.primary_logical_head_lsn();
        for delta in [1i64, 2, 4] {
            primary.exec(&format!("KV INCR late.hot BY {delta}"));
        }
        let repl = primary.primary_replication().expect("repl");
        repl.sync_durable_projections().expect("sync projections");
        let head = primary.primary_logical_head_lsn();
        let all_records = repl.wal_buffer.read_since(0, 32);
        let (ddl, dml) = all_records.split_at(usize::try_from(ddl_lsn).expect("ddl_lsn"));
        let op_profile = crate::storage::StorageProfileSelection {
            deploy_profile: crate::storage::DeployProfile::Embedded,
            packaging: crate::storage::StoragePackaging::OperationalDirectory,
            replica_count: 1,
            managed_backup: false,
            wal_retention: false,
        };
        {
            let replica = RedDBRuntime::with_options(
                RedDBOptions::persistent(&replica_path)
                    .with_storage_profile(op_profile)
                    .expect("operational directory profile")
                    .with_durability_mode(crate::api::DurabilityMode::Strict)
                    .with_replication(crate::replication::ReplicationConfig::replica(
                        "http://127.0.0.1:1",
                    ))
                    .with_replica_loop_enabled(false),
            )
            .expect("replica");
            let replica_id = replica.resolve_replica_id();
            let stage_path = replica.replica_stage_wal_path(&replica_id).expect("stage");
            let applier = crate::replication::logical::LogicalChangeApplier::new(0);
            for (_, raw) in ddl {
                let ddl_change = crate::replication::cdc::ChangeRecord::decode(raw).expect("ddl");
                applier
                    .apply_fenced_with_progress(
                        replica.inner.db.snapshot().as_ref(),
                        &ddl_change,
                        crate::replication::logical::ApplyMode::Replica,
                        None,
                        None,
                    )
                    .expect("apply ddl");
            }
            let ddl_refs: Vec<(u64, &[u8])> = ddl.iter().map(|(l, r)| (*l, r.as_slice())).collect();
            let ddl_cursor = crate::json!({ "last_applied_lsn": ddl_lsn });
            replica
                .record_replica_relay_batch_with_cursor(
                    &replica_id,
                    &ddl_refs,
                    ddl_lsn,
                    Some(&ddl_cursor),
                    crate::storage::unified::DeferredStoreWalActions::default(),
                    false,
                )
                .expect("record ddl");
            let mut stage_wal = ReplicaStageWal::open(&stage_path, ddl_lsn).expect("stage wal");
            let refs: Vec<(u64, u64, &[u8])> =
                dml.iter().map(|(l, r)| (*l, 1u64, r.as_slice())).collect();
            stage_wal.append_batch_and_sync(&refs).expect("stage dml");
            drop(stage_wal);
        }
        // Reopen offline in Standalone mode (without ReplicationConfig::replica):
        // with_options must recover wal_stage.bin so no acknowledged Stage-1 state is lost.
        let standalone = RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_path)
                .with_storage_profile(op_profile)
                .expect("operational directory profile")
                .with_durability_mode(crate::api::DurabilityMode::Strict),
        )
        .expect("reopen standalone");
        assert_eq!(
            standalone.config_u64("replication.last_applied_lsn", 0),
            head
        );
        let got = standalone.exec("KV GET late.hot");
        assert_eq!(got.result.records[0].get("value"), Some(&Value::Integer(7)));
        let next = standalone.exec("KV INCR late.hot BY 4");
        assert_eq!(
            next.result.records[0].get("value"),
            Some(&Value::Integer(11))
        );
    }
}
