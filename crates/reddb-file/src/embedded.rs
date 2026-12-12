//! Embedded single-file `.rdb` artifact.
//!
//! This module models the promoted path where one durable database artifact
//! carries its superblock pair, internal manifest, WAL reservation, and current
//! store snapshot inside the `.rdb` file itself.

use crate::vfs::VfsFile;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};

#[cfg(all(
    feature = "full",
    any(not(target_arch = "wasm32"), target_os = "wasi"),
    not(target_os = "espidf")
))]
mod native;
#[cfg(all(
    feature = "full",
    any(not(target_arch = "wasm32"), target_os = "wasi"),
    not(target_os = "espidf")
))]
mod native_lock;

/// WASI has no advisory locking syscall. The browser host holds this lock
/// against the open inode until the pager closes its descriptor.
#[cfg(all(feature = "full", target_os = "wasi"))]
pub fn try_lock_pager_file(file: &std::fs::File, read_only: bool) -> std::io::Result<()> {
    if read_only {
        native_lock::try_lock_shared(file)
    } else {
        native_lock::try_lock_sidecar(file)
    }
}

#[cfg(all(
    feature = "full",
    any(not(target_arch = "wasm32"), target_os = "wasi"),
    not(target_os = "espidf")
))]
pub use native::EmbeddedRdbWriterLock;

mod portable;
pub use portable::EmbeddedRdbFile;

#[cfg(all(
    feature = "full",
    any(not(target_arch = "wasm32"), target_os = "wasi"),
    not(target_os = "espidf")
))]
mod group_commit;
#[cfg(all(
    feature = "full",
    any(not(target_arch = "wasm32"), target_os = "wasi"),
    not(target_os = "espidf")
))]
pub use group_commit::{
    EmbeddedGroupCommitOptions, EmbeddedGroupCommitSession, PendingEmbeddedAppend,
};

pub type RdbFileResult<T> = Result<T, RdbFileError>;

pub const DEFAULT_FORMAT_VERSION: u32 = 1;

#[derive(Debug)]
pub enum RdbFileError {
    ReadLimitExceeded {
        required_bytes: usize,
        limit_bytes: usize,
    },
    InvalidOperation(String),
    Io(std::io::Error),
    /// A named zone of the `.rdb` cannot be trusted, so the store does not
    /// open. ADR 0074 §2 requires the zone be named and §4 requires the
    /// operator be pointed at `red salvage` rather than left with a panic.
    ZoneUnrecoverable {
        zone: &'static str,
        path: PathBuf,
    },
}

impl std::fmt::Display for RdbFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReadLimitExceeded {
                required_bytes,
                limit_bytes,
            } => write!(
                f,
                "native decode needs {required_bytes} bytes over read memory limit {limit_bytes}"
            ),
            Self::InvalidOperation(msg) => write!(f, "INVALID_OPERATION: {msg}"),
            Self::Io(err) => write!(f, "io error: {err}"),
            Self::ZoneUnrecoverable { zone, path } => write!(
                f,
                "{zone} zone of {} failed validation, so the store will not be opened \
                 (opening it could only return data the zone can no longer vouch for). \
                 Run the `SCRUB` statement to classify the fault and `red salvage` to \
                 extract every entity the damage did not touch; `red salvage` never writes \
                 into the damaged file (ADR 0074 §2/§4).",
                path.display()
            ),
        }
    }
}

impl std::error::Error for RdbFileError {}

impl From<std::io::Error> for RdbFileError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

fn invalid(msg: impl Into<String>) -> RdbFileError {
    RdbFileError::InvalidOperation(msg.into())
}

fn crc32(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

fn other_copy_index(copy_index: u8) -> u8 {
    if copy_index == 0 { 1 } else { 0 }
}

pub const EMBEDDED_RDB_SUPERBLOCK_SIZE: u64 = 4096;
pub const EMBEDDED_RDB_SUPERBLOCK_0_OFFSET: u64 = 0;
pub const EMBEDDED_RDB_SUPERBLOCK_1_OFFSET: u64 = EMBEDDED_RDB_SUPERBLOCK_SIZE;

/// The manifest zone is a ping-pong pair, exactly like the superblock zone.
pub const EMBEDDED_RDB_MANIFEST_SLOT_SIZE: u64 = 4096;
pub const EMBEDDED_RDB_MANIFEST_0_OFFSET: u64 = EMBEDDED_RDB_SUPERBLOCK_SIZE * 2;
pub const EMBEDDED_RDB_MANIFEST_1_OFFSET: u64 =
    EMBEDDED_RDB_MANIFEST_0_OFFSET + EMBEDDED_RDB_MANIFEST_SLOT_SIZE;
pub const EMBEDDED_RDB_MANIFEST_ZONE_END: u64 =
    EMBEDDED_RDB_MANIFEST_1_OFFSET + EMBEDDED_RDB_MANIFEST_SLOT_SIZE;

const SUPERBLOCK_MAGIC: &[u8; 8] = b"RDBSBLK1";
const MANIFEST_MAGIC: &[u8; 8] = b"RDBMNFS1";
const SUPERBLOCK_VERSION: u32 = 2;
const MANIFEST_VERSION: u32 = 2;
const LEGACY_SUPERBLOCK_VERSION: u32 = 1;
const LEGACY_MANIFEST_VERSION: u32 = 1;
const CHECKSUM_LEN: usize = 4;
const MANIFEST_REGION_BYTES: u64 = EMBEDDED_RDB_MANIFEST_SLOT_SIZE;
const WAL_REGION_BYTES: u64 = 64 * 1024;
const SNAPSHOT_ALIGNMENT: u64 = 4096;
const SNAPSHOT_MAGIC: &[u8; 4] = b"RDST";
const WAL_FRAME_MAGIC: &[u8; 8] = b"RDBEWAL1";
const WAL_FRAME_VERSION: u16 = 2;
const WAL_FRAME_HEADER_BYTES: usize = 8 + 2 + 2 + 8 + 4 + 4 + 4 + 4;
const LEGACY_WAL_FRAME_HEADER_BYTES: usize = 8 + 4 + 4;
#[cfg(any(not(target_arch = "wasm32"), target_os = "wasi"))]
const CRASH_INJECT_ENV: &str = "REDDB_EMBEDDED_RDB_CRASH_AT";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmbeddedRdbManifest {
    pub version: u32,
    pub wal_region_offset: u64,
    pub wal_region_bytes: u64,
    pub wal_recovery_boundary: u64,
    pub wal_live_bytes: u64,
    pub snapshot_offset: u64,
    pub snapshot_bytes: u64,
    pub snapshot_checksum: u32,
    pub created_at_unix_ms: u128,
    pub checksum: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmbeddedRdbSuperblock {
    pub copy_index: u8,
    pub generation: u64,
    pub format_version: u32,
    pub manifest_offset: u64,
    pub manifest_len: u64,
    pub manifest_checksum: u32,
    pub wal_region_offset: u64,
    pub wal_region_bytes: u64,
    pub wal_recovery_boundary: u64,
    pub wal_live_bytes: u64,
    pub snapshot_offset: u64,
    pub snapshot_bytes: u64,
    pub snapshot_checksum: u32,
    pub checksum: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedRdbOpen {
    pub path: PathBuf,
    pub selected_superblock: EmbeddedRdbSuperblock,
    pub manifest: EmbeddedRdbManifest,
}

#[derive(Debug, Default)]
struct WalScan {
    payloads: Vec<Vec<u8>>,
    next_sequence: u64,
    previous_frame_crc: u32,
    valid_bytes: u64,
}

impl WalScan {
    fn empty() -> Self {
        Self {
            next_sequence: 1,
            ..Self::default()
        }
    }
}

pub struct EmbeddedRdbArtifact;

impl EmbeddedRdbArtifact {
    /// Read the store's roots through an already-open handle.
    fn open_inner_with_file(
        file: &mut impl VfsFile,
        path: &Path,
        validate_snapshot_refs: bool,
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        Self::open_inner_selected(file, path, validate_snapshot_refs).map(|(open, _)| open)
    }

    #[cfg(feature = "full")]
    fn open_inner_with_snapshot(
        file: &mut impl VfsFile,
        path: &Path,
    ) -> RdbFileResult<(EmbeddedRdbOpen, Option<Vec<u8>>)> {
        Self::open_inner_selected(file, path, true)
    }

    fn open_inner_selected(
        file: &mut impl VfsFile,
        path: &Path,
        validate_snapshot_refs: bool,
    ) -> RdbFileResult<(EmbeddedRdbOpen, Option<Vec<u8>>)> {
        let mut superblocks: Vec<EmbeddedRdbSuperblock> = [
            read_superblock_copy(file, 0)?,
            read_superblock_copy(file, 1)?,
        ]
        .into_iter()
        .flatten()
        .collect();
        superblocks.sort_by_key(|sb| std::cmp::Reverse(sb.generation));

        if superblocks.is_empty() {
            return Err(RdbFileError::ZoneUnrecoverable {
                zone: "superblock",
                path: path.to_path_buf(),
            });
        }

        for selected_superblock in superblocks {
            let mut manifest = read_manifest(file, selected_superblock).map_err(|_| {
                RdbFileError::ZoneUnrecoverable {
                    zone: "manifest",
                    path: path.to_path_buf(),
                }
            })?;
            manifest.wal_recovery_boundary = selected_superblock.wal_recovery_boundary;
            manifest.wal_live_bytes = selected_superblock.wal_live_bytes;
            let snapshot = if validate_snapshot_refs {
                let Some(snapshot) = read_valid_snapshot_reference(file, &manifest)? else {
                    continue;
                };
                (manifest.snapshot_bytes != 0).then_some(snapshot)
            } else {
                None
            };
            return Ok((
                EmbeddedRdbOpen {
                    path: path.to_path_buf(),
                    selected_superblock,
                    manifest,
                },
                snapshot,
            ));
        }

        Err(RdbFileError::ZoneUnrecoverable {
            zone: "snapshot",
            path: path.to_path_buf(),
        })
    }

    pub fn wal_payloads_encoded_len(payloads: &[Vec<u8>]) -> RdbFileResult<u64> {
        let mut len = 0u64;
        for payload in payloads {
            let payload_len = u32::try_from(payload.len())
                .map_err(|_| invalid("embedded wal payload too large"))?;
            let frame_len = WAL_FRAME_HEADER_BYTES as u64 + payload_len as u64;
            len = len
                .checked_add(frame_len)
                .ok_or_else(|| invalid("embedded wal encoded length overflow"))?;
        }
        Ok(len)
    }
}

fn read_superblock_copy(
    file: &mut impl VfsFile,
    copy_index: u8,
) -> RdbFileResult<Option<EmbeddedRdbSuperblock>> {
    let offset = superblock_offset(copy_index)?;
    let mut bytes = vec![0u8; EMBEDDED_RDB_SUPERBLOCK_SIZE as usize];
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(&mut bytes)?;
    Ok(decode_superblock(copy_index, &bytes).ok())
}

fn inactive_manifest_offset(superblock: EmbeddedRdbSuperblock) -> RdbFileResult<u64> {
    match superblock.manifest_offset {
        EMBEDDED_RDB_MANIFEST_0_OFFSET => Ok(EMBEDDED_RDB_MANIFEST_1_OFFSET),
        EMBEDDED_RDB_MANIFEST_1_OFFSET => Ok(EMBEDDED_RDB_MANIFEST_0_OFFSET),
        other => Err(invalid(format!(
            "superblock names a manifest offset outside the zone: {other}"
        ))),
    }
}

fn read_manifest(
    file: &mut impl VfsFile,
    superblock: EmbeddedRdbSuperblock,
) -> RdbFileResult<EmbeddedRdbManifest> {
    if superblock.manifest_len < CHECKSUM_LEN as u64
        || superblock.manifest_len > MANIFEST_REGION_BYTES
    {
        return Err(invalid(format!(
            "invalid embedded manifest length {}",
            superblock.manifest_len
        )));
    }
    if !matches!(
        superblock.manifest_offset,
        EMBEDDED_RDB_MANIFEST_0_OFFSET | EMBEDDED_RDB_MANIFEST_1_OFFSET
    ) {
        return Err(invalid(format!(
            "superblock names a manifest offset outside the zone: {}",
            superblock.manifest_offset
        )));
    }
    let mut bytes = vec![0u8; superblock.manifest_len as usize];
    file.seek(SeekFrom::Start(superblock.manifest_offset))?;
    file.read_exact(&mut bytes)?;
    let checksum = trailer_checksum(&bytes);
    if checksum != superblock.manifest_checksum {
        return Err(invalid(format!(
            "embedded manifest checksum mismatch: stored {:#010x}, computed {:#010x}",
            superblock.manifest_checksum, checksum
        )));
    }
    decode_manifest(&bytes)
}

fn read_valid_snapshot_reference(
    file: &mut impl VfsFile,
    manifest: &EmbeddedRdbManifest,
) -> RdbFileResult<Option<Vec<u8>>> {
    if manifest.snapshot_bytes == 0 {
        return Ok(Some(Vec::new()));
    }
    let snapshot_end = manifest
        .snapshot_offset
        .checked_add(manifest.snapshot_bytes)
        .ok_or_else(|| invalid("embedded snapshot end overflow"))?;
    if snapshot_end > file.file_len()? {
        return Ok(None);
    }
    let mut bytes = vec![0u8; manifest.snapshot_bytes as usize];
    file.seek(SeekFrom::Start(manifest.snapshot_offset))?;
    if file.read_exact(&mut bytes).is_err()
        || crc32(&bytes) != manifest.snapshot_checksum
        || (bytes.len() >= SNAPSHOT_MAGIC.len() && &bytes[..SNAPSHOT_MAGIC.len()] != SNAPSHOT_MAGIC)
    {
        return Ok(None);
    }
    Ok(Some(bytes))
}

fn grow_wal_region_bytes(current: u64, min_required: u64) -> RdbFileResult<u64> {
    let mut next = current.max(WAL_REGION_BYTES);
    while next < min_required {
        next = next
            .checked_mul(2)
            .ok_or_else(|| invalid("embedded wal region size overflow"))?;
    }
    Ok(next)
}

/// Lowest aligned offset past the WAL region where `snapshot` overlaps no
/// image either superblock copy still names.
fn next_snapshot_offset(
    file: &mut impl VfsFile,
    open: &EmbeddedRdbOpen,
    wal_region_bytes: u64,
    snapshot: &[u8],
) -> RdbFileResult<u64> {
    let base = open
        .manifest
        .wal_region_offset
        .checked_add(wal_region_bytes)
        .ok_or_else(|| invalid("embedded snapshot offset overflow"))?;
    if open.manifest.snapshot_bytes == 0 && snapshot.is_empty() {
        return Ok(base);
    }

    let mut live = vec![(open.manifest.snapshot_offset, open.manifest.snapshot_bytes)];
    if let Some(other) = read_superblock_copy(file, other_copy_index(open.selected_superblock.copy_index))? {
        live.push((other.snapshot_offset, other.snapshot_bytes));
    }
    let mut live_ranges = Vec::with_capacity(live.len());
    for (offset, bytes) in live {
        if bytes != 0 {
            let end = offset
                .checked_add(bytes)
                .ok_or_else(|| invalid("embedded snapshot end overflow"))?;
            live_ranges.push((offset, end));
        }
    }

    let len = snapshot.len() as u64;
    let mut candidates = vec![align_up(base, SNAPSHOT_ALIGNMENT)?];
    for &(_, end) in &live_ranges {
        candidates.push(align_up(end.max(base), SNAPSHOT_ALIGNMENT)?);
    }
    candidates.sort_unstable();
    for &candidate in &candidates {
        let end = candidate
            .checked_add(len)
            .ok_or_else(|| invalid("embedded snapshot end overflow"))?;
        if live_ranges.iter().all(|&(start, live_end)| end <= start || candidate >= live_end) {
            return Ok(candidate);
        }
    }
    Ok(candidates[candidates.len() - 1])
}

fn align_up(value: u64, alignment: u64) -> RdbFileResult<u64> {
    if alignment == 0 {
        return Ok(value);
    }
    let remainder = value % alignment;
    if remainder == 0 {
        return Ok(value);
    }
    value
        .checked_add(alignment - remainder)
        .ok_or_else(|| invalid("embedded alignment overflow"))
}

fn wal_region_start_checked(open: &EmbeddedRdbOpen) -> RdbFileResult<Option<u64>> {
    let wal_start = open.manifest.wal_region_offset;
    let wal_end = wal_start
        .checked_add(open.manifest.wal_region_bytes)
        .ok_or_else(|| invalid("embedded wal end overflow"))?;
    let append_boundary = open.manifest.wal_recovery_boundary;
    if append_boundary < wal_start || append_boundary > wal_end {
        return Err(invalid(format!("invalid embedded wal boundary {append_boundary}")));
    }
    if open.manifest.wal_live_bytes > open.manifest.wal_region_bytes {
        return Err(invalid(format!(
            "invalid embedded wal live bytes {}",
            open.manifest.wal_live_bytes
        )));
    }
    Ok((open.manifest.wal_live_bytes != 0).then_some(wal_start))
}

fn scan_wal_with_file(
    file: &mut impl VfsFile,
    open: &EmbeddedRdbOpen,
    wal_start: u64,
) -> RdbFileResult<WalScan> {
    scan_wal_with_file_mode(file, open, wal_start, true)
}

fn scan_wal_with_file_mode(
    file: &mut impl VfsFile,
    open: &EmbeddedRdbOpen,
    wal_start: u64,
    collect_payloads: bool,
) -> RdbFileResult<WalScan> {
    let file_len = file.file_len()?;
    if file_len <= wal_start || open.manifest.wal_live_bytes == 0 {
        return Ok(WalScan::empty());
    }
    let bytes = read_circular_wal_bytes(file, open, file_len)?;
    Ok(scan_wal_bytes_mode(&bytes, collect_payloads))
}

fn read_circular_wal_bytes(
    file: &mut impl VfsFile,
    open: &EmbeddedRdbOpen,
    file_len: u64,
) -> RdbFileResult<Vec<u8>> {
    let live_start = wal_live_start_relative(open)?;
    let region_bytes = open.manifest.wal_region_bytes;
    let mut remaining = open
        .manifest
        .wal_live_bytes
        .min(file_len.saturating_sub(open.manifest.wal_region_offset));
    let mut relative = live_start;
    let mut bytes = Vec::with_capacity(remaining as usize);
    while remaining > 0 {
        let contiguous = (region_bytes - relative).min(remaining);
        file.seek(SeekFrom::Start(open.manifest.wal_region_offset + relative))?;
        let start = bytes.len();
        bytes.resize(start + contiguous as usize, 0);
        file.read_exact(&mut bytes[start..])?;
        remaining -= contiguous;
        relative = 0;
    }
    Ok(bytes)
}

fn write_circular_wal_bytes(
    file: &mut impl VfsFile,
    open: &EmbeddedRdbOpen,
    bytes: &[u8],
) -> RdbFileResult<()> {
    let mut written = 0usize;
    let mut relative = wal_append_relative(open)?;
    while written < bytes.len() {
        if relative == open.manifest.wal_region_bytes {
            relative = 0;
        }
        let contiguous = (open.manifest.wal_region_bytes - relative) as usize;
        let chunk_len = contiguous.min(bytes.len() - written);
        write_at(
            file,
            open.manifest.wal_region_offset + relative,
            &bytes[written..written + chunk_len],
        )?;
        written += chunk_len;
        relative += chunk_len as u64;
    }
    Ok(())
}

fn wal_append_relative(open: &EmbeddedRdbOpen) -> RdbFileResult<u64> {
    open.manifest
        .wal_recovery_boundary
        .checked_sub(open.manifest.wal_region_offset)
        .ok_or_else(|| invalid("embedded wal boundary underflow"))
}

fn wal_live_start_relative(open: &EmbeddedRdbOpen) -> RdbFileResult<u64> {
    let append = wal_append_relative(open)?;
    let region = open.manifest.wal_region_bytes;
    if region == 0 {
        return Err(invalid("embedded wal region is empty"));
    }
    Ok((append + region - (open.manifest.wal_live_bytes % region)) % region)
}

fn wal_boundary_after_live_bytes(open: &EmbeddedRdbOpen, live_bytes: u64) -> RdbFileResult<u64> {
    if live_bytes > open.manifest.wal_region_bytes {
        return Err(invalid(format!(
            "embedded wal live bytes {live_bytes} exceed region size {}",
            open.manifest.wal_region_bytes
        )));
    }
    let start = if open.manifest.wal_live_bytes == 0 {
        wal_append_relative(open)?
    } else {
        wal_live_start_relative(open)?
    };
    let relative = (start + live_bytes) % open.manifest.wal_region_bytes;
    open.manifest
        .wal_region_offset
        .checked_add(relative)
        .ok_or_else(|| invalid("embedded wal boundary overflow"))
}

fn scan_wal_bytes_mode(bytes: &[u8], collect_payloads: bool) -> WalScan {
    let mut scan = WalScan::empty();
    let mut cursor = 0usize;
    while cursor < bytes.len() {
        let Some(frame) = decode_next_wal_frame(bytes, cursor, &scan) else {
            break;
        };
        if collect_payloads {
            scan.payloads.push(bytes[frame.payload_start..frame.end].to_vec());
        }
        scan.next_sequence = scan.next_sequence.saturating_add(1);
        scan.previous_frame_crc = frame.frame_crc;
        cursor = frame.end;
        scan.valid_bytes = cursor as u64;
    }
    scan
}

struct DecodedWalFrame {
    payload_start: usize,
    frame_crc: u32,
    end: usize,
}

fn read_le_u16(bytes: &[u8], offset: usize) -> Option<u16> {
    Some(u16::from_le_bytes(bytes.get(offset..offset + 2)?.try_into().ok()?))
}

fn read_le_u32(bytes: &[u8], offset: usize) -> Option<u32> {
    Some(u32::from_le_bytes(bytes.get(offset..offset + 4)?.try_into().ok()?))
}

fn read_le_u64(bytes: &[u8], offset: usize) -> Option<u64> {
    Some(u64::from_le_bytes(bytes.get(offset..offset + 8)?.try_into().ok()?))
}

fn decode_next_wal_frame(bytes: &[u8], start: usize, scan: &WalScan) -> Option<DecodedWalFrame> {
    if bytes.get(start..start + WAL_FRAME_MAGIC.len())? != WAL_FRAME_MAGIC {
        return None;
    }
    let version = read_le_u16(bytes, start + WAL_FRAME_MAGIC.len())?;
    if version == WAL_FRAME_VERSION {
        decode_v2_wal_frame(bytes, start, scan)
    } else {
        decode_legacy_wal_frame(bytes, start)
    }
}

fn decode_v2_wal_frame(bytes: &[u8], start: usize, scan: &WalScan) -> Option<DecodedWalFrame> {
    if bytes.len().checked_sub(start)? < WAL_FRAME_HEADER_BYTES {
        return None;
    }
    let header_len = read_le_u16(bytes, start + 10)? as usize;
    if header_len != WAL_FRAME_HEADER_BYTES
        || read_le_u64(bytes, start + 12)? != scan.next_sequence
        || read_le_u32(bytes, start + 28)? != scan.previous_frame_crc
        || read_le_u32(bytes, start + 32)? != crc32(&bytes[start..start + 32])
    {
        return None;
    }
    let payload_len = read_le_u32(bytes, start + 20)? as usize;
    let payload_crc = read_le_u32(bytes, start + 24)?;
    let payload_start = start.checked_add(header_len)?;
    let end = payload_start.checked_add(payload_len)?;
    if end > bytes.len() || crc32(&bytes[payload_start..end]) != payload_crc {
        return None;
    }
    Some(DecodedWalFrame {
        payload_start,
        frame_crc: crc32(&bytes[start..end]),
        end,
    })
}

fn decode_legacy_wal_frame(bytes: &[u8], start: usize) -> Option<DecodedWalFrame> {
    if bytes.len().checked_sub(start)? < LEGACY_WAL_FRAME_HEADER_BYTES {
        return None;
    }
    let payload_len = read_le_u32(bytes, start + WAL_FRAME_MAGIC.len())? as usize;
    let payload_crc = read_le_u32(bytes, start + WAL_FRAME_MAGIC.len() + 4)?;
    let payload_start = start.checked_add(LEGACY_WAL_FRAME_HEADER_BYTES)?;
    let end = payload_start.checked_add(payload_len)?;
    if end > bytes.len() || crc32(&bytes[payload_start..end]) != payload_crc {
        return None;
    }
    Some(DecodedWalFrame {
        payload_start,
        frame_crc: crc32(&bytes[start..end]),
        end,
    })
}

fn encode_wal_frame(
    sequence: u64,
    previous_frame_crc: u32,
    payload: &[u8],
) -> RdbFileResult<(Vec<u8>, u32)> {
    let payload_len =
        u32::try_from(payload.len()).map_err(|_| invalid("embedded wal payload too large"))?;
    let mut frame = Vec::with_capacity(WAL_FRAME_HEADER_BYTES + payload.len());
    frame.extend_from_slice(WAL_FRAME_MAGIC);
    frame.extend_from_slice(&WAL_FRAME_VERSION.to_le_bytes());
    frame.extend_from_slice(&(WAL_FRAME_HEADER_BYTES as u16).to_le_bytes());
    frame.extend_from_slice(&sequence.to_le_bytes());
    frame.extend_from_slice(&payload_len.to_le_bytes());
    frame.extend_from_slice(&crc32(payload).to_le_bytes());
    frame.extend_from_slice(&previous_frame_crc.to_le_bytes());
    frame.extend_from_slice(&crc32(&frame).to_le_bytes());
    frame.extend_from_slice(payload);
    let frame_crc = crc32(&frame);
    Ok((frame, frame_crc))
}

fn stamp_trailer_checksum(bytes: &mut [u8]) {
    let checksum_offset = bytes.len() - CHECKSUM_LEN;
    let checksum = crc32(&bytes[..checksum_offset]);
    bytes[checksum_offset..].copy_from_slice(&checksum.to_le_bytes());
}

fn verify_trailer_checksum(bytes: &[u8], artifact: &str) -> RdbFileResult<u32> {
    let checksum_offset = bytes
        .len()
        .checked_sub(CHECKSUM_LEN)
        .ok_or_else(|| invalid(format!("{artifact} too short")))?;
    let stored = u32::from_le_bytes(bytes[checksum_offset..].try_into().unwrap());
    if stored != crc32(&bytes[..checksum_offset]) {
        return Err(invalid(format!("{artifact} checksum mismatch")));
    }
    Ok(stored)
}

fn encode_superblock(superblock: EmbeddedRdbSuperblock) -> RdbFileResult<Vec<u8>> {
    let mut bytes = vec![0u8; EMBEDDED_RDB_SUPERBLOCK_SIZE as usize];
    let mut cursor = 0usize;
    put_bytes(&mut bytes, &mut cursor, SUPERBLOCK_MAGIC);
    put_u32(&mut bytes, &mut cursor, SUPERBLOCK_VERSION);
    put_u8(&mut bytes, &mut cursor, superblock.copy_index);
    put_u64(&mut bytes, &mut cursor, superblock.generation);
    put_u32(&mut bytes, &mut cursor, superblock.format_version);
    put_u64(&mut bytes, &mut cursor, superblock.manifest_offset);
    put_u64(&mut bytes, &mut cursor, superblock.manifest_len);
    put_u32(&mut bytes, &mut cursor, superblock.manifest_checksum);
    put_u64(&mut bytes, &mut cursor, superblock.wal_region_offset);
    put_u64(&mut bytes, &mut cursor, superblock.wal_region_bytes);
    put_u64(&mut bytes, &mut cursor, superblock.wal_recovery_boundary);
    put_u64(&mut bytes, &mut cursor, superblock.wal_live_bytes);
    put_u64(&mut bytes, &mut cursor, superblock.snapshot_offset);
    put_u64(&mut bytes, &mut cursor, superblock.snapshot_bytes);
    put_u32(&mut bytes, &mut cursor, superblock.snapshot_checksum);
    stamp_trailer_checksum(&mut bytes);
    Ok(bytes)
}

fn decode_superblock(copy_index: u8, bytes: &[u8]) -> RdbFileResult<EmbeddedRdbSuperblock> {
    if bytes.len() != EMBEDDED_RDB_SUPERBLOCK_SIZE as usize {
        return Err(invalid("invalid embedded superblock size"));
    }
    let stored_checksum = verify_trailer_checksum(bytes, "embedded superblock")?;
    let mut cursor = 0usize;
    if take_bytes(bytes, &mut cursor, SUPERBLOCK_MAGIC.len())? != SUPERBLOCK_MAGIC {
        return Err(invalid("invalid embedded superblock magic"));
    }
    let version = take_u32(bytes, &mut cursor)?;
    if version != SUPERBLOCK_VERSION && version != LEGACY_SUPERBLOCK_VERSION {
        return Err(invalid(format!("unsupported embedded superblock version {version}")));
    }
    let stored_copy_index = take_u8(bytes, &mut cursor)?;
    if stored_copy_index != copy_index {
        return Err(invalid("embedded superblock copy index mismatch"));
    }
    let generation = take_u64(bytes, &mut cursor)?;
    let format_version = take_u32(bytes, &mut cursor)?;
    let manifest_offset = take_u64(bytes, &mut cursor)?;
    let manifest_len = take_u64(bytes, &mut cursor)?;
    let manifest_checksum = take_u32(bytes, &mut cursor)?;
    let wal_region_offset = take_u64(bytes, &mut cursor)?;
    let wal_region_bytes = take_u64(bytes, &mut cursor)?;
    let wal_recovery_boundary = take_u64(bytes, &mut cursor)?;
    let wal_live_bytes = if version == SUPERBLOCK_VERSION {
        take_u64(bytes, &mut cursor)?
    } else {
        wal_recovery_boundary.saturating_sub(wal_region_offset)
    };
    Ok(EmbeddedRdbSuperblock {
        copy_index: stored_copy_index,
        generation,
        format_version,
        manifest_offset,
        manifest_len,
        manifest_checksum,
        wal_region_offset,
        wal_region_bytes,
        wal_recovery_boundary,
        wal_live_bytes,
        snapshot_offset: take_u64(bytes, &mut cursor)?,
        snapshot_bytes: take_u64(bytes, &mut cursor)?,
        snapshot_checksum: take_u32(bytes, &mut cursor)?,
        checksum: stored_checksum,
    })
}

fn encode_manifest(manifest: EmbeddedRdbManifest) -> Vec<u8> {
    let mut bytes = vec![0u8; 8 + 4 + 8 + 8 + 8 + 8 + 8 + 8 + 4 + 16 + CHECKSUM_LEN];
    let mut cursor = 0usize;
    put_bytes(&mut bytes, &mut cursor, MANIFEST_MAGIC);
    put_u32(&mut bytes, &mut cursor, manifest.version);
    put_u64(&mut bytes, &mut cursor, manifest.wal_region_offset);
    put_u64(&mut bytes, &mut cursor, manifest.wal_region_bytes);
    put_u64(&mut bytes, &mut cursor, manifest.wal_recovery_boundary);
    put_u64(&mut bytes, &mut cursor, manifest.wal_live_bytes);
    put_u64(&mut bytes, &mut cursor, manifest.snapshot_offset);
    put_u64(&mut bytes, &mut cursor, manifest.snapshot_bytes);
    put_u32(&mut bytes, &mut cursor, manifest.snapshot_checksum);
    put_u128(&mut bytes, &mut cursor, manifest.created_at_unix_ms);
    stamp_trailer_checksum(&mut bytes);
    bytes
}

fn decode_manifest(bytes: &[u8]) -> RdbFileResult<EmbeddedRdbManifest> {
    let stored_checksum = verify_trailer_checksum(bytes, "embedded manifest")?;
    let mut cursor = 0usize;
    if take_bytes(bytes, &mut cursor, MANIFEST_MAGIC.len())? != MANIFEST_MAGIC {
        return Err(invalid("invalid embedded manifest magic"));
    }
    let version = take_u32(bytes, &mut cursor)?;
    if version != MANIFEST_VERSION && version != LEGACY_MANIFEST_VERSION {
        return Err(invalid(format!("unsupported embedded manifest version {version}")));
    }
    let wal_region_offset = take_u64(bytes, &mut cursor)?;
    let wal_region_bytes = take_u64(bytes, &mut cursor)?;
    let wal_recovery_boundary = take_u64(bytes, &mut cursor)?;
    let wal_live_bytes = if version == MANIFEST_VERSION {
        take_u64(bytes, &mut cursor)?
    } else {
        wal_recovery_boundary.saturating_sub(wal_region_offset)
    };
    Ok(EmbeddedRdbManifest {
        version,
        wal_region_offset,
        wal_region_bytes,
        wal_recovery_boundary,
        wal_live_bytes,
        snapshot_offset: take_u64(bytes, &mut cursor)?,
        snapshot_bytes: take_u64(bytes, &mut cursor)?,
        snapshot_checksum: take_u32(bytes, &mut cursor)?,
        created_at_unix_ms: take_u128(bytes, &mut cursor)?,
        checksum: stored_checksum,
    })
}

fn trailer_checksum(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes[bytes.len() - CHECKSUM_LEN..].try_into().unwrap())
}

fn superblock_offset(copy_index: u8) -> RdbFileResult<u64> {
    match copy_index {
        0 => Ok(EMBEDDED_RDB_SUPERBLOCK_0_OFFSET),
        1 => Ok(EMBEDDED_RDB_SUPERBLOCK_1_OFFSET),
        _ => Err(invalid(format!("invalid embedded superblock copy index {copy_index}"))),
    }
}

fn write_at(file: &mut impl VfsFile, offset: u64, bytes: &[u8]) -> RdbFileResult<()> {
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(bytes)?;
    Ok(())
}

fn crash_inject(point: &str) {
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    let _ = point;
    #[cfg(any(not(target_arch = "wasm32"), target_os = "wasi"))]
    {
        #[cfg(test)]
        let configured = std::env::var(CRASH_INJECT_ENV).ok();
        #[cfg(not(test))]
        let configured = {
            static CONFIGURED: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
            CONFIGURED
                .get_or_init(|| std::env::var(CRASH_INJECT_ENV).ok())
                .as_deref()
        };
        #[cfg(test)]
        let configured = configured.as_deref();
        if configured == Some(point) || crate::buggify!(CRASH_INJECT_ENV, point) {
            std::process::exit(173);
        }
    }
}

fn put_bytes(target: &mut [u8], cursor: &mut usize, value: &[u8]) {
    target[*cursor..*cursor + value.len()].copy_from_slice(value);
    *cursor += value.len();
}

fn put_u8(target: &mut [u8], cursor: &mut usize, value: u8) {
    target[*cursor] = value;
    *cursor += 1;
}

fn put_u32(target: &mut [u8], cursor: &mut usize, value: u32) {
    put_bytes(target, cursor, &value.to_le_bytes());
}

fn put_u64(target: &mut [u8], cursor: &mut usize, value: u64) {
    put_bytes(target, cursor, &value.to_le_bytes());
}

fn put_u128(target: &mut [u8], cursor: &mut usize, value: u128) {
    put_bytes(target, cursor, &value.to_le_bytes());
}

fn take_bytes<'a>(bytes: &'a [u8], cursor: &mut usize, len: usize) -> RdbFileResult<&'a [u8]> {
    let end = cursor
        .checked_add(len)
        .ok_or_else(|| invalid("embedded artifact cursor overflow"))?;
    if end > bytes.len() {
        return Err(invalid("embedded artifact truncated"));
    }
    let value = &bytes[*cursor..end];
    *cursor = end;
    Ok(value)
}

fn take_u8(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u8> {
    Ok(take_bytes(bytes, cursor, 1)?[0])
}

fn take_u32(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u32> {
    Ok(u32::from_le_bytes(take_bytes(bytes, cursor, 4)?.try_into().unwrap()))
}

fn take_u64(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u64> {
    Ok(u64::from_le_bytes(take_bytes(bytes, cursor, 8)?.try_into().unwrap()))
}

fn take_u128(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u128> {
    Ok(u128::from_le_bytes(take_bytes(bytes, cursor, 16)?.try_into().unwrap()))
}

fn create_file(
    file: &mut impl VfsFile,
    path: &Path,
    snapshot: &[u8],
    created_at_unix_ms: u128,
) -> RdbFileResult<EmbeddedRdbOpen> {
    let wal_region_offset = EMBEDDED_RDB_MANIFEST_ZONE_END;
    let snapshot_offset = wal_region_offset + WAL_REGION_BYTES;
    let snapshot_checksum = crc32(snapshot);
    let manifest = EmbeddedRdbManifest {
        version: MANIFEST_VERSION,
        wal_region_offset,
        wal_region_bytes: WAL_REGION_BYTES,
        wal_recovery_boundary: wal_region_offset,
        wal_live_bytes: 0,
        snapshot_offset,
        snapshot_bytes: snapshot.len() as u64,
        snapshot_checksum,
        created_at_unix_ms,
        checksum: 0,
    };
    let manifest_bytes = encode_manifest(manifest);
    let manifest_checksum = trailer_checksum(&manifest_bytes);

    file.set_len(snapshot_offset + snapshot.len() as u64)?;
    write_at(file, EMBEDDED_RDB_MANIFEST_0_OFFSET, &manifest_bytes)?;
    if !snapshot.is_empty() {
        write_at(file, snapshot_offset, snapshot)?;
    }

    let base = EmbeddedRdbSuperblock {
        copy_index: 0,
        generation: 1,
        format_version: DEFAULT_FORMAT_VERSION,
        manifest_offset: EMBEDDED_RDB_MANIFEST_0_OFFSET,
        manifest_len: manifest_bytes.len() as u64,
        manifest_checksum,
        wal_region_offset,
        wal_region_bytes: WAL_REGION_BYTES,
        wal_recovery_boundary: wal_region_offset,
        wal_live_bytes: 0,
        snapshot_offset,
        snapshot_bytes: snapshot.len() as u64,
        snapshot_checksum,
        checksum: 0,
    };
    write_superblock_copy(file, &base)?;
    write_superblock_copy(file, &EmbeddedRdbSuperblock { copy_index: 1, generation: 2, ..base })?;
    file.sync_all()?;
    EmbeddedRdbArtifact::open_inner_with_file(file, path, true)
}

fn checkpoint_file(
    file: &mut impl VfsFile,
    path: &Path,
    snapshot: &[u8],
    min_wal_bytes: u64,
) -> RdbFileResult<EmbeddedRdbOpen> {
    checkpoint_file_with_options(file, path, snapshot, min_wal_bytes, false, None)
}

/// Publish `manifest` into the inactive manifest slot, flip the inactive
/// superblock copy to point at it, and truncate any unreachable tail bytes
/// past `retained_end`.
fn publish_manifest_and_superblock(
    file: &mut impl VfsFile,
    path: &Path,
    open: &EmbeddedRdbOpen,
    mut manifest: EmbeddedRdbManifest,
    retained_end: u64,
) -> RdbFileResult<EmbeddedRdbOpen> {
    let manifest_bytes = encode_manifest(manifest);
    let manifest_checksum = trailer_checksum(&manifest_bytes);
    manifest.checksum = manifest_checksum;

    let next_manifest_offset = inactive_manifest_offset(open.selected_superblock)?;
    write_at(file, next_manifest_offset, &manifest_bytes)?;
    crash_inject("snapshot_after_manifest_write");
    file.sync_data()?;
    crash_inject("snapshot_after_manifest_sync");

    let next_copy_index = other_copy_index(open.selected_superblock.copy_index);
    let mut next_superblock = EmbeddedRdbSuperblock {
        copy_index: next_copy_index,
        generation: open.selected_superblock.generation.saturating_add(1),
        manifest_offset: next_manifest_offset,
        manifest_len: manifest_bytes.len() as u64,
        manifest_checksum,
        wal_region_bytes: manifest.wal_region_bytes,
        wal_recovery_boundary: manifest.wal_recovery_boundary,
        wal_live_bytes: 0,
        snapshot_offset: manifest.snapshot_offset,
        snapshot_bytes: manifest.snapshot_bytes,
        snapshot_checksum: manifest.snapshot_checksum,
        checksum: 0,
        ..open.selected_superblock
    };
    let superblock_bytes = encode_superblock(next_superblock)?;
    next_superblock.checksum = trailer_checksum(&superblock_bytes);
    write_at(file, superblock_offset(next_copy_index)?, &superblock_bytes)?;
    crash_inject("snapshot_after_superblock_write");
    file.sync_all()?;

    if file.file_len()? > retained_end {
        file.set_len(retained_end)?;
        file.sync_all()?;
    }
    Ok(EmbeddedRdbOpen {
        path: path.to_path_buf(),
        selected_superblock: next_superblock,
        manifest,
    })
}

#[cfg(feature = "full")]
fn mirror_superblock_to_existing_snapshot(
    file: &mut impl VfsFile,
    path: &Path,
    open: &EmbeddedRdbOpen,
    target_wal_region_bytes: Option<u64>,
) -> RdbFileResult<EmbeddedRdbOpen> {
    let wal_region_bytes =
        target_wal_region_bytes.map_or(open.manifest.wal_region_bytes, |t| t.max(WAL_REGION_BYTES));
    let checkpoint_boundary = if wal_region_bytes < open.manifest.wal_region_bytes {
        open.manifest.wal_region_offset
    } else {
        open.manifest.wal_recovery_boundary
    };
    let manifest = EmbeddedRdbManifest {
        wal_region_bytes,
        wal_recovery_boundary: checkpoint_boundary,
        wal_live_bytes: 0,
        checksum: 0,
        ..open.manifest
    };
    let snapshot_end = open.manifest.snapshot_offset + open.manifest.snapshot_bytes;
    let retained_end = snapshot_end.max(open.manifest.wal_region_offset + wal_region_bytes);
    publish_manifest_and_superblock(file, path, open, manifest, retained_end)
}

#[cfg(feature = "full")]
fn compact_snapshot_file(
    file: &mut impl VfsFile,
    path: &Path,
    snapshot: &[u8],
) -> RdbFileResult<EmbeddedRdbOpen> {
    let mut open = checkpoint_file_with_options(file, path, snapshot, 0, true, None)?;
    if read_superblock_copy(file, other_copy_index(open.selected_superblock.copy_index))?
        .is_some_and(|sb| sb.wal_live_bytes > 0 || sb.snapshot_offset != open.manifest.snapshot_offset)
    {
        open = mirror_superblock_to_existing_snapshot(file, path, &open, None)?;
    }

    let aligned_snap = align_up(snapshot.len() as u64, SNAPSHOT_ALIGNMENT)?;
    let front_start = align_up(
        open.manifest.wal_region_offset.saturating_add(WAL_REGION_BYTES),
        SNAPSHOT_ALIGNMENT,
    )?;
    let target_end = front_start
        .saturating_add(aligned_snap.saturating_mul(2))
        .saturating_add(SNAPSHOT_ALIGNMENT);

    for _ in 0..2 {
        if open.manifest.wal_region_bytes <= WAL_REGION_BYTES && file.file_len()? <= target_end {
            break;
        }
        if open.manifest.snapshot_offset == front_start
            && open.manifest.wal_region_bytes > WAL_REGION_BYTES
        {
            open = mirror_superblock_to_existing_snapshot(file, path, &open, Some(WAL_REGION_BYTES))?;
            continue;
        }
        open = checkpoint_file_with_options(file, path, snapshot, 0, true, Some(WAL_REGION_BYTES))?;
        if file.file_len()? > target_end {
            open = mirror_superblock_to_existing_snapshot(file, path, &open, Some(WAL_REGION_BYTES))?;
        }
    }
    Ok(open)
}

fn checkpoint_file_with_options(
    file: &mut impl VfsFile,
    path: &Path,
    snapshot: &[u8],
    min_wal_bytes: u64,
    force_publish: bool,
    target_wal_region_bytes: Option<u64>,
) -> RdbFileResult<EmbeddedRdbOpen> {
    let (open, published) = EmbeddedRdbArtifact::open_inner_selected(file, path, !force_publish)?;
    let snapshot_checksum = crc32(snapshot);
    let unchanged = !force_publish
        && open.manifest.wal_live_bytes == 0
        && open.manifest.snapshot_checksum == snapshot_checksum
        && published.as_deref().unwrap_or_default() == snapshot;
    drop(published);
    let wal_region_bytes = match target_wal_region_bytes {
        Some(target) => target.max(WAL_REGION_BYTES),
        None => grow_wal_region_bytes(open.manifest.wal_region_bytes, min_wal_bytes)?,
    };
    let shrinking_wal = wal_region_bytes < open.manifest.wal_region_bytes;
    let wal_scan = if force_publish && shrinking_wal {
        WalScan::empty()
    } else {
        match wal_region_start_checked(&open)? {
            Some(wal_start) => scan_wal_with_file_mode(file, &open, wal_start, false)?,
            None => WalScan::empty(),
        }
    };
    let checkpoint_boundary = if shrinking_wal {
        open.manifest.wal_region_offset
    } else {
        wal_boundary_after_live_bytes(&open, wal_scan.valid_bytes)?
    };
    if !force_publish
        && unchanged
        && wal_scan.valid_bytes == 0
        && wal_region_bytes == open.manifest.wal_region_bytes
    {
        return Ok(open);
    }
    let snapshot_offset = next_snapshot_offset(file, &open, wal_region_bytes, snapshot)?;
    let snapshot_end = snapshot_offset + snapshot.len() as u64;
    if file.file_len()? < snapshot_end {
        file.set_len(snapshot_end)?;
    }
    if !snapshot.is_empty() {
        write_at(file, snapshot_offset, snapshot)?;
    }
    crash_inject("snapshot_after_image_write");
    file.sync_data()?;
    crash_inject("snapshot_after_image_sync");

    let manifest = EmbeddedRdbManifest {
        wal_region_bytes,
        wal_recovery_boundary: checkpoint_boundary,
        wal_live_bytes: 0,
        snapshot_offset,
        snapshot_bytes: snapshot.len() as u64,
        snapshot_checksum,
        checksum: 0,
        ..open.manifest
    };
    let retained_end = snapshot_end
        .max(open.manifest.snapshot_offset + open.manifest.snapshot_bytes)
        .max(open.manifest.wal_region_offset + wal_region_bytes);
    publish_manifest_and_superblock(file, path, &open, manifest, retained_end)
}

struct PublishedAppend {
    open: EmbeddedRdbOpen,
    #[cfg(feature = "full")]
    generation: u64,
    #[cfg(feature = "full")]
    next_sequence: u64,
    #[cfg(feature = "full")]
    previous_frame_crc: u32,
    #[cfg(feature = "full")]
    valid_bytes: u64,
}

fn append_file(
    file: &mut impl VfsFile,
    path: &Path,
    payloads: &[Vec<u8>],
    open: EmbeddedRdbOpen,
    wal_scan: WalScan,
    snapshot_validated: bool,
    skip_readback: bool,
) -> RdbFileResult<PublishedAppend> {
    if wal_scan.valid_bytes != open.manifest.wal_live_bytes {
        return Err(RdbFileError::ZoneUnrecoverable {
            zone: "wal",
            path: path.to_path_buf(),
        });
    }
    let encoded_len = EmbeddedRdbArtifact::wal_payloads_encoded_len(payloads)?;
    let free_bytes = open
        .manifest
        .wal_region_bytes
        .checked_sub(wal_scan.valid_bytes)
        .ok_or_else(|| invalid("embedded wal live bytes overflow"))?;
    if encoded_len > free_bytes {
        return Err(invalid("embedded wal region full"));
    }
    let mut sequence = wal_scan.next_sequence;
    let mut previous_frame_crc = wal_scan.previous_frame_crc;
    let mut encoded = Vec::with_capacity(encoded_len as usize);
    for payload in payloads {
        let (frame, frame_crc) = encode_wal_frame(sequence, previous_frame_crc, payload)?;
        encoded.extend_from_slice(&frame);
        previous_frame_crc = frame_crc;
        sequence = sequence.saturating_add(1);
    }
    let next_boundary = wal_boundary_after_live_bytes(&open, wal_scan.valid_bytes + encoded_len)?;

    write_circular_wal_bytes(file, &open, &encoded)?;
    crash_inject("wal_after_frame_write");
    file.sync_data()?;
    crash_inject("wal_after_frame_sync");

    let mut next_superblock = EmbeddedRdbSuperblock {
        copy_index: other_copy_index(open.selected_superblock.copy_index),
        generation: open.selected_superblock.generation.saturating_add(1),
        wal_recovery_boundary: next_boundary,
        wal_live_bytes: wal_scan.valid_bytes + encoded_len,
        checksum: 0,
        ..open.selected_superblock
    };
    let sb_checksum = write_superblock_copy_checked(file, &next_superblock)?;
    crash_inject("wal_after_superblock_write");
    file.sync_all()?;
    crash_inject("wal_after_superblock_sync");
    let next_open = if skip_readback && snapshot_validated {
        next_superblock.checksum = sb_checksum;
        let mut manifest = open.manifest;
        manifest.wal_recovery_boundary = next_superblock.wal_recovery_boundary;
        manifest.wal_live_bytes = next_superblock.wal_live_bytes;
        EmbeddedRdbOpen {
            path: open.path,
            selected_superblock: next_superblock,
            manifest,
        }
    } else {
        let next_open = EmbeddedRdbArtifact::open_inner_with_file(file, path, !snapshot_validated)?;
        let selected = EmbeddedRdbSuperblock { checksum: 0, ..next_open.selected_superblock };
        let expected = EmbeddedRdbSuperblock { checksum: 0, ..next_superblock };
        if snapshot_validated && selected != expected {
            return Err(invalid("published embedded WAL root did not survive read-back"));
        }
        next_open
    };
    Ok(PublishedAppend {
        open: next_open,
        #[cfg(feature = "full")]
        generation: next_superblock.generation,
        #[cfg(feature = "full")]
        next_sequence: sequence,
        #[cfg(feature = "full")]
        previous_frame_crc,
        #[cfg(feature = "full")]
        valid_bytes: wal_scan.valid_bytes + encoded_len,
    })
}

fn read_snapshot_file(
    file: &mut impl VfsFile,
    open: &EmbeddedRdbOpen,
) -> RdbFileResult<Option<Vec<u8>>> {
    if open.manifest.snapshot_bytes == 0 {
        return Ok(None);
    }
    let mut bytes = vec![0u8; open.manifest.snapshot_bytes as usize];
    file.seek(SeekFrom::Start(open.manifest.snapshot_offset))?;
    file.read_exact(&mut bytes)?;
    let checksum = crc32(&bytes);
    if checksum != open.manifest.snapshot_checksum {
        return Err(invalid(format!(
            "embedded snapshot checksum mismatch: stored {:#010x}, computed {:#010x}",
            open.manifest.snapshot_checksum, checksum
        )));
    }
    if bytes.len() >= SNAPSHOT_MAGIC.len() && &bytes[..SNAPSHOT_MAGIC.len()] != SNAPSHOT_MAGIC {
        return Err(invalid("invalid embedded snapshot magic"));
    }
    Ok(Some(bytes))
}

fn write_superblock_copy(
    file: &mut impl VfsFile,
    superblock: &EmbeddedRdbSuperblock,
) -> RdbFileResult<()> {
    write_superblock_copy_checked(file, superblock).map(|_| ())
}

fn write_superblock_copy_checked(
    file: &mut impl VfsFile,
    superblock: &EmbeddedRdbSuperblock,
) -> RdbFileResult<u32> {
    let offset = superblock_offset(superblock.copy_index)?;
    let encoded = encode_superblock(*superblock)?;
    let checksum = trailer_checksum(&encoded);
    write_at(file, offset, &encoded)?;
    Ok(checksum)
}

#[cfg(test)]
mod startup_read_tests;
