//! Embedded single-file `.rdb` artifact.
//!
//! This module models the promoted path where one durable database artifact
//! carries its superblock pair, internal manifest, WAL reservation, and current
//! store snapshot inside the `.rdb` file itself.

use crate::store_wal::{append_merged_store_wal_payloads, merged_store_wal_payloads_len};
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
    /// open. ADR 0074 Â§2 requires the zone be named and Â§4 requires the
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
                 Run the `SCRUB` statement to classify the fault and \
                 `red salvage --source \"{}\" --destination recovered.rdb` to extract every \
                 entity the damage did not touch; it never writes into the damaged file \
                 (ADR 0074 §2/§4).",
                path.display(),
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

fn crc32(data: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(data);
    hasher.finalize()
}

pub const EMBEDDED_RDB_SUPERBLOCK_SIZE: u64 = 4096;
pub const EMBEDDED_RDB_SUPERBLOCK_0_OFFSET: u64 = 0;
pub const EMBEDDED_RDB_SUPERBLOCK_1_OFFSET: u64 = EMBEDDED_RDB_SUPERBLOCK_SIZE;

/// The manifest zone is a ping-pong pair, exactly like the superblock zone.
///
/// A single in-place manifest could not satisfy "never torn": overwriting it
/// leaves a window in which the durable superblock still names the old
/// checksum while the bytes are already the new ones. Publishing into the
/// *inactive* slot and only then pointing a fresh superblock at it means every
/// valid superblock always references an intact manifest â€” pre-update or
/// post-update, never a mixture.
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
const WAL_FRAME_VERSION_V2: u16 = 2;
const WAL_FRAME_VERSION: u16 = 3;
const WAL_FRAME_V2_HEADER_BYTES: usize = 8 + 2 + 2 + 8 + 4 + 4 + 4 + 4;
const WAL_FRAME_HEADER_BYTES: usize = 8 + 2 + 2 + 8 + 8 + 4 + 4 + 4 + 4;
const LEGACY_WAL_FRAME_HEADER_BYTES: usize = 8 + 4 + 4;
const WAL_SCAN_INITIAL_CHUNK_BYTES: usize = 4 * 1024;
const WAL_SCAN_GROWTH_CHUNK_BYTES: usize = 64 * 1024;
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

/// A damaged last WAL frame that recovery left out.
///
/// This is what a crash or power loss during a commit leaves behind. A last
/// commit that was confirmed and damaged later looks exactly the same, so the
/// host must report it instead of dropping it silently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IgnoredWalTail {
    /// File offset where the valid log ends. The next commit starts here.
    pub file_offset: u64,
    /// Sequence number of the frame that was left out.
    pub sequence: u64,
}

impl std::fmt::Display for IgnoredWalTail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the last commit (sequence {}) is damaged at file offset {} and was dropped: it was \
             interrupted by a crash, or damaged after it was confirmed. Every earlier commit was \
             kept",
            self.sequence, self.file_offset
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedRdbOpen {
    pub path: PathBuf,
    pub selected_superblock: EmbeddedRdbSuperblock,
    pub manifest: EmbeddedRdbManifest,
    /// Set until the next commit overwrites the damaged frame.
    pub ignored_wal_tail: Option<IgnoredWalTail>,
    /// File offset where the WAL is damaged, when confirmed commits are lost or
    /// lie beyond it.
    pub wal_damaged_at: Option<u64>,
}

impl EmbeddedRdbOpen {
    /// Fails when recovery cannot return every confirmed commit of the WAL.
    /// A host must call this before it replays the WAL into a store.
    pub fn check_wal(&self) -> RdbFileResult<()> {
        if self.wal_damaged_at.is_some() {
            return Err(RdbFileError::ZoneUnrecoverable {
                zone: "wal",
                path: self.path.clone(),
            });
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct WalScan {
    payloads: Vec<Vec<u8>>,
    next_sequence: u64,
    previous_frame_crc: u32,
    valid_bytes: u64,
    /// The chain ends in a damaged frame and no complete frame follows it.
    incomplete_tail: bool,
    /// The chain ends in a damaged frame that a complete frame follows.
    corrupt_tail_detected: bool,
}

pub struct EmbeddedRdbArtifact;

impl EmbeddedRdbArtifact {
    /// Read the store's roots through an already-open handle.
    ///
    /// The writer path holds an exclusive lock on the data file and must do
    /// all of its I/O through that one handle: `fs2` maps onto `LockFileEx`
    /// on Windows, whose byte-range locks are *mandatory* and scoped to the
    /// handle that took them, so a second `File::open` of the same path is
    /// denied with `ERROR_LOCK_VIOLATION` (os error 33). That is what made
    /// every embedded write fail on Windows while reads kept working
    /// (issues #2265, #2266). POSIX `flock` is advisory and scoped to the
    /// open file description, which is why it never reproduced on Linux.
    ///
    /// Every helper here seeks explicitly, so sharing one cursor across the
    /// reads and writes of a single operation is safe.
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
        // An I/O error propagates as an I/O error; only bytes that were read
        // and failed to decode count towards "the zone is unrecoverable".
        let mut superblocks: Vec<EmbeddedRdbSuperblock> = [
            read_superblock_copy(file, 0)?,
            read_superblock_copy(file, 1)?,
        ]
        .into_iter()
        .flatten()
        .collect();
        superblocks.sort_by_key(|superblock| std::cmp::Reverse(superblock.generation));

        if superblocks.is_empty() {
            return Err(RdbFileError::ZoneUnrecoverable {
                zone: "superblock",
                path: path.to_path_buf(),
            });
        }

        for selected_superblock in superblocks {
            // The manifest a valid superblock names is always intact: it was
            // fsynced into an inactive slot before this generation existed. A
            // checksum failure here is therefore bit rot, not a torn update,
            // and ADR 0074 Â§2 says it fails the open by name â€” never falls
            // back to a stale root that would resurrect superseded state.
            let mut manifest = read_manifest(file, selected_superblock).map_err(|_| {
                RdbFileError::ZoneUnrecoverable {
                    zone: "manifest",
                    path: path.to_path_buf(),
                }
            })?;
            manifest.wal_recovery_boundary = selected_superblock.wal_recovery_boundary;
            manifest.wal_live_bytes = selected_superblock.wal_live_bytes;
            let snapshot = if validate_snapshot_refs {
                match read_valid_snapshot_reference(file, &manifest)? {
                    Some(snapshot) => (manifest.snapshot_bytes != 0).then_some(snapshot),
                    None => {
                        // Once V3 single-barrier WAL frames have been committed
                        // on top of this generation, falling back to an older
                        // superblock copy would silently resurrect pre-checkpoint
                        // state and discard acknowledged commits — fail closed.
                        let mut probe = EmbeddedRdbOpen {
                            path: path.to_path_buf(),
                            selected_superblock,
                            manifest,
                            ignored_wal_tail: None,
                            wal_damaged_at: None,
                        };
                        sync_open_with_v3_wal(file, &mut probe)?;
                        if probe.manifest.wal_live_bytes > 0
                            || probe.ignored_wal_tail.is_some()
                            || probe.wal_damaged_at.is_some()
                        {
                            return Err(RdbFileError::ZoneUnrecoverable {
                                zone: "snapshot",
                                path: path.to_path_buf(),
                            });
                        }
                        continue;
                    }
                }
            } else {
                None
            };
            let mut open = EmbeddedRdbOpen {
                path: path.to_path_buf(),
                selected_superblock,
                manifest,
                ignored_wal_tail: None,
                wal_damaged_at: None,
            };
            sync_open_with_v3_wal(file, &mut open)?;
            return Ok((open, snapshot));
        }

        Err(RdbFileError::ZoneUnrecoverable {
            zone: "snapshot",
            path: path.to_path_buf(),
        })
    }

    /// WAL bytes that one append of `payloads` takes.
    pub fn wal_payloads_encoded_len(payloads: &[Vec<u8>]) -> RdbFileResult<u64> {
        if let Some(merged) = merged_store_wal_payloads_len(payloads) {
            return Ok(WAL_FRAME_HEADER_BYTES as u64 + u64::from(merged));
        }
        let mut len = 0u64;
        for payload in payloads {
            let payload_len = u32::try_from(payload.len()).map_err(|_| {
                RdbFileError::InvalidOperation("embedded wal payload too large".into())
            })?;
            let frame_len = WAL_FRAME_HEADER_BYTES as u64 + payload_len as u64;
            len = len.checked_add(frame_len).ok_or_else(|| {
                RdbFileError::InvalidOperation("embedded wal encoded length overflow".into())
            })?;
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

/// The manifest slot the given superblock does not reference.
///
/// With two superblock copies and two manifest slots this is always the slot
/// belonging to the *stale* superblock copy â€” the same copy the update is about
/// to overwrite. That coincidence is what makes the pair safe: a crash can only
/// ever clobber the manifest of a superblock that was already being replaced.
fn inactive_manifest_offset(superblock: EmbeddedRdbSuperblock) -> RdbFileResult<u64> {
    match superblock.manifest_offset {
        EMBEDDED_RDB_MANIFEST_0_OFFSET => Ok(EMBEDDED_RDB_MANIFEST_1_OFFSET),
        EMBEDDED_RDB_MANIFEST_1_OFFSET => Ok(EMBEDDED_RDB_MANIFEST_0_OFFSET),
        other => Err(RdbFileError::InvalidOperation(format!(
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
        return Err(RdbFileError::InvalidOperation(format!(
            "invalid embedded manifest length {}",
            superblock.manifest_len
        )));
    }
    // A superblock that points outside the manifest zone is a misdirected or
    // forged write; never chase the pointer.
    if !matches!(
        superblock.manifest_offset,
        EMBEDDED_RDB_MANIFEST_0_OFFSET | EMBEDDED_RDB_MANIFEST_1_OFFSET
    ) {
        return Err(RdbFileError::InvalidOperation(format!(
            "superblock names a manifest offset outside the zone: {}",
            superblock.manifest_offset
        )));
    }

    let mut bytes = vec![0u8; superblock.manifest_len as usize];
    file.seek(SeekFrom::Start(superblock.manifest_offset))?;
    file.read_exact(&mut bytes)?;
    let checksum = trailer_checksum(&bytes);
    if checksum != superblock.manifest_checksum {
        return Err(RdbFileError::InvalidOperation(format!(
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
        .ok_or_else(|| RdbFileError::InvalidOperation("embedded snapshot end overflow".into()))?;
    if snapshot_end > file.file_len()? {
        return Ok(None);
    }

    let mut bytes = vec![0u8; manifest.snapshot_bytes as usize];
    file.seek(SeekFrom::Start(manifest.snapshot_offset))?;
    if file.read_exact(&mut bytes).is_err() {
        return Ok(None);
    }
    if crc32(&bytes) != manifest.snapshot_checksum {
        return Ok(None);
    }
    if bytes.len() >= SNAPSHOT_MAGIC.len() && &bytes[..SNAPSHOT_MAGIC.len()] != SNAPSHOT_MAGIC {
        return Ok(None);
    }
    Ok(Some(bytes))
}

fn grow_wal_region_bytes(current: u64, min_required: u64) -> RdbFileResult<u64> {
    let mut next = current.max(WAL_REGION_BYTES);
    while next < min_required {
        next = next.checked_mul(2).ok_or_else(|| {
            RdbFileError::InvalidOperation("embedded wal region size overflow".into())
        })?;
    }
    Ok(next)
}

/// Lowest aligned offset past the WAL region where `snapshot` overlaps no
/// image either superblock copy still names.
///
/// Both images stay intact until the new superblock is durable: the selected
/// one is the published state, and the other copy's is the fallback when the
/// newer superblock or its image fails validation. Any other bytes past the
/// WAL region are unreachable and may be reused.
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
        .ok_or_else(|| {
            RdbFileError::InvalidOperation("embedded snapshot offset overflow".into())
        })?;
    if open.manifest.snapshot_bytes == 0 && snapshot.is_empty() {
        return Ok(base);
    }

    let other_copy = if open.selected_superblock.copy_index == 0 {
        1
    } else {
        0
    };
    let mut live = vec![(open.manifest.snapshot_offset, open.manifest.snapshot_bytes)];
    if let Some(other) = read_superblock_copy(file, other_copy)? {
        live.push((other.snapshot_offset, other.snapshot_bytes));
    }
    let mut live_ranges = Vec::with_capacity(live.len());
    for (offset, bytes) in live {
        if bytes == 0 {
            continue;
        }
        let end = offset.checked_add(bytes).ok_or_else(|| {
            RdbFileError::InvalidOperation("embedded snapshot end overflow".into())
        })?;
        live_ranges.push((offset, end));
    }

    let len = snapshot.len() as u64;
    let mut candidates = vec![align_up(base, SNAPSHOT_ALIGNMENT)?];
    for &(_, end) in &live_ranges {
        candidates.push(align_up(end.max(base), SNAPSHOT_ALIGNMENT)?);
    }
    candidates.sort_unstable();
    for &candidate in &candidates {
        let end = candidate.checked_add(len).ok_or_else(|| {
            RdbFileError::InvalidOperation("embedded snapshot end overflow".into())
        })?;
        if live_ranges
            .iter()
            .all(|&(start, live_end)| end <= start || candidate >= live_end)
        {
            return Ok(candidate);
        }
    }
    // The largest candidate starts past every live image, so it always fits.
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
        .ok_or_else(|| RdbFileError::InvalidOperation("embedded alignment overflow".into()))
}

/// Validate the WAL geometry recorded in the manifest and return the region
/// start. Shared by [`scan_wal`] and the writer path so both reject the same
/// malformed manifests.
fn wal_region_start_checked(open: &EmbeddedRdbOpen) -> RdbFileResult<Option<u64>> {
    let wal_start = open.manifest.wal_region_offset;
    let wal_end = wal_start
        .checked_add(open.manifest.wal_region_bytes)
        .ok_or_else(|| RdbFileError::InvalidOperation("embedded wal end overflow".into()))?;
    let append_boundary = open.manifest.wal_recovery_boundary;
    if append_boundary < wal_start || append_boundary > wal_end {
        return Err(RdbFileError::InvalidOperation(format!(
            "invalid embedded wal boundary {append_boundary}"
        )));
    }
    if open.manifest.wal_live_bytes > open.manifest.wal_region_bytes {
        return Err(RdbFileError::InvalidOperation(format!(
            "invalid embedded wal live bytes {}",
            open.manifest.wal_live_bytes
        )));
    }
    if open.manifest.wal_region_bytes == 0 {
        return Ok(None);
    }
    Ok(Some(wal_start))
}

/// Advance `open.manifest.wal_live_bytes` and `open.manifest.wal_recovery_boundary`
/// to cover any V3 single-barrier WAL frames committed past `selected_superblock`.
fn sync_open_with_v3_wal(file: &mut impl VfsFile, open: &mut EmbeddedRdbOpen) -> RdbFileResult<()> {
    let Some(wal_start) = wal_region_start_checked(open)? else {
        return Ok(());
    };
    let scan = scan_wal_with_file_mode(file, open, wal_start, false)?;
    if scan.valid_bytes > open.manifest.wal_live_bytes {
        let boundary = wal_boundary_after_live_bytes(open, scan.valid_bytes)?;
        open.manifest.wal_live_bytes = scan.valid_bytes;
        open.manifest.wal_recovery_boundary = boundary;
    }
    // A chain shorter than the published length lost confirmed frames, so it
    // is damage and never an interrupted commit.
    if scan.corrupt_tail_detected || scan.valid_bytes < open.manifest.wal_live_bytes {
        open.wal_damaged_at = Some(wal_boundary_after_live_bytes(open, scan.valid_bytes)?);
    } else if scan.incomplete_tail {
        open.ignored_wal_tail = Some(IgnoredWalTail {
            file_offset: open.manifest.wal_recovery_boundary,
            sequence: scan.next_sequence,
        });
    }
    Ok(())
}

/// Circular chunked reader over the embedded WAL ring starting at `live_start`.
/// Stops reading as soon as the V3 chain terminates so an empty or small WAL
/// reads at most one 4 KiB page even on a multi-MiB WAL reservation.
struct CircularWalReader<'a, F: VfsFile> {
    file: &'a mut F,
    wal_start: u64,
    region_bytes: u64,
    file_len: u64,
    relative: u64,
    remaining_cap: u64,
    buf: Vec<u8>,
}

impl<'a, F: VfsFile> CircularWalReader<'a, F> {
    fn new(file: &'a mut F, open: &EmbeddedRdbOpen, file_len: u64) -> RdbFileResult<Self> {
        let live_start = wal_live_start_relative(open)?;
        let region_bytes = open.manifest.wal_region_bytes;
        let max_bytes = region_bytes.min(file_len.saturating_sub(open.manifest.wal_region_offset));
        Ok(Self {
            file,
            wal_start: open.manifest.wal_region_offset,
            region_bytes,
            file_len,
            relative: live_start,
            remaining_cap: max_bytes,
            buf: Vec::new(),
        })
    }

    fn ensure_len(&mut self, needed: usize) -> RdbFileResult<bool> {
        while self.buf.len() < needed && self.remaining_cap > 0 {
            let chunk_target = if self.buf.is_empty() {
                WAL_SCAN_INITIAL_CHUNK_BYTES.max(needed)
            } else {
                WAL_SCAN_GROWTH_CHUNK_BYTES.max(needed - self.buf.len())
            };
            let to_read = (chunk_target as u64).min(self.remaining_cap);
            let mut left = to_read;
            while left > 0 {
                if self.relative == self.region_bytes {
                    self.relative = 0;
                }
                let offset = self.wal_start + self.relative;
                if offset >= self.file_len {
                    self.remaining_cap = 0;
                    break;
                }
                let contiguous = (self.region_bytes - self.relative)
                    .min(self.file_len - offset)
                    .min(left);
                if contiguous == 0 {
                    self.remaining_cap = 0;
                    break;
                }
                self.file.seek(SeekFrom::Start(offset))?;
                let start = self.buf.len();
                self.buf.resize(start + contiguous as usize, 0);
                self.file.read_exact(&mut self.buf[start..])?;
                self.relative += contiguous;
                self.remaining_cap -= contiguous;
                left -= contiguous;
            }
        }
        Ok(self.buf.len() >= needed)
    }
}

/// Scan the WAL through an already-open handle â€” see
/// [`EmbeddedRdbArtifact::open_inner_with_file`] for why the writer path
/// cannot open a second one.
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
    if file_len <= wal_start || open.manifest.wal_region_bytes == 0 {
        return Ok(WalScan {
            next_sequence: 1,
            ..WalScan::default()
        });
    }
    let sb_live_bytes = open.selected_superblock.wal_live_bytes as usize;
    let base_generation = open.selected_superblock.generation;
    let mut reader = CircularWalReader::new(file, open, file_len)?;
    if sb_live_bytes > 0 {
        let _ = reader.ensure_len(sb_live_bytes)?;
    }

    let mut scan = WalScan {
        next_sequence: 1,
        ..WalScan::default()
    };
    let mut cursor = 0usize;
    loop {
        let in_legacy_sb_prefix = cursor < sb_live_bytes;
        let min_header = if in_legacy_sb_prefix {
            LEGACY_WAL_FRAME_HEADER_BYTES
        } else {
            WAL_FRAME_HEADER_BYTES
        };
        if !reader.ensure_len(cursor + min_header)? {
            break;
        }
        let header_slice = &reader.buf[cursor..];
        if &header_slice[..WAL_FRAME_MAGIC.len()] != WAL_FRAME_MAGIC {
            break;
        }
        let version = u16::from_le_bytes(
            header_slice[WAL_FRAME_MAGIC.len()..WAL_FRAME_MAGIC.len() + 2]
                .try_into()
                .unwrap(),
        );
        if version == WAL_FRAME_VERSION {
            if !reader.ensure_len(cursor + WAL_FRAME_HEADER_BYTES)? {
                break;
            }
            let h = &reader.buf[cursor..cursor + WAL_FRAME_HEADER_BYTES];
            let header_len = u16::from_le_bytes(h[10..12].try_into().unwrap()) as usize;
            let frame_gen = u64::from_le_bytes(h[12..20].try_into().unwrap());
            let sequence = u64::from_le_bytes(h[20..28].try_into().unwrap());
            if header_len != WAL_FRAME_HEADER_BYTES
                || frame_gen != base_generation
                || sequence != scan.next_sequence
            {
                break;
            }
            let payload_len = u32::from_le_bytes(h[28..32].try_into().unwrap()) as usize;
            let Some(frame_end) = cursor
                .checked_add(WAL_FRAME_HEADER_BYTES)
                .and_then(|s| s.checked_add(payload_len))
            else {
                scan.incomplete_tail = true;
                break;
            };
            if !reader.ensure_len(frame_end)? {
                scan.incomplete_tail = true;
                break;
            }
            match decode_v3_wal_frame(&reader.buf, cursor, base_generation, &scan) {
                Some(frame) => {
                    if collect_payloads {
                        scan.payloads
                            .push(reader.buf[frame.payload_start..frame.end].to_vec());
                    }
                    scan.next_sequence = scan.next_sequence.saturating_add(1);
                    scan.previous_frame_crc = frame.frame_crc;
                    cursor = frame.end;
                    scan.valid_bytes = cursor as u64;
                }
                None => {
                    scan.incomplete_tail = true;
                    break;
                }
            }
        } else if in_legacy_sb_prefix {
            let limit = sb_live_bytes.min(reader.buf.len());
            let Some(frame) = decode_legacy_or_v2_wal_frame(&reader.buf[..limit], cursor, &scan)
            else {
                break;
            };
            if collect_payloads {
                scan.payloads
                    .push(reader.buf[frame.payload_start..frame.end].to_vec());
            }
            scan.next_sequence = scan.next_sequence.saturating_add(1);
            scan.previous_frame_crc = frame.frame_crc;
            cursor = frame.end;
            scan.valid_bytes = cursor as u64;
        } else {
            break;
        }
    }
    if scan.incomplete_tail
        && complete_frame_follows(&mut reader, cursor, base_generation, scan.next_sequence)?
    {
        scan.incomplete_tail = false;
        scan.corrupt_tail_detected = true;
    }
    Ok(scan)
}

/// Whether a complete frame of this generation lies beyond the damaged frame at
/// `damaged_at`. An append starts only after the previous one was synced, so
/// such a frame proves that the damaged one was durable before.
fn complete_frame_follows<F: VfsFile>(
    reader: &mut CircularWalReader<'_, F>,
    damaged_at: usize,
    base_generation: u64,
    damaged_sequence: u64,
) -> RdbFileResult<bool> {
    // Runs only on a damaged tail. A clean open still reads one page.
    while reader.ensure_len(reader.buf.len().saturating_add(WAL_SCAN_GROWTH_CHUNK_BYTES))? {}
    let bytes = reader.buf.as_slice();
    // An intact header gives the exact extent of the damaged payload. Skip it:
    // a stored value may itself contain bytes that look like a frame.
    let next_frame = v3_frame_end_from_intact_header(bytes, damaged_at)
        .unwrap_or(damaged_at + WAL_FRAME_HEADER_BYTES);
    let mut start = next_frame;
    while let Some(found) = bytes.get(start..).and_then(|rest| {
        rest.windows(WAL_FRAME_MAGIC.len())
            .position(|window| window == WAL_FRAME_MAGIC)
    }) {
        let candidate = start + found;
        // The rest of the region holds older values, which may look like a frame
        // too. Only this many commits fit between the damaged one and this one.
        let commits_between = ((candidate - next_frame) / WAL_FRAME_HEADER_BYTES) as u64;
        if standalone_v3_frame_sequence(bytes, candidate, base_generation).is_some_and(|sequence| {
            sequence > damaged_sequence && sequence - damaged_sequence - 1 <= commits_between
        }) {
            return Ok(true);
        }
        start = candidate + 1;
    }
    Ok(false)
}

fn v3_frame_end_from_intact_header(bytes: &[u8], start: usize) -> Option<usize> {
    let header = bytes.get(start..start.checked_add(WAL_FRAME_HEADER_BYTES)?)?;
    let stored = u32::from_le_bytes(header[40..44].try_into().ok()?);
    if stored != crc32(&header[..40]) {
        return None;
    }
    let payload_len = u32::from_le_bytes(header[28..32].try_into().ok()?) as usize;
    start
        .checked_add(WAL_FRAME_HEADER_BYTES)?
        .checked_add(payload_len)
}

/// Sequence of the V3 frame at `start` when both of its checksums hold, taking
/// its place in the chain from the frame itself.
fn standalone_v3_frame_sequence(bytes: &[u8], start: usize, base_generation: u64) -> Option<u64> {
    let header = bytes.get(start..start.checked_add(WAL_FRAME_HEADER_BYTES)?)?;
    if u16::from_le_bytes(header[8..10].try_into().ok()?) != WAL_FRAME_VERSION {
        return None;
    }
    let own_place = WalScan {
        next_sequence: u64::from_le_bytes(header[20..28].try_into().ok()?),
        previous_frame_crc: u32::from_le_bytes(header[36..40].try_into().ok()?),
        ..WalScan::default()
    };
    decode_v3_wal_frame(bytes, start, base_generation, &own_place).map(|_| own_place.next_sequence)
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
        .ok_or_else(|| RdbFileError::InvalidOperation("embedded wal boundary underflow".into()))
}

fn wal_live_start_relative(open: &EmbeddedRdbOpen) -> RdbFileResult<u64> {
    let append = wal_append_relative(open)?;
    let region = open.manifest.wal_region_bytes;
    if region == 0 {
        return Err(RdbFileError::InvalidOperation(
            "embedded wal region is empty".into(),
        ));
    }
    Ok((append + region - (open.manifest.wal_live_bytes % region)) % region)
}

fn wal_boundary_after_live_bytes(open: &EmbeddedRdbOpen, live_bytes: u64) -> RdbFileResult<u64> {
    if live_bytes > open.manifest.wal_region_bytes {
        return Err(RdbFileError::InvalidOperation(format!(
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
        .ok_or_else(|| RdbFileError::InvalidOperation("embedded wal boundary overflow".into()))
}

struct DecodedWalFrame {
    payload_start: usize,
    frame_crc: u32,
    end: usize,
}

fn decode_legacy_or_v2_wal_frame(
    bytes: &[u8],
    start: usize,
    scan: &WalScan,
) -> Option<DecodedWalFrame> {
    let remaining = bytes.len().checked_sub(start)?;
    if remaining < WAL_FRAME_MAGIC.len() {
        return None;
    }
    if &bytes[start..start + WAL_FRAME_MAGIC.len()] != WAL_FRAME_MAGIC {
        return None;
    }
    if remaining < WAL_FRAME_MAGIC.len() + 2 {
        return None;
    }
    let version_offset = start + WAL_FRAME_MAGIC.len();
    let version = u16::from_le_bytes(bytes[version_offset..version_offset + 2].try_into().ok()?);
    if version == WAL_FRAME_VERSION_V2 {
        decode_v2_wal_frame(bytes, start, scan)
    } else {
        decode_legacy_wal_frame(bytes, start)
    }
}

fn decode_v3_wal_frame(
    bytes: &[u8],
    start: usize,
    expected_base_generation: u64,
    scan: &WalScan,
) -> Option<DecodedWalFrame> {
    if bytes.len().checked_sub(start)? < WAL_FRAME_HEADER_BYTES {
        return None;
    }
    let header_len = u16::from_le_bytes(bytes[start + 10..start + 12].try_into().ok()?) as usize;
    if header_len != WAL_FRAME_HEADER_BYTES {
        return None;
    }
    let base_generation = u64::from_le_bytes(bytes[start + 12..start + 20].try_into().ok()?);
    if base_generation != expected_base_generation {
        return None;
    }
    let sequence = u64::from_le_bytes(bytes[start + 20..start + 28].try_into().ok()?);
    if sequence != scan.next_sequence {
        return None;
    }
    let payload_len = u32::from_le_bytes(bytes[start + 28..start + 32].try_into().ok()?) as usize;
    let payload_crc = u32::from_le_bytes(bytes[start + 32..start + 36].try_into().ok()?);
    let previous_frame_crc = u32::from_le_bytes(bytes[start + 36..start + 40].try_into().ok()?);
    if previous_frame_crc != scan.previous_frame_crc {
        return None;
    }
    let header_crc_offset = start + 40;
    let header_crc = u32::from_le_bytes(
        bytes[header_crc_offset..header_crc_offset + 4]
            .try_into()
            .ok()?,
    );
    let mut header_hasher = crc32fast::Hasher::new();
    header_hasher.update(&bytes[start..header_crc_offset]);
    if header_crc != header_hasher.clone().finalize() {
        return None;
    }
    let payload_start = start.checked_add(header_len)?;
    let end = payload_start.checked_add(payload_len)?;
    if end > bytes.len() {
        return None;
    }
    let mut payload_hasher = crc32fast::Hasher::new();
    payload_hasher.update(&bytes[payload_start..end]);
    if payload_hasher.clone().finalize() != payload_crc {
        return None;
    }
    header_hasher.update(&bytes[header_crc_offset..header_crc_offset + 4]);
    header_hasher.combine(&payload_hasher);
    Some(DecodedWalFrame {
        payload_start,
        frame_crc: header_hasher.finalize(),
        end,
    })
}

fn decode_v2_wal_frame(bytes: &[u8], start: usize, scan: &WalScan) -> Option<DecodedWalFrame> {
    if bytes.len().checked_sub(start)? < WAL_FRAME_V2_HEADER_BYTES {
        return None;
    }
    let header_len_offset = start + 10;
    let header_len = u16::from_le_bytes(
        bytes[header_len_offset..header_len_offset + 2]
            .try_into()
            .ok()?,
    ) as usize;
    if header_len != WAL_FRAME_V2_HEADER_BYTES {
        return None;
    }
    let sequence_offset = start + 12;
    let sequence = u64::from_le_bytes(
        bytes[sequence_offset..sequence_offset + 8]
            .try_into()
            .ok()?,
    );
    if sequence != scan.next_sequence {
        return None;
    }
    let payload_len_offset = start + 20;
    let payload_len = u32::from_le_bytes(
        bytes[payload_len_offset..payload_len_offset + 4]
            .try_into()
            .ok()?,
    ) as usize;
    let payload_crc_offset = start + 24;
    let payload_crc = u32::from_le_bytes(
        bytes[payload_crc_offset..payload_crc_offset + 4]
            .try_into()
            .ok()?,
    );
    let previous_frame_crc_offset = start + 28;
    let previous_frame_crc = u32::from_le_bytes(
        bytes[previous_frame_crc_offset..previous_frame_crc_offset + 4]
            .try_into()
            .ok()?,
    );
    if previous_frame_crc != scan.previous_frame_crc {
        return None;
    }
    let header_crc_offset = start + 32;
    let header_crc = u32::from_le_bytes(
        bytes[header_crc_offset..header_crc_offset + 4]
            .try_into()
            .ok()?,
    );
    if header_crc != crc32(&bytes[start..header_crc_offset]) {
        return None;
    }
    let payload_start = start.checked_add(header_len)?;
    let end = payload_start.checked_add(payload_len)?;
    if end > bytes.len() {
        return None;
    }
    if crc32(&bytes[payload_start..end]) != payload_crc {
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
    let payload_len_offset = start + WAL_FRAME_MAGIC.len();
    let payload_len = u32::from_le_bytes(
        bytes[payload_len_offset..payload_len_offset + 4]
            .try_into()
            .ok()?,
    ) as usize;
    let payload_crc_offset = payload_len_offset + 4;
    let payload_crc = u32::from_le_bytes(
        bytes[payload_crc_offset..payload_crc_offset + 4]
            .try_into()
            .ok()?,
    );
    let payload_start = start.checked_add(LEGACY_WAL_FRAME_HEADER_BYTES)?;
    let end = payload_start.checked_add(payload_len)?;
    if end > bytes.len() {
        return None;
    }
    if crc32(&bytes[payload_start..end]) != payload_crc {
        return None;
    }
    Some(DecodedWalFrame {
        payload_start,
        frame_crc: crc32(&bytes[start..end]),
        end,
    })
}

/// Append one frame to `out` and return its checksum, which the next frame
/// names. `write_payload` writes the payload in place and returns its hash.
fn append_wal_frame(
    out: &mut Vec<u8>,
    base_generation: u64,
    sequence: u64,
    previous_frame_crc: u32,
    write_payload: impl FnOnce(&mut Vec<u8>) -> std::io::Result<crc32fast::Hasher>,
) -> RdbFileResult<u32> {
    let start = out.len();
    let payload_start = start + WAL_FRAME_HEADER_BYTES;
    out.resize(payload_start, 0);
    let payload_hasher = write_payload(out)?;
    let payload_len = u32::try_from(out.len() - payload_start)
        .map_err(|_| RdbFileError::InvalidOperation("embedded wal payload too large".into()))?;
    let payload_crc = payload_hasher.clone().finalize();
    let mut header = Vec::with_capacity(WAL_FRAME_HEADER_BYTES);
    header.extend_from_slice(WAL_FRAME_MAGIC);
    header.extend_from_slice(&WAL_FRAME_VERSION.to_le_bytes());
    header.extend_from_slice(&(WAL_FRAME_HEADER_BYTES as u16).to_le_bytes());
    header.extend_from_slice(&base_generation.to_le_bytes());
    header.extend_from_slice(&sequence.to_le_bytes());
    header.extend_from_slice(&payload_len.to_le_bytes());
    header.extend_from_slice(&payload_crc.to_le_bytes());
    header.extend_from_slice(&previous_frame_crc.to_le_bytes());
    let mut header_hasher = crc32fast::Hasher::new();
    header_hasher.update(&header);
    let header_crc = header_hasher.clone().finalize();
    header.extend_from_slice(&header_crc.to_le_bytes());
    out[start..payload_start].copy_from_slice(&header);
    // Combine the 44-byte header CRC with the already-computed payload CRC so
    // `payload` is hashed once instead of twice; mathematically identical to
    // hashing the whole frame.
    header_hasher.update(&header_crc.to_le_bytes());
    header_hasher.combine(&payload_hasher);
    Ok(header_hasher.finalize())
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

    let checksum_offset = bytes.len() - CHECKSUM_LEN;
    let checksum = crc32(&bytes[..checksum_offset]);
    bytes[checksum_offset..].copy_from_slice(&checksum.to_le_bytes());
    Ok(bytes)
}

fn decode_superblock(copy_index: u8, bytes: &[u8]) -> RdbFileResult<EmbeddedRdbSuperblock> {
    if bytes.len() != EMBEDDED_RDB_SUPERBLOCK_SIZE as usize {
        return Err(RdbFileError::InvalidOperation(
            "invalid embedded superblock size".into(),
        ));
    }
    let checksum_offset = bytes.len() - CHECKSUM_LEN;
    let stored_checksum = u32::from_le_bytes(bytes[checksum_offset..].try_into().unwrap());
    let computed_checksum = crc32(&bytes[..checksum_offset]);
    if stored_checksum != computed_checksum {
        return Err(RdbFileError::InvalidOperation(
            "embedded superblock checksum mismatch".into(),
        ));
    }

    let mut cursor = 0usize;
    if take_bytes(bytes, &mut cursor, SUPERBLOCK_MAGIC.len())? != SUPERBLOCK_MAGIC {
        return Err(RdbFileError::InvalidOperation(
            "invalid embedded superblock magic".into(),
        ));
    }
    let version = take_u32(bytes, &mut cursor)?;
    if version != SUPERBLOCK_VERSION && version != LEGACY_SUPERBLOCK_VERSION {
        return Err(RdbFileError::InvalidOperation(format!(
            "unsupported embedded superblock version {version}"
        )));
    }
    let stored_copy_index = take_u8(bytes, &mut cursor)?;
    if stored_copy_index != copy_index {
        return Err(RdbFileError::InvalidOperation(
            "embedded superblock copy index mismatch".into(),
        ));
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

    let checksum_offset = bytes.len() - CHECKSUM_LEN;
    let checksum = crc32(&bytes[..checksum_offset]);
    bytes[checksum_offset..].copy_from_slice(&checksum.to_le_bytes());
    bytes
}

fn decode_manifest(bytes: &[u8]) -> RdbFileResult<EmbeddedRdbManifest> {
    let checksum_offset = bytes
        .len()
        .checked_sub(CHECKSUM_LEN)
        .ok_or_else(|| RdbFileError::InvalidOperation("embedded manifest too short".into()))?;
    let stored_checksum = u32::from_le_bytes(bytes[checksum_offset..].try_into().unwrap());
    let computed_checksum = crc32(&bytes[..checksum_offset]);
    if stored_checksum != computed_checksum {
        return Err(RdbFileError::InvalidOperation(
            "embedded manifest checksum mismatch".into(),
        ));
    }

    let mut cursor = 0usize;
    if take_bytes(bytes, &mut cursor, MANIFEST_MAGIC.len())? != MANIFEST_MAGIC {
        return Err(RdbFileError::InvalidOperation(
            "invalid embedded manifest magic".into(),
        ));
    }
    let version = take_u32(bytes, &mut cursor)?;
    if version != MANIFEST_VERSION && version != LEGACY_MANIFEST_VERSION {
        return Err(RdbFileError::InvalidOperation(format!(
            "unsupported embedded manifest version {version}"
        )));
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
    let checksum_offset = bytes.len() - CHECKSUM_LEN;
    u32::from_le_bytes(bytes[checksum_offset..].try_into().unwrap())
}

fn superblock_offset(copy_index: u8) -> RdbFileResult<u64> {
    match copy_index {
        0 => Ok(EMBEDDED_RDB_SUPERBLOCK_0_OFFSET),
        1 => Ok(EMBEDDED_RDB_SUPERBLOCK_1_OFFSET),
        _ => Err(RdbFileError::InvalidOperation(format!(
            "invalid embedded superblock copy index {copy_index}"
        ))),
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
        // Server integration tests link this crate without cfg(test). They
        // arm the fault after boot so recovery writes cannot fire it early.
        #[cfg(any(test, debug_assertions))]
        let configured = std::env::var(CRASH_INJECT_ENV).ok();
        #[cfg(not(any(test, debug_assertions)))]
        let configured = {
            static CONFIGURED: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
            CONFIGURED
                .get_or_init(|| std::env::var(CRASH_INJECT_ENV).ok())
                .as_deref()
        };
        #[cfg(any(test, debug_assertions))]
        let configured = configured.as_deref();
        if configured == Some(point) {
            std::process::exit(173);
        }
        if crate::buggify!(CRASH_INJECT_ENV, point) {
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
    let end = cursor.checked_add(len).ok_or_else(|| {
        RdbFileError::InvalidOperation("embedded artifact cursor overflow".into())
    })?;
    if end > bytes.len() {
        return Err(RdbFileError::InvalidOperation(
            "embedded artifact truncated".into(),
        ));
    }
    let value = &bytes[*cursor..end];
    *cursor = end;
    Ok(value)
}

fn take_u8(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u8> {
    Ok(take_bytes(bytes, cursor, 1)?[0])
}

fn take_u32(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u32> {
    Ok(u32::from_le_bytes(
        take_bytes(bytes, cursor, 4)?.try_into().unwrap(),
    ))
}

fn take_u64(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u64> {
    Ok(u64::from_le_bytes(
        take_bytes(bytes, cursor, 8)?.try_into().unwrap(),
    ))
}

fn take_u128(bytes: &[u8], cursor: &mut usize) -> RdbFileResult<u128> {
    Ok(u128::from_le_bytes(
        take_bytes(bytes, cursor, 16)?.try_into().unwrap(),
    ))
}

fn create_file(
    file: &mut impl VfsFile,
    path: &Path,
    snapshot: &[u8],
    created_at_unix_ms: u128,
) -> RdbFileResult<EmbeddedRdbOpen> {
    let wal_region_offset = EMBEDDED_RDB_MANIFEST_ZONE_END;
    let snapshot_offset = wal_region_offset + WAL_REGION_BYTES;
    let manifest = EmbeddedRdbManifest {
        version: MANIFEST_VERSION,
        wal_region_offset,
        wal_region_bytes: WAL_REGION_BYTES,
        wal_recovery_boundary: wal_region_offset,
        wal_live_bytes: 0,
        snapshot_offset,
        snapshot_bytes: snapshot.len() as u64,
        snapshot_checksum: crc32(snapshot),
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
        snapshot_checksum: crc32(snapshot),
        checksum: 0,
    };
    write_superblock_copy(file, &base)?;
    write_superblock_copy(
        file,
        &EmbeddedRdbSuperblock {
            copy_index: 1,
            generation: 2,
            ..base
        },
    )?;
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

/// Crash-safe physical compaction for an embedded single-file `.rdb` (`VACUUM FULL`).
///
/// Rewrites both superblock copies with the compact snapshot, shrinks any
/// temporarily expanded WAL region back to `WAL_REGION_BYTES` once neither
/// superblock references live WAL bytes, slides both copies to the front of
/// the file without ever overwriting a referenced superblock/snapshot, and
/// truncates the trailing dead bytes via `set_len`.
/// Publish the inactive manifest & superblock copy pointing at the already-durable
/// snapshot referenced by `open` (`wal_live_bytes = 0`), then truncate any unreachable
/// tail bytes past both copies. Avoids rewriting snapshot bytes on mirror passes.
fn mirror_superblock_to_existing_snapshot(
    file: &mut impl VfsFile,
    path: &Path,
    open: &EmbeddedRdbOpen,
    target_wal_region_bytes: Option<u64>,
) -> RdbFileResult<EmbeddedRdbOpen> {
    let wal_region_bytes = match target_wal_region_bytes {
        Some(target) => target.max(WAL_REGION_BYTES),
        None => open.manifest.wal_region_bytes,
    };
    let checkpoint_boundary = if wal_region_bytes < open.manifest.wal_region_bytes {
        open.manifest.wal_region_offset
    } else {
        open.manifest.wal_recovery_boundary
    };
    let mut manifest = EmbeddedRdbManifest {
        wal_region_bytes,
        wal_recovery_boundary: checkpoint_boundary,
        wal_live_bytes: 0,
        checksum: 0,
        ..open.manifest
    };
    let manifest_bytes = encode_manifest(manifest);
    let manifest_checksum = trailer_checksum(&manifest_bytes);
    manifest.checksum = manifest_checksum;

    let next_manifest_offset = inactive_manifest_offset(open.selected_superblock)?;
    write_at(file, next_manifest_offset, &manifest_bytes)?;
    crash_inject("snapshot_after_manifest_write");
    file.sync_data()?;
    crash_inject("snapshot_after_manifest_sync");

    let next_copy_index = if open.selected_superblock.copy_index == 0 {
        1
    } else {
        0
    };
    let mut next_superblock = EmbeddedRdbSuperblock {
        copy_index: next_copy_index,
        generation: open.selected_superblock.generation.saturating_add(1),
        manifest_offset: next_manifest_offset,
        manifest_len: manifest_bytes.len() as u64,
        manifest_checksum,
        wal_region_bytes,
        wal_recovery_boundary: checkpoint_boundary,
        wal_live_bytes: 0,
        snapshot_offset: open.manifest.snapshot_offset,
        snapshot_bytes: open.manifest.snapshot_bytes,
        snapshot_checksum: open.manifest.snapshot_checksum,
        checksum: 0,
        ..open.selected_superblock
    };
    let superblock_bytes = encode_superblock(next_superblock)?;
    next_superblock.checksum = trailer_checksum(&superblock_bytes);
    write_at(file, superblock_offset(next_copy_index)?, &superblock_bytes)?;
    crash_inject("snapshot_after_superblock_write");
    file.sync_all()?;

    let snapshot_end = open.manifest.snapshot_offset + open.manifest.snapshot_bytes;
    let retained_end = snapshot_end.max(open.manifest.wal_region_offset + wal_region_bytes);
    if file.file_len()? > retained_end {
        file.set_len(retained_end)?;
        file.sync_all()?;
    }
    Ok(EmbeddedRdbOpen {
        path: path.to_path_buf(),
        selected_superblock: next_superblock,
        manifest,
        ignored_wal_tail: None,
        wal_damaged_at: None,
    })
}

fn compact_snapshot_file(
    file: &mut impl VfsFile,
    path: &Path,
    snapshot: &[u8],
) -> RdbFileResult<EmbeddedRdbOpen> {
    // Pass 1: publish the compact snapshot keeping the current WAL region so
    // any in-flight recovery against the previous superblock stays intact.
    let mut open = checkpoint_file_with_options(file, path, snapshot, 0, true, None)?;
    // If the fallback superblock copy still points to live WAL bytes or an
    // older snapshot behind us, mirror copy B to the already-durable snapshot
    // (0 snapshot bytes rewritten) so neither copy references stale WAL bytes.
    let other_copy = if open.selected_superblock.copy_index == 0 {
        1
    } else {
        0
    };
    if read_superblock_copy(file, other_copy)?.is_some_and(|sb| {
        sb.wal_live_bytes > 0 || sb.snapshot_offset != open.manifest.snapshot_offset
    }) {
        open = mirror_superblock_to_existing_snapshot(file, path, &open, None)?;
    }

    // Slide the snapshot to the lowest aligned offset past `WAL_REGION_BYTES`
    // and mirror copy B once so trailing dead bytes truncate immediately.
    let aligned_snap = align_up(snapshot.len() as u64, SNAPSHOT_ALIGNMENT)?;
    let target_end = align_up(
        open.manifest
            .wal_region_offset
            .saturating_add(WAL_REGION_BYTES),
        SNAPSHOT_ALIGNMENT,
    )?
    .saturating_add(aligned_snap.saturating_mul(2))
    .saturating_add(SNAPSHOT_ALIGNMENT);

    for _ in 0..2 {
        let already_compact =
            open.manifest.wal_region_bytes <= WAL_REGION_BYTES && file.file_len()? <= target_end;
        if already_compact {
            break;
        }
        let front_start = align_up(
            open.manifest
                .wal_region_offset
                .saturating_add(WAL_REGION_BYTES),
            SNAPSHOT_ALIGNMENT,
        )?;
        if open.manifest.snapshot_offset == front_start
            && open.manifest.wal_region_bytes > WAL_REGION_BYTES
        {
            // Snapshot is already at the front; shrink WAL region via metadata mirror.
            open =
                mirror_superblock_to_existing_snapshot(file, path, &open, Some(WAL_REGION_BYTES))?;
            continue;
        }
        open = checkpoint_file_with_options(file, path, snapshot, 0, true, Some(WAL_REGION_BYTES))?;
        if file.file_len()? > target_end {
            open =
                mirror_superblock_to_existing_snapshot(file, path, &open, Some(WAL_REGION_BYTES))?;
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
    // When `force_publish` is true (e.g. VACUUM FULL compaction passes), we
    // always publish the new snapshot without comparing byte-for-byte against
    // the previous snapshot — avoid reading & CRC-verifying the old snapshot.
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
        WalScan {
            next_sequence: 1,
            ..WalScan::default()
        }
    } else {
        match wal_region_start_checked(&open)? {
            Some(wal_start) => scan_wal_with_file_mode(file, &open, wal_start, false)?,
            None => WalScan {
                next_sequence: 1,
                ..WalScan::default()
            },
        }
    };
    let checkpoint_boundary = if shrinking_wal {
        // Shrinking an empty WAL region resets the ring cursor to the start of the region.
        open.manifest.wal_region_offset
    } else {
        wal_boundary_after_live_bytes(&open, wal_scan.valid_bytes)?
    };
    // Nothing to publish when the WAL is empty, its region need not grow,
    // and the durable image already holds exactly these bytes. A close
    // used to checkpoint the same image two or three times, each a full
    // write plus fsyncs.
    if !force_publish
        && unchanged
        && wal_scan.valid_bytes == 0
        && wal_region_bytes == open.manifest.wal_region_bytes
    {
        return Ok(open);
    }
    let snapshot_offset = next_snapshot_offset(file, &open, wal_region_bytes, snapshot)?;
    let mut manifest = EmbeddedRdbManifest {
        wal_region_bytes,
        wal_recovery_boundary: checkpoint_boundary,
        wal_live_bytes: 0,
        snapshot_offset,
        snapshot_bytes: snapshot.len() as u64,
        snapshot_checksum,
        checksum: 0,
        ..open.manifest
    };
    let manifest_bytes = encode_manifest(manifest);
    let manifest_checksum = trailer_checksum(&manifest_bytes);
    manifest.checksum = manifest_checksum;

    // The image may land in a hole below a live snapshot, so only ever
    // extend here: shrinking before publish would cut a live image.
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

    // Publish the manifest into the slot the live superblock does NOT
    // reference, and make it durable before any superblock names it. Until
    // the superblock write below lands, the durable state still roots
    // through the old manifest slot, which these bytes never touched.
    let next_manifest_offset = inactive_manifest_offset(open.selected_superblock)?;
    write_at(file, next_manifest_offset, &manifest_bytes)?;
    crash_inject("snapshot_after_manifest_write");
    file.sync_data()?;
    crash_inject("snapshot_after_manifest_sync");

    let next_copy_index = if open.selected_superblock.copy_index == 0 {
        1
    } else {
        0
    };
    let mut next_superblock = EmbeddedRdbSuperblock {
        copy_index: next_copy_index,
        generation: open.selected_superblock.generation.saturating_add(1),
        manifest_offset: next_manifest_offset,
        manifest_len: manifest_bytes.len() as u64,
        manifest_checksum,
        wal_region_bytes,
        wal_recovery_boundary: checkpoint_boundary,
        wal_live_bytes: 0,
        snapshot_offset,
        snapshot_bytes: snapshot.len() as u64,
        snapshot_checksum,
        checksum: 0,
        ..open.selected_superblock
    };
    let superblock_bytes = encode_superblock(next_superblock)?;
    next_superblock.checksum = trailer_checksum(&superblock_bytes);
    write_at(file, superblock_offset(next_copy_index)?, &superblock_bytes)?;
    crash_inject("snapshot_after_superblock_write");
    file.sync_all()?;

    // Published: the two superblock copies now name this image and the
    // previous one. Anything past both (and past the WAL region) is
    // unreachable, so give it back instead of growing on every checkpoint.
    let retained_end = snapshot_end
        .max(open.manifest.snapshot_offset + open.manifest.snapshot_bytes)
        .max(open.manifest.wal_region_offset + wal_region_bytes);
    if file.file_len()? > retained_end {
        file.set_len(retained_end)?;
        file.sync_all()?;
    }
    Ok(EmbeddedRdbOpen {
        path: path.to_path_buf(),
        selected_superblock: next_superblock,
        manifest,
        ignored_wal_tail: None,
        wal_damaged_at: None,
    })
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
    // Overwriting an interrupted last frame is safe. Overwriting damage in the
    // middle of the log would destroy the confirmed commits after it.
    if wal_scan.valid_bytes != open.manifest.wal_live_bytes || wal_scan.corrupt_tail_detected {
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
        .ok_or_else(|| RdbFileError::InvalidOperation("embedded wal live bytes overflow".into()))?;
    if encoded_len > free_bytes {
        return Err(RdbFileError::InvalidOperation(
            "embedded wal region full".into(),
        ));
    }
    if !skip_readback
        && !snapshot_validated
        && read_valid_snapshot_reference(file, &open.manifest)?.is_none()
    {
        return Err(RdbFileError::ZoneUnrecoverable {
            zone: "snapshot",
            path: path.to_path_buf(),
        });
    }
    let base_generation = open.selected_superblock.generation;
    let mut sequence = wal_scan.next_sequence;
    let mut previous_frame_crc = wal_scan.previous_frame_crc;
    let mut encoded = Vec::with_capacity(encoded_len as usize);
    if merged_store_wal_payloads_len(payloads).is_some() {
        // One durability barrier confirms the whole append, so it shares one
        // frame. A complete later frame then always belongs to a later append,
        // and recovery can tell damage from an interrupted commit.
        previous_frame_crc = append_wal_frame(
            &mut encoded,
            base_generation,
            sequence,
            previous_frame_crc,
            |out| append_merged_store_wal_payloads(out, payloads),
        )?;
        sequence = sequence.saturating_add(1);
    } else {
        for payload in payloads {
            previous_frame_crc = append_wal_frame(
                &mut encoded,
                base_generation,
                sequence,
                previous_frame_crc,
                |out| {
                    out.extend_from_slice(payload);
                    let mut hash = crc32fast::Hasher::new();
                    hash.update(payload);
                    Ok(hash)
                },
            )?;
            sequence = sequence.saturating_add(1);
        }
    }
    debug_assert_eq!(encoded.len() as u64, encoded_len);
    let next_live_bytes = wal_scan.valid_bytes + encoded_len;
    let next_boundary = wal_boundary_after_live_bytes(&open, next_live_bytes)?;

    // Single-barrier V3 publication: write chained, base-generation-stamped
    // WAL frames directly into the preallocated circular WAL ring and issue
    // ONE durability barrier (`sync_data` / FUA write-through). Zero 4 KiB
    // alternate-superblock write and zero second `fdatasync` per commit.
    write_circular_wal_bytes(file, &open, &encoded)?;
    crash_inject("wal_after_frame_write");
    file.sync_data()?;
    crash_inject("wal_after_frame_sync");

    let mut next_open = open;
    next_open.manifest.wal_recovery_boundary = next_boundary;
    next_open.manifest.wal_live_bytes = next_live_bytes;
    // These frames overwrote the damaged one, if there was one.
    next_open.ignored_wal_tail = None;
    Ok(PublishedAppend {
        open: next_open,
        #[cfg(feature = "full")]
        generation: base_generation,
        #[cfg(feature = "full")]
        next_sequence: sequence,
        #[cfg(feature = "full")]
        previous_frame_crc,
        #[cfg(feature = "full")]
        valid_bytes: next_live_bytes,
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
        return Err(RdbFileError::InvalidOperation(format!(
            "embedded snapshot checksum mismatch: stored {:#010x}, computed {:#010x}",
            open.manifest.snapshot_checksum, checksum
        )));
    }
    if bytes.len() >= SNAPSHOT_MAGIC.len() && &bytes[..SNAPSHOT_MAGIC.len()] != SNAPSHOT_MAGIC {
        return Err(RdbFileError::InvalidOperation(
            "invalid embedded snapshot magic".into(),
        ));
    }
    Ok(Some(bytes))
}

fn write_superblock_copy(
    file: &mut impl VfsFile,
    superblock: &EmbeddedRdbSuperblock,
) -> RdbFileResult<()> {
    let _ = write_superblock_copy_checked(file, superblock)?;
    Ok(())
}

fn write_superblock_copy_checked(
    file: &mut impl VfsFile,
    superblock: &EmbeddedRdbSuperblock,
) -> RdbFileResult<u32> {
    let offset = superblock_offset(superblock.copy_index)?;
    let encoded = encode_superblock(*superblock)?;
    let checksum_offset = encoded.len() - CHECKSUM_LEN;
    let checksum = u32::from_le_bytes(
        encoded[checksum_offset..]
            .try_into()
            .expect("superblock checksum is 4 bytes"),
    );
    write_at(file, offset, &encoded)?;
    Ok(checksum)
}

#[cfg(test)]
mod startup_read_tests;
