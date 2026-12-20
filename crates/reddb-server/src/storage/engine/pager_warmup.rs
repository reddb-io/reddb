//! Serverless Cold-Start Working-Set Warmup Manifest (`M-19`).
//!
//! Persists a compact, CRC32-verified binary manifest (`<db>.warmup`) of up to
//! [`MAX_WARMUP_MANIFEST_PAGES`] hot `PageCache` page IDs on checkpoint `sync()`
//! (debounced) and graceful `Pager` shutdown (`Drop`). On cold open, `Pager`
//! validates the manifest (failing open / falling back safely on any corruption,
//! version mismatch, truncation, or page-count shrink) and pre-warms those pages
//! in ascending coalesced batches via `read_stream` (`io_uring` / `preadv`),
//! slashing cold-start first-query latency on `128 / 256 / 512 MiB` Serverless
//! & edge restarts.
//!
//! Controlled by the independent rollback switch `REDDB_DISABLE_WARMUP_MANIFEST=1`
//! and instrumented via `reddb_warmup_manifest_*` Prometheus `/metrics`.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use reddb_engine::storage::crc32::crc32;
use reddb_engine::storage::page::PAGE_SIZE;
use reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE;

/// Binary magic header (`RDWM` = RedDB Warmup Manifest).
pub(crate) const WARMUP_MANIFEST_MAGIC: &[u8; 4] = b"RDWM";
/// Current manifest format version.
pub(crate) const WARMUP_MANIFEST_VERSION: u16 = 1;
/// Header size in bytes (`magic[4] + version[2] + flags[2] + page_size[4] + db_page_count[4] + entry_count[4] + reserved[4]`).
pub(crate) const WARMUP_MANIFEST_HEADER_LEN: usize = 24;
/// Footer size in bytes (LE CRC32 over header + page IDs).
pub(crate) const WARMUP_MANIFEST_CRC_LEN: usize = 4;
/// Maximum hot pages persisted per database (`1024 * 16 KiB = 16 MiB` warm set, `4,124 B` manifest file).
pub(crate) const MAX_WARMUP_MANIFEST_PAGES: usize = 1024;
/// Hard file size cap read on cold open so corrupt/hostile files can never bloat startup memory.
pub(crate) const MAX_WARMUP_MANIFEST_BYTES: usize =
    WARMUP_MANIFEST_HEADER_LEN + MAX_WARMUP_MANIFEST_PAGES * 4 + WARMUP_MANIFEST_CRC_LEN;
/// Batched `read_stream` pre-warm chunk size (`64 * 16 KiB = 1 MiB` per coalesced pass).
pub(crate) const PREWARM_BATCH_PAGES: usize = 64;
/// Debounce window (seconds) for automatic `sync()`-triggered manifest refreshes.
pub(crate) const SYNC_MANIFEST_DEBOUNCE_SECS: u64 = 5;

// ============================================================================
// Rollback Switch (`REDDB_DISABLE_WARMUP_MANIFEST=1`) & Live Atomic Counters
// ============================================================================

#[cfg(test)]
static TEST_WARMUP_MANIFEST_OVERRIDE: std::sync::atomic::AtomicU8 =
    std::sync::atomic::AtomicU8::new(0);

#[cfg(test)]
static TEST_WARMUP_MANIFEST_OVERRIDE_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// Scoped test-only override for `REDDB_DISABLE_WARMUP_MANIFEST`.
#[cfg(test)]
pub(crate) struct ScopedWarmupManifestOverride {
    prev: u8,
}

#[cfg(test)]
impl ScopedWarmupManifestOverride {
    pub(crate) fn force(enabled: bool) -> Self {
        let val = if enabled { 2 } else { 1 };
        let prev = TEST_WARMUP_MANIFEST_OVERRIDE.swap(val, Ordering::SeqCst);
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for ScopedWarmupManifestOverride {
    fn drop(&mut self) {
        TEST_WARMUP_MANIFEST_OVERRIDE.store(self.prev, Ordering::SeqCst);
    }
}

#[cfg(test)]
pub(crate) fn warmup_manifest_override_lock() -> parking_lot::MutexGuard<'static, ()> {
    TEST_WARMUP_MANIFEST_OVERRIDE_LOCK.lock()
}

/// Returns `true` unless `REDDB_DISABLE_WARMUP_MANIFEST` is truthy (`1`, `true`, `yes`, `on`).
#[inline]
pub fn warmup_manifest_enabled() -> bool {
    #[cfg(test)]
    match TEST_WARMUP_MANIFEST_OVERRIDE.load(Ordering::SeqCst) {
        1 => return false,
        2 => return true,
        _ => {}
    }
    static DISABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    !*DISABLED.get_or_init(|| {
        std::env::var("REDDB_DISABLE_WARMUP_MANIFEST")
            .ok()
            .is_some_and(|raw| {
                matches!(
                    raw.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
    })
}

static WARMUP_MANIFEST_SAVES_TOTAL: AtomicU64 = AtomicU64::new(0);
static WARMUP_MANIFEST_LOADS_TOTAL: AtomicU64 = AtomicU64::new(0);
static WARMUP_MANIFEST_PAGES_PREWARMED_TOTAL: AtomicU64 = AtomicU64::new(0);
static WARMUP_MANIFEST_BYTES_PREWARMED_TOTAL: AtomicU64 = AtomicU64::new(0);
static WARMUP_MANIFEST_CORRUPT_FALLBACKS_TOTAL: AtomicU64 = AtomicU64::new(0);
static WARMUP_MANIFEST_LAST_PREWARM_US: AtomicU64 = AtomicU64::new(0);

/// Cumulative process-wide warmup manifest telemetry exported to `/metrics`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WarmupManifestStatsSnapshot {
    pub enabled: bool,
    pub saves_total: u64,
    pub loads_total: u64,
    pub pages_prewarmed_total: u64,
    pub bytes_prewarmed_total: u64,
    pub corrupt_fallbacks_total: u64,
    pub last_prewarm_us: u64,
}

pub fn warmup_manifest_stats_snapshot() -> WarmupManifestStatsSnapshot {
    WarmupManifestStatsSnapshot {
        enabled: warmup_manifest_enabled(),
        saves_total: WARMUP_MANIFEST_SAVES_TOTAL.load(Ordering::Relaxed),
        loads_total: WARMUP_MANIFEST_LOADS_TOTAL.load(Ordering::Relaxed),
        pages_prewarmed_total: WARMUP_MANIFEST_PAGES_PREWARMED_TOTAL.load(Ordering::Relaxed),
        bytes_prewarmed_total: WARMUP_MANIFEST_BYTES_PREWARMED_TOTAL.load(Ordering::Relaxed),
        corrupt_fallbacks_total: WARMUP_MANIFEST_CORRUPT_FALLBACKS_TOTAL.load(Ordering::Relaxed),
        last_prewarm_us: WARMUP_MANIFEST_LAST_PREWARM_US.load(Ordering::Relaxed),
    }
}

#[inline]
pub(crate) fn record_warmup_save() {
    WARMUP_MANIFEST_SAVES_TOTAL.fetch_add(1, Ordering::Relaxed);
}

#[inline]
pub(crate) fn record_warmup_load(pages: usize, elapsed_us: u64) {
    WARMUP_MANIFEST_LOADS_TOTAL.fetch_add(1, Ordering::Relaxed);
    WARMUP_MANIFEST_PAGES_PREWARMED_TOTAL.fetch_add(pages as u64, Ordering::Relaxed);
    WARMUP_MANIFEST_BYTES_PREWARMED_TOTAL.fetch_add(
        (pages as u64).saturating_mul(PAGE_SIZE as u64),
        Ordering::Relaxed,
    );
    WARMUP_MANIFEST_LAST_PREWARM_US.store(elapsed_us, Ordering::Relaxed);
}

#[inline]
pub(crate) fn record_warmup_corrupt_fallback() {
    WARMUP_MANIFEST_CORRUPT_FALLBACKS_TOTAL.fetch_add(1, Ordering::Relaxed);
}

// ============================================================================
// Path, Bounding, Binary Codec, & Atomic File I/O
// ============================================================================

/// Derive the warmup manifest sidecar path (`<db_path>.warmup`).
/// Distinct from retired phase-1/phase-3 durability sidecars.
pub fn warmup_manifest_path(db_path: &Path) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push(".warmup");
    PathBuf::from(os)
}

/// Bounded hot-page working-set cap derived from `PageCache` capacity:
/// up to 50% of cache slots, hard-capped at [`MAX_WARMUP_MANIFEST_PAGES`] (`16 MiB`).
#[inline]
pub(crate) fn warmup_page_cap(cache_capacity: usize) -> usize {
    (cache_capacity / 2).min(MAX_WARMUP_MANIFEST_PAGES)
}

/// Encode a sorted, deduplicated list of hot allocatable page IDs into the
/// compact CRC32-verified `RDWM` v1 binary manifest format.
pub(crate) fn encode_warmup_manifest(
    db_page_count: u32,
    encrypted: bool,
    page_ids: &[u32],
) -> Vec<u8> {
    let mut clean: Vec<u32> = page_ids
        .iter()
        .copied()
        .filter(|&id| id >= FIRST_ALLOCATABLE_PAGE && id < db_page_count)
        .collect();
    clean.sort_unstable();
    clean.dedup();
    if clean.len() > MAX_WARMUP_MANIFEST_PAGES {
        clean.truncate(MAX_WARMUP_MANIFEST_PAGES);
    }

    let flags: u16 = if encrypted { 1 } else { 0 };
    let total_len = WARMUP_MANIFEST_HEADER_LEN + clean.len() * 4 + WARMUP_MANIFEST_CRC_LEN;
    let mut buf = Vec::with_capacity(total_len);
    buf.extend_from_slice(WARMUP_MANIFEST_MAGIC);
    buf.extend_from_slice(&WARMUP_MANIFEST_VERSION.to_le_bytes());
    buf.extend_from_slice(&flags.to_le_bytes());
    buf.extend_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
    buf.extend_from_slice(&db_page_count.to_le_bytes());
    buf.extend_from_slice(&(clean.len() as u32).to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
    for id in clean {
        buf.extend_from_slice(&id.to_le_bytes());
    }
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    buf
}

/// Validation failure reason for a corrupt, truncated, or mismatched warmup manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WarmupDecodeError {
    TooShort,
    TooLarge,
    BadMagic,
    UnsupportedVersion,
    PageSizeMismatch,
    LengthMismatch,
    ChecksumMismatch,
    UnsortedOrOutOfRange,
}

/// Decode and verify an `RDWM` v1 binary manifest. Returns sorted unique page IDs.
pub(crate) fn decode_warmup_manifest(bytes: &[u8]) -> Result<Vec<u32>, WarmupDecodeError> {
    if bytes.len() < WARMUP_MANIFEST_HEADER_LEN + WARMUP_MANIFEST_CRC_LEN {
        return Err(WarmupDecodeError::TooShort);
    }
    if bytes.len() > MAX_WARMUP_MANIFEST_BYTES {
        return Err(WarmupDecodeError::TooLarge);
    }
    if &bytes[0..4] != WARMUP_MANIFEST_MAGIC {
        return Err(WarmupDecodeError::BadMagic);
    }
    let version = u16::from_le_bytes([bytes[4], bytes[5]]);
    if version != WARMUP_MANIFEST_VERSION {
        return Err(WarmupDecodeError::UnsupportedVersion);
    }
    let page_size = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
    if page_size != PAGE_SIZE {
        return Err(WarmupDecodeError::PageSizeMismatch);
    }
    let entry_count = u32::from_le_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]) as usize;
    if entry_count > MAX_WARMUP_MANIFEST_PAGES {
        return Err(WarmupDecodeError::TooLarge);
    }
    let expected_len = WARMUP_MANIFEST_HEADER_LEN + entry_count * 4 + WARMUP_MANIFEST_CRC_LEN;
    if bytes.len() != expected_len {
        return Err(WarmupDecodeError::LengthMismatch);
    }

    let payload_end = bytes.len() - WARMUP_MANIFEST_CRC_LEN;
    let stored_crc = u32::from_le_bytes([
        bytes[payload_end],
        bytes[payload_end + 1],
        bytes[payload_end + 2],
        bytes[payload_end + 3],
    ]);
    let computed_crc = crc32(&bytes[..payload_end]);
    if stored_crc != computed_crc {
        return Err(WarmupDecodeError::ChecksumMismatch);
    }

    let mut page_ids = Vec::with_capacity(entry_count);
    let mut prev: Option<u32> = None;
    for chunk in bytes[WARMUP_MANIFEST_HEADER_LEN..payload_end].chunks_exact(4) {
        let id = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        if id < FIRST_ALLOCATABLE_PAGE || prev.is_some_and(|p| id <= p) {
            return Err(WarmupDecodeError::UnsortedOrOutOfRange);
        }
        prev = Some(id);
        page_ids.push(id);
    }
    Ok(page_ids)
}

/// Atomically persist the encoded warmup manifest via unique temp file + rename.
pub(crate) fn write_warmup_manifest_atomic(db_path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    let dest = warmup_manifest_path(db_path);
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut tmp_os = dest.as_os_str().to_os_string();
    tmp_os.push(format!(".tmp.{}.{seq}", std::process::id()));
    let tmp = PathBuf::from(tmp_os);

    let mut f = fs::File::create(&tmp)?;
    f.write_all(bytes)?;
    f.flush()?;
    drop(f);
    // On Windows `rename` can fail if destination exists and is open; remove-then-rename
    // keeps best-effort atomic replacement working cleanly across Unix and Windows.
    if let Err(err) = fs::rename(&tmp, &dest) {
        #[cfg(windows)]
        {
            let _ = fs::remove_file(&dest);
            if fs::rename(&tmp, &dest).is_ok() {
                return Ok(());
            }
        }
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

/// Read the warmup manifest file if present, bounding file length before allocation.
/// Returns `Ok(None)` when the manifest does not exist.
pub(crate) fn read_warmup_manifest_bounded(
    db_path: &Path,
) -> Result<Option<Vec<u8>>, WarmupDecodeError> {
    let path = warmup_manifest_path(db_path);
    let meta = match fs::metadata(&path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(WarmupDecodeError::TooShort),
    };
    if meta.len() as usize > MAX_WARMUP_MANIFEST_BYTES {
        return Err(WarmupDecodeError::TooLarge);
    }
    match fs::read(&path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(WarmupDecodeError::TooShort),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::engine::page::PageType;
    use crate::storage::engine::pager::{Pager, PagerConfig};

    #[test]
    fn codec_round_trips_and_rejects_corrupt_truncated_and_unsorted_manifests() {
        let encoded = encode_warmup_manifest(500, false, &[120, 70, 90, 70, 3, 600, 88]);
        let decoded = decode_warmup_manifest(&encoded).expect("valid manifest");
        assert_eq!(decoded, vec![70, 88, 90, 120]);

        // Bit flip anywhere in header or payload fails CRC32.
        let mut flipped = encoded.clone();
        flipped[25] ^= 0x01;
        assert_eq!(
            decode_warmup_manifest(&flipped),
            Err(WarmupDecodeError::ChecksumMismatch)
        );

        // Truncated manifest fails safely.
        assert_eq!(
            decode_warmup_manifest(&encoded[..encoded.len() - 3]),
            Err(WarmupDecodeError::LengthMismatch)
        );

        // Bad magic fails safely.
        let mut bad_magic = encoded.clone();
        bad_magic[0] = b'X';
        assert_eq!(
            decode_warmup_manifest(&bad_magic),
            Err(WarmupDecodeError::BadMagic)
        );

        // Unsorted IDs with valid CRC fail validation.
        let mut unsorted = encoded.clone();
        unsorted[WARMUP_MANIFEST_HEADER_LEN..WARMUP_MANIFEST_HEADER_LEN + 4]
            .copy_from_slice(&120u32.to_le_bytes());
        unsorted[WARMUP_MANIFEST_HEADER_LEN + 4..WARMUP_MANIFEST_HEADER_LEN + 8]
            .copy_from_slice(&70u32.to_le_bytes());
        let payload_end = unsorted.len() - WARMUP_MANIFEST_CRC_LEN;
        let crc = crc32(&unsorted[..payload_end]);
        unsorted[payload_end..].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode_warmup_manifest(&unsorted),
            Err(WarmupDecodeError::UnsortedOrOutOfRange)
        );
    }

    #[test]
    fn pager_persists_hot_manifest_prewarms_cold_open_and_survives_corruption_and_rollback() {
        let _lock = warmup_manifest_override_lock();
        let dir = tempfile::tempdir().expect("warmup tempdir");
        let db_path = dir.path().join("serverless-warmup.rdb");

        let mut allocated = Vec::new();
        {
            let pager = Pager::open(
                &db_path,
                PagerConfig {
                    cache_size: 128,
                    ..Default::default()
                },
            )
            .expect("create pager");
            for i in 0..24u64 {
                let mut page = pager.allocate_page(PageType::BTreeLeaf).expect("alloc");
                let id = page.page_id();
                page.content_mut()[..8].copy_from_slice(&i.to_le_bytes());
                pager.write_page(id, page).expect("write");
                allocated.push(id);
            }
            pager.sync().expect("sync writes");
            // Touch a hot subset so SIEVE marks them visited.
            for &id in &allocated[..10] {
                let _ = pager.read_page(id).expect("warm read");
            }
            let saved = pager.persist_warmup_manifest();
            assert!(saved >= 10, "expected >= 10 hot pages saved, got {saved}");
        }
        assert!(warmup_manifest_path(&db_path).exists());

        // 1. Cold reopen pre-warms hot pages directly into PageCache via read_stream!
        let before = warmup_manifest_stats_snapshot();
        {
            let reopened = Pager::open(
                &db_path,
                PagerConfig {
                    cache_size: 128,
                    create: false,
                    ..Default::default()
                },
            )
            .expect("cold reopen with warmup manifest");
            let after = warmup_manifest_stats_snapshot();
            assert!(after.loads_total > before.loads_total);
            assert!(after.pages_prewarmed_total >= before.pages_prewarmed_total + 10);
            assert!(after.bytes_prewarmed_total > before.bytes_prewarmed_total);

            // First reads on hot working-set pages hit PageCache immediately (`was_hit == true`)!
            for (idx, &id) in allocated[..10].iter().enumerate() {
                let (page, was_hit) = reopened.read_page_observed(id).expect("prewarmed read");
                assert!(
                    was_hit,
                    "expected hot page {id} (idx {idx}) to be pre-warmed in PageCache on cold open"
                );
                assert_eq!(
                    u64::from_le_bytes(page.content()[..8].try_into().unwrap()),
                    idx as u64
                );
            }
        }

        // 2. Corrupt manifest triggers safe fallback without ever failing Pager::open!
        fs::write(warmup_manifest_path(&db_path), b"CORRUPTED_WARMUP_GARBAGE")
            .expect("corrupt manifest");
        let pre_corrupt = warmup_manifest_stats_snapshot();
        {
            let reopened = Pager::open(
                &db_path,
                PagerConfig {
                    cache_size: 128,
                    create: false,
                    read_only: true,
                    ..Default::default()
                },
            )
            .expect("open must succeed despite corrupt warmup manifest");
            assert!(
                warmup_manifest_stats_snapshot().corrupt_fallbacks_total
                    > pre_corrupt.corrupt_fallbacks_total
            );
            let page = reopened.read_page(allocated[0]).expect("fallback read");
            assert_eq!(
                u64::from_le_bytes(page.content()[..8].try_into().unwrap()),
                0
            );
        }

        // 3. Rollback switch (`REDDB_DISABLE_WARMUP_MANIFEST=1`) disables both save & load.
        let valid_bytes = encode_warmup_manifest(500, false, &allocated[..10]);
        write_warmup_manifest_atomic(&db_path, &valid_bytes).expect("restore valid manifest");
        {
            let _off = ScopedWarmupManifestOverride::force(false);
            let snap_pre = warmup_manifest_stats_snapshot();
            assert!(!snap_pre.enabled);
            let reopened = Pager::open(
                &db_path,
                PagerConfig {
                    cache_size: 128,
                    create: false,
                    ..Default::default()
                },
            )
            .expect("open with rollback switch");
            let (_, was_hit) = reopened
                .read_page_observed(allocated[0])
                .expect("cold read");
            assert!(!was_hit, "rollback switch must skip cold pre-warm");
            assert_eq!(reopened.persist_warmup_manifest(), 0);
            let snap_post = warmup_manifest_stats_snapshot();
            assert_eq!(snap_post.loads_total, snap_pre.loads_total);
            assert_eq!(snap_post.saves_total, snap_pre.saves_total);
        }
    }
}
