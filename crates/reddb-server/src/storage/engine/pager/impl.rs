use super::*;

pub(super) const BTRFS_SUPER_MAGIC: i64 = 0x9123_683e;
pub(super) const ZFS_SUPER_MAGIC: i64 = 0x2fc1_2fc1;
pub(super) const FS_NOCOW_FL: u64 = 0x0080_0000;

#[cfg(test)]
pub(super) const SUPERBLOCK_SLOT_SIZE: usize = reddb_file::PAGED_SUPERBLOCK_SLOT_SIZE;
#[cfg(test)]
pub(super) const SUPERBLOCK_ZONE_SIZE: usize = reddb_file::PAGED_SUPERBLOCK_ZONE_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CowFilesystemKind {
    Zfs,
    BtrfsDataCow,
    TestOverride,
}

pub(super) fn classify_cow_filesystem(
    fs_type: i64,
    mount_options: Option<&str>,
    inode_flags: Option<u64>,
) -> Option<CowFilesystemKind> {
    match fs_type {
        ZFS_SUPER_MAGIC => Some(CowFilesystemKind::Zfs),
        BTRFS_SUPER_MAGIC => {
            let mount_options = mount_options?;
            if mount_options.split(',').any(|option| option == "nodatacow") {
                return None;
            }

            let inode_flags = inode_flags?;
            if inode_flags & FS_NOCOW_FL != 0 {
                return None;
            }

            Some(CowFilesystemKind::BtrfsDataCow)
        }
        _ => None,
    }
}

#[cfg(target_os = "linux")]
fn linux_fstatfs_type(file: &File) -> Option<i64> {
    use std::mem::MaybeUninit;
    use std::os::fd::AsRawFd;

    let mut stat = MaybeUninit::<libc::statfs>::uninit();
    let rc = unsafe { libc::fstatfs(file.as_raw_fd(), stat.as_mut_ptr()) };
    if rc != 0 {
        return None;
    }
    let stat = unsafe { stat.assume_init() };
    // `statfs.f_type` is i32 on 32-bit glibc targets (armv7) and i64 on
    // 64-bit ones — widen explicitly so both compile.
    #[allow(clippy::unnecessary_cast)]
    Some(stat.f_type as i64)
}

#[cfg(target_os = "linux")]
fn linux_inode_flags(file: &File) -> Option<u64> {
    use std::os::fd::AsRawFd;

    let mut flags: libc::c_long = 0;
    let rc = unsafe { libc::ioctl(file.as_raw_fd(), libc::FS_IOC_GETFLAGS, &mut flags) };
    if rc != 0 {
        return None;
    }
    Some(flags as u64)
}

#[cfg(target_os = "linux")]
fn linux_mount_options_for_path(path: &Path) -> Option<String> {
    let path = path.canonicalize().ok()?;
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    parse_mountinfo_options_for_path(&mountinfo, &path)
}

#[cfg(target_os = "linux")]
pub(super) fn parse_mountinfo_options_for_path(mountinfo: &str, path: &Path) -> Option<String> {
    let mut best: Option<(usize, String)> = None;

    for line in mountinfo.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        if fields.len() < 10 {
            continue;
        }

        let Some(separator) = fields.iter().position(|field| *field == "-") else {
            continue;
        };
        if separator + 3 >= fields.len() || separator < 6 {
            continue;
        }

        let mount_point = mountinfo_unescape_path(fields[4]);
        if !path.starts_with(&mount_point) {
            continue;
        }

        let fs_type = fields[separator + 1];
        if fs_type != "btrfs" && fs_type != "zfs" {
            continue;
        }

        let mount_options = fields[5];
        let super_options = fields[separator + 3];
        let options = format!("{mount_options},{super_options}");
        let depth = mount_point.components().count();
        if best
            .as_ref()
            .map(|(best_depth, _)| depth > *best_depth)
            .unwrap_or(true)
        {
            best = Some((depth, options));
        }
    }

    best.map(|(_, options)| options)
}

#[cfg(target_os = "linux")]
fn mountinfo_unescape_path(value: &str) -> PathBuf {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let octal = &value[i + 1..i + 4];
            if let Ok(byte) = u8::from_str_radix(octal, 8) {
                out.push(byte);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }

    PathBuf::from(String::from_utf8_lossy(&out).into_owned())
}

impl Pager {
    /// Open or create a database file with an explicit PG 19 split
    /// `readahead_distance` / `combine_distance` cold-scan configuration.
    pub fn open_with_read_stream<P: AsRef<Path>>(
        path: P,
        config: PagerConfig,
        read_stream: reddb_file::read_stream::ReadStreamConfig,
    ) -> Result<Self, PagerError> {
        Self::open_inner(path, config, read_stream)
    }

    /// Open or create a database file
    pub fn open<P: AsRef<Path>>(path: P, config: PagerConfig) -> Result<Self, PagerError> {
        Self::open_inner(
            path,
            config,
            reddb_file::read_stream::ReadStreamConfig::new(8, 8, PAGE_SIZE),
        )
    }

    fn open_inner<P: AsRef<Path>>(
        path: P,
        mut config: PagerConfig,
        read_stream_cfg: reddb_file::read_stream::ReadStreamConfig,
    ) -> Result<Self, PagerError> {
        let path = path.as_ref().to_path_buf();
        let exists = path.exists();

        if !exists && !config.create {
            return Err(PagerError::InvalidDatabase(
                "Database does not exist".into(),
            ));
        }

        // ADR 0038 §4 phase 1 is a clean break: a store still carrying the
        // retired `rdb-hdr`/`rdb-meta` sidecars is never read by the engine.
        // The offline migration tool is the only path forward.
        if exists {
            if let Some(sidecar) = reddb_file::layout::retired::first_present_phase1_sidecar(&path)
            {
                return Err(PagerError::LegacySidecarStore { sidecar });
            }
        }

        if !exists && config.read_only {
            return Err(PagerError::InvalidDatabase(
                "Cannot create read-only database".into(),
            ));
        }

        // Open file
        // Note: create requires write access, so disable it for read-only mode
        let file = OpenOptions::new()
            .read(true)
            .write(!config.read_only)
            .create(config.create && !config.read_only)
            .open(&path)?;

        // gh-892: diagnostic probe of the filesystem block size. If the
        // compile-time 16 KiB PAGE_SIZE is not a multiple of the FS block
        // size, page writes straddle FS blocks and incur read-modify-write
        // amplification. Pure diagnostic — emitted once per open, never
        // mutates the page size. `blksize()` is the fstat `st_blksize`.
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if let Ok(meta) = file.metadata() {
                let fs_block_size = meta.blksize();
                if Self::page_size_misaligned_with_block(PAGE_SIZE, fs_block_size) {
                    tracing::warn!(
                        page_size = PAGE_SIZE,
                        fs_block_size,
                        path = %path.display(),
                        "database page size is not a multiple of the filesystem \
                         block size; page writes will straddle FS blocks \
                         (read-modify-write amplification). Diagnostic only — \
                         the page size is unchanged."
                    );
                }
            }
        }

        // Lock the same handle that performs page I/O. Windows byte-range
        // locks deny reads/writes through a separately opened handle even in
        // this process. The owned VFS handle holds the fence until it closes.
        #[cfg(target_os = "wasi")]
        let file_lock = reddb_file::embedded::try_lock_pager_file(&file, config.read_only);
        #[cfg(not(target_os = "wasi"))]
        let file_lock = if config.read_only {
            file.try_lock_shared()
        } else {
            file.try_lock()
        };
        file_lock.map_err(|_| PagerError::Locked)?;
        // Own lock release across both ordinary close and later open failures.
        let file = NativePagerFile::new(file);

        // ADR 0038 phase 3: the DWB sidecar is retired. When DWB is active,
        // the recovery frame is written to a reserved zone inside the data
        // file and fsynced before in-place page writes. A pre-existing sidecar
        // marks a legacy store that must go through the offline migration tool.
        //
        // gh-895: an explicit `double_write = false` request is honored only
        // when the already-open data file is proven to live on a filesystem
        // with atomic CoW page writes. Unknown and non-CoW filesystems fail
        // closed by keeping the in-file DWB zone enabled.
        if exists {
            if let Some(sidecar) =
                reddb_file::layout::retired::first_present_phase3_dwb_sidecar(&path)
            {
                return Err(PagerError::LegacySidecarStore { sidecar });
            }
        }
        if !config.double_write && !config.read_only {
            let skip_dwb_on_cow =
                Self::cow_filesystem_has_atomic_page_writes(&path, &file.0).is_some();
            if !skip_dwb_on_cow {
                tracing::warn!(
                    path = %path.display(),
                    "double_write=false requested, but the data file is not proven to be on \
                     ZFS or btrfs datacow; keeping the in-file double-write buffer enabled"
                );
                config.double_write = true;
            }
        }
        // A WAL full-page image cannot publish the generation of an in-file
        // recovery frame. Keep the pager's protection independent of the WAL
        // policy, including for Max and when another runtime changes tiers.
        let dwb_enabled = config.double_write && !config.read_only;

        let core = SharedPager::open_owned(
            file,
            path,
            SharedPagerConfig {
                disk_residency: config.disk_residency,
                cache_size: config.cache_size,
                read_only: config.read_only,
                verify_checksums: config.verify_checksums,
                double_write: dwb_enabled,
            },
            NativeWalBarrier::default(),
            !exists,
        )?;
        let mut pager = Self {
            core,
            config,
            encryption: None,
            read_stream: parking_lot::Mutex::new(reddb_file::read_stream::ReadStreamPlanner::new(
                read_stream_cfg,
            )),
            read_stream_distance: std::sync::atomic::AtomicUsize::new(1),
            read_executor: Mutex::new(reddb_file::read_stream::ReadStreamExecutor::new()),
            last_warmup_save_secs: std::sync::atomic::AtomicU64::new(0),
        };

        if exists {
            pager.bind_encryption_for_existing()?;
            let _ = pager.prewarm_from_manifest();
        } else {
            // Initialize new database
            pager.bind_encryption_for_new()?;
        }

        Ok(pager)
    }

    /// gh-892 diagnostic predicate: returns `true` when the database
    /// `page_size` is **not** an integer multiple of the filesystem's
    /// reported block size (`st_blksize`), i.e. `page_size % fs_block_size
    /// != 0`. A `fs_block_size` of `0` (probe unavailable / unknown) is
    /// treated as aligned so a missing probe never produces a warning.
    /// Pure function with no I/O so the warn decision is unit-testable.
    pub(crate) fn page_size_misaligned_with_block(page_size: usize, fs_block_size: u64) -> bool {
        fs_block_size != 0 && !(page_size as u64).is_multiple_of(fs_block_size)
    }

    #[cfg(test)]
    fn cow_filesystem_test_override() -> Option<bool> {
        match COW_ATOMIC_WRITE_TEST_OVERRIDE.load(Ordering::Relaxed) {
            1 => Some(true),
            2 => Some(false),
            _ => None,
        }
    }

    #[cfg(not(test))]
    fn cow_filesystem_test_override() -> Option<bool> {
        None
    }

    fn cow_filesystem_has_atomic_page_writes(
        path: &Path,
        file: &File,
    ) -> Option<CowFilesystemKind> {
        if let Some(allowed) = Self::cow_filesystem_test_override() {
            return allowed.then_some(CowFilesystemKind::TestOverride);
        }
        Self::probe_cow_filesystem(path, file)
    }

    #[cfg(target_os = "linux")]
    fn probe_cow_filesystem(path: &Path, file: &File) -> Option<CowFilesystemKind> {
        let fs_type = linux_fstatfs_type(file)?;
        match fs_type {
            ZFS_SUPER_MAGIC => Some(CowFilesystemKind::Zfs),
            BTRFS_SUPER_MAGIC => {
                let mount_options = linux_mount_options_for_path(path)?;
                let inode_flags = linux_inode_flags(file)?;
                classify_cow_filesystem(fs_type, Some(&mount_options), Some(inode_flags))
            }
            _ => None,
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn probe_cow_filesystem(_path: &Path, _file: &File) -> Option<CowFilesystemKind> {
        None
    }

    /// Inspect page 0 for the `RDBE` encryption marker, then resolve
    /// the (key, marker) matrix:
    ///
    /// | Marker | Key supplied | Result                              |
    /// |--------|--------------|-------------------------------------|
    /// | yes    | yes          | Bind encryptor; validate key        |
    /// | yes    | no           | `EncryptionRequired` (fail closed)  |
    /// | no     | yes          | `PlainDatabaseRefusesKey`           |
    /// | no     | no           | Plain pager — no binding needed     |
    fn bind_encryption_for_existing(&mut self) -> Result<(), PagerError> {
        if self.page_count().unwrap_or(0) == 0 {
            return self.bind_encryption_for_new();
        }
        let (_, image) = self.newest_superblock()?;
        let data = &image[..];
        let has_marker = reddb_file::paged_encryption_marker_present(data);

        let key = self.config.encryption.clone();
        match (has_marker, key) {
            (true, Some(key)) => {
                let header_bytes =
                    reddb_file::paged_encryption_header_bytes(data).ok_or_else(|| {
                        PagerError::InvalidDatabase("encryption header parse failed".to_string())
                    })?;
                let header = crate::storage::encryption::EncryptionHeader::from_bytes(header_bytes)
                    .map_err(|e| {
                        PagerError::InvalidDatabase(format!("encryption header parse failed: {e}"))
                    })?;
                if !header.validate(&key) {
                    return Err(PagerError::InvalidKey);
                }
                let encryptor = crate::storage::encryption::PageEncryptor::new(key);
                self.encryption = Some((encryptor, header));
                Ok(())
            }
            (true, None) => Err(PagerError::EncryptionRequired),
            (false, Some(_)) => Err(PagerError::PlainDatabaseRefusesKey),
            (false, None) => Ok(()),
        }
    }

    /// New DB: if a key is configured, write the marker + header to
    /// page 0 so subsequent opens detect encryption.
    fn bind_encryption_for_new(&mut self) -> Result<(), PagerError> {
        let Some(key) = self.config.encryption.clone() else {
            return Ok(());
        };
        let header = crate::storage::encryption::EncryptionHeader::new(&key);
        let encryptor = crate::storage::encryption::PageEncryptor::new(key);

        // Stamp the marker + header into the superblock zone if `initialize()`
        // has already published it.
        if self.page_count().unwrap_or(0) > 0 {
            let header_bytes = header.to_bytes();
            self.commit_superblock(|image| {
                reddb_file::write_paged_encryption_marker_and_header(image, &header_bytes)
                    .map_err(|err| PagerError::InvalidDatabase(err.to_string()))
            })?;
        }
        self.encryption = Some((encryptor, header));
        Ok(())
    }

    /// Open with default configuration
    pub fn open_default<P: AsRef<Path>>(path: P) -> Result<Self, PagerError> {
        Self::open(path, PagerConfig::default())
    }

    /// Read a page through the configured encryptor if any. Page 0
    /// is always returned plaintext (it carries the encryption marker
    /// + header). Callers that want raw cipher bytes can use
    ///   `read_page_no_checksum` directly.
    pub fn read_page_decrypted(&self, page_id: u32) -> Result<Page, PagerError> {
        if page_id == 0 || self.encryption.is_none() {
            return self.read_page(page_id);
        }
        let raw = self.read_page_no_checksum(page_id)?;
        let (enc, _) = self
            .encryption
            .as_ref()
            .expect("encryption presence checked above");
        let plaintext = enc
            .decrypt(page_id, raw.as_bytes())
            .map_err(|e| PagerError::InvalidDatabase(format!("decrypt page {page_id}: {e}")))?;
        let mut buf = [0u8; PAGE_SIZE];
        let n = plaintext.len().min(PAGE_SIZE);
        buf[..n].copy_from_slice(&plaintext[..n]);
        let page = Page::from_bytes(buf);
        reddb_engine::storage::pager_io::check_page_identity(&page, page_id)?;
        Ok(page)
    }

    /// Write a page through the configured encryptor if any. Page 0
    /// bypasses encryption and goes through the normal checksummed
    /// path. Encrypted pages skip the checksum update because
    /// AES-GCM's authentication tag is the integrity guarantee.
    pub fn write_page_encrypted(&self, page_id: u32, page: Page) -> Result<(), PagerError> {
        if page_id == 0 || self.encryption.is_none() {
            return self.write_page(page_id, page);
        }
        reddb_engine::storage::pager_io::check_page_identity(&page, page_id)?;
        // Canonical per-page envelope overhead (nonce + GCM tag),
        // owned by reddb-io-crypto (#1053, ADR 0054).
        const OVERHEAD: usize = crate::storage::encryption::page_encryptor::OVERHEAD;
        let plaintext_len = PAGE_SIZE - OVERHEAD;
        let plaintext = &page.as_bytes()[..plaintext_len];
        let (enc, _) = self
            .encryption
            .as_ref()
            .expect("encryption presence checked above");
        let ciphertext = enc.encrypt(page_id, plaintext);
        debug_assert_eq!(ciphertext.len(), PAGE_SIZE);
        let mut buf = [0u8; PAGE_SIZE];
        buf.copy_from_slice(&ciphertext);
        let cipher_page = Page::from_bytes(buf);
        self.write_page_no_checksum(page_id, cipher_page)
    }

    /// Attach a WAL writer to enforce WAL-first flush ordering.
    ///
    /// After this call, [`Pager::flush`] computes the maximum
    /// `header.lsn` over all dirty pages and calls
    /// `WalWriter::flush_until(max_lsn)` before any page is written
    /// to the data file. This is the postgres rule: a page on disk
    /// implies its WAL record is already durable on disk.
    ///
    /// Cold checksummed reads with a nonzero page LSN beyond the completed
    /// checkpoint also require this durable WAL authority. LSN-zero pages
    /// remain protected by DWB and do not need an attached writer.
    pub fn set_wal_writer(&self, wal: Arc<Mutex<crate::storage::wal::writer::WalWriter>>) {
        let mut slot = self
            .core
            .wal_barrier()
            .0
            .write()
            .unwrap_or_else(|p| p.into_inner());
        *slot = Some(wal);
    }

    /// Detach the WAL writer (test / shutdown path).
    pub fn clear_wal_writer(&self) {
        let mut slot = self
            .core
            .wal_barrier()
            .0
            .write()
            .unwrap_or_else(|p| p.into_inner());
        *slot = None;
    }

    /// Has a WAL writer been attached?
    pub fn has_wal_writer(&self) -> bool {
        self.core
            .wal_barrier()
            .0
            .read()
            .map(|s| s.is_some())
            .unwrap_or(false)
    }

    /// Install an ownership recorder while all other mutators are fenced.
    #[allow(dead_code)] // Used when ownership recovery is activated.
    pub(crate) fn install_ownership_recorder(
        &self,
        recorder: Arc<dyn super::PageOwnershipRecorder>,
    ) -> std::io::Result<()> {
        let mut slot = self
            .core
            .wal_barrier()
            .1
            .write()
            .map_err(|_| std::io::Error::other("ownership recorder lock poisoned"))?;
        if slot.is_some() {
            return Err(std::io::Error::other(
                "ownership recorder already installed",
            ));
        }
        *slot = Some(recorder);
        Ok(())
    }

    /// Remove the recorder after allocator copies and journal completion are
    /// durable, while other mutators remain fenced.
    pub(crate) fn clear_ownership_recorder(&self) -> std::io::Result<()> {
        let mut slot = self
            .core
            .wal_barrier()
            .1
            .write()
            .map_err(|_| std::io::Error::other("ownership recorder lock poisoned"))?;
        if slot.take().is_none() {
            return Err(std::io::Error::other("ownership recorder is not installed"));
        }
        Ok(())
    }

    /// Configure PG 19 split `readahead_distance` / `combine_distance` cold-scan
    /// tuning (typically sourced from `AutoTuningPlan::read_stream_config`).
    pub fn configure_read_stream(&self, config: reddb_file::read_stream::ReadStreamConfig) {
        let mut planner = self.read_stream.lock();
        planner.reconfigure(config);
        self.read_stream_distance.store(
            planner.current_distance(),
            std::sync::atomic::Ordering::Release,
        );
    }

    /// Dynamically adjust the live lookahead ceiling (e.g., halving under
    /// `HardwarePosture::Yielding` PSI contention) without dropping scan state.
    pub fn set_readahead_ceiling(&self, max_pages: usize) {
        let mut planner = self.read_stream.lock();
        planner.set_max_readahead_distance(max_pages);
        self.read_stream_distance.store(
            planner.current_distance(),
            std::sync::atomic::Ordering::Release,
        );
    }

    /// Record a hot buffer-pool hit so adaptive lookahead decays smoothly (`d/2`,
    /// min `1`) and avoids wasted prefetch syscalls on resident working sets.
    pub fn record_read_stream_hit(&self) {
        let mut planner = self.read_stream.lock();
        let distance = planner.record_hit();
        self.read_stream_distance
            .store(distance, std::sync::atomic::Ordering::Release);
    }

    /// Snapshot current read-stream planner state and OS batching counters.
    pub fn read_stream_snapshot(&self) -> reddb_file::read_stream::ReadStreamSnapshot {
        let planner = self.read_stream.lock();
        let exec = self
            .read_executor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        planner.snapshot(Some(&exec))
    }

    /// Issue an adaptive, coalesced OS read-ahead hint under the shared file read lock.
    ///
    /// Consecutive sequential hints ramp lookahead exponentially (`1 -> 2 -> 4 -> ...`
    /// up to `readahead_distance`) while coalescing contiguous pages into `<= 128 KiB`
    /// runs; random jumps immediately decay back to a single-page hint (`distance = 1`).
    /// A page in the page cache needs no hint: scans ask for one per leaf.
    pub fn prefetch_hint(&self, page_id: u32) {
        if self.core.page_is_cached(page_id) {
            return;
        }
        let max_pages = self
            .page_count()
            .ok()
            .map(|total| total.saturating_sub(page_id) as usize)
            .unwrap_or(1)
            .max(1);
        let runs = {
            let mut planner = self.read_stream.lock();
            let distance = planner.record_miss(u64::from(page_id));
            self.read_stream_distance
                .store(distance, std::sync::atomic::Ordering::Release);
            planner.plan_sequential_runs(u64::from(page_id), max_pages)
        };
        if runs.is_empty() {
            return;
        }
        let mut exec = self
            .read_executor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _ = self.core.with_file_shared(|file| {
            super::super::prefetch::prefetch_runs_with_executor(
                &mut exec, &file.0, &runs, PAGE_SIZE,
            )
        });
    }

    /// Issue a batched, coalesced prefetch for an explicit lookahead list of
    /// upcoming page IDs (e.g., B-tree leaf chain or bitmap scan), respecting
    /// both `readahead_distance` and `combine_distance`.
    pub fn prefetch_pages(&self, page_ids: &[u32]) {
        if page_ids.is_empty() {
            return;
        }
        let pages_u64: Vec<u64> = page_ids.iter().map(|&id| u64::from(id)).collect();
        let runs = {
            let mut planner = self.read_stream.lock();
            let distance = planner.record_miss(pages_u64[0]);
            self.read_stream_distance
                .store(distance, std::sync::atomic::Ordering::Release);
            planner.plan_lookahead_runs(&pages_u64)
        };
        if runs.is_empty() {
            return;
        }
        let mut exec = self
            .read_executor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _ = self.core.with_file_shared(|file| {
            super::super::prefetch::prefetch_runs_with_executor(
                &mut exec, &file.0, &runs, PAGE_SIZE,
            )
        });
    }

    /// Read a batch of pages in input order using coalesced contiguous runs
    /// (`io_uring` `IORING_OP_READ` -> `preadv` -> portable fallback), capped at
    /// `combine_distance` (`<= 128 KiB`).
    ///
    /// Automatically falls back to per-page [`Self::read_page_decrypted`] when
    /// page encryption or uncommitted dirty pages are present so readers never
    /// observe stale on-disk bytes.
    pub fn read_pages_coalesced(&self, page_ids: &[u32]) -> Result<Vec<Page>, PagerError> {
        if page_ids.is_empty() {
            return Ok(Vec::new());
        }
        let total_pages = self.page_count()?;
        for &id in page_ids {
            if id >= total_pages {
                return Err(PagerError::PageNotFound(id));
            }
        }
        if self.encryption.is_some() || self.dirty_page_count() > 0 {
            let mut pages = Vec::with_capacity(page_ids.len());
            for &id in page_ids {
                pages.push(self.read_page_decrypted(id)?);
            }
            return Ok(pages);
        }

        let stream_cfg = {
            let mut planner = self.read_stream.lock();
            for &id in page_ids {
                planner.record_miss(u64::from(id));
            }
            self.read_stream_distance.store(
                planner.current_distance(),
                std::sync::atomic::Ordering::Release,
            );
            planner.config()
        };
        let raw_pages = {
            let mut exec = self
                .read_executor
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.core.with_file_shared(|file| {
                super::super::prefetch::read_pages_coalesced_raw(
                    &mut exec, &file.0, page_ids, stream_cfg,
                )
            })??
        };
        let mut pages = Vec::with_capacity(raw_pages.len());
        for (&id, raw) in page_ids.iter().zip(raw_pages) {
            let arr: [u8; PAGE_SIZE] = raw.try_into().map_err(|_| {
                PagerError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("short coalesced read for page {id}"),
                ))
            })?;
            let page = Page::from_bytes(arr);
            if self.config.verify_checksums {
                page.verify_checksum()?;
            }
            pages.push(page);
        }
        Ok(pages)
    }

    /// Flush and fsync all dirty pages to disk, then refresh the cold-start
    /// working-set warmup manifest (`<db>.warmup`) when due (debounced to
    /// [`crate::storage::engine::pager_warmup::SYNC_MANIFEST_DEBOUNCE_SECS`]).
    pub fn sync(&self) -> Result<(), PagerError> {
        self.core.sync()?;
        self.persist_warmup_manifest_if_due();
        Ok(())
    }

    fn persist_warmup_manifest_if_due(&self) {
        use crate::storage::engine::pager_warmup::{
            warmup_manifest_enabled, SYNC_MANIFEST_DEBOUNCE_SECS,
        };
        if self.config.read_only || !warmup_manifest_enabled() {
            return;
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
            .max(1);
        let prev = self
            .last_warmup_save_secs
            .load(std::sync::atomic::Ordering::Relaxed);
        if prev != 0 && now.saturating_sub(prev) < SYNC_MANIFEST_DEBOUNCE_SECS {
            return;
        }
        let _ = self.persist_warmup_manifest();
    }

    /// Persist up to `warmup_page_cap(cache_capacity)` hot resident page IDs
    /// into `<db>.warmup` atomically so cold restarts pre-warm sequentially
    /// via `read_stream`. Returns the number of page IDs written (`0` on
    /// read-only, disabled via `REDDB_DISABLE_WARMUP_MANIFEST=1`, or empty cache).
    pub fn persist_warmup_manifest(&self) -> usize {
        use crate::storage::engine::pager_warmup::{
            encode_warmup_manifest, record_warmup_save, warmup_manifest_enabled, warmup_page_cap,
            write_warmup_manifest_atomic,
        };
        if self.config.read_only || !warmup_manifest_enabled() {
            return 0;
        }
        let cap = warmup_page_cap(self.cache_capacity());
        if cap == 0 {
            return 0;
        }
        let total_pages = self.page_count().unwrap_or(0);
        let ids = self.core.hot_page_ids(cap);
        if ids.is_empty() {
            return 0;
        }
        let encoded = encode_warmup_manifest(total_pages, self.encryption.is_some(), &ids);
        if write_warmup_manifest_atomic(self.path(), &encoded).is_ok() {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs())
                .max(1);
            self.last_warmup_save_secs
                .store(now, std::sync::atomic::Ordering::Relaxed);
            record_warmup_save();
            ids.len()
        } else {
            0
        }
    }

    /// Pre-warm the hot working set recorded in `<db>.warmup` on cold open
    /// using batched `read_stream` coalesced I/O (`io_uring` / `preadv`).
    ///
    /// Fails open on missing, corrupt, truncated, or mismatched manifests so
    /// warmup hints can never break `Pager::open` or weaken page checksum/LSN
    /// verification.
    pub fn prewarm_from_manifest(&self) -> usize {
        use crate::storage::engine::pager_warmup::{
            decode_warmup_manifest, read_warmup_manifest_bounded, record_warmup_corrupt_fallback,
            record_warmup_load, warmup_manifest_enabled, warmup_page_cap, PREWARM_BATCH_PAGES,
        };
        if !warmup_manifest_enabled() {
            return 0;
        }
        let cap = warmup_page_cap(self.cache_capacity());
        if cap == 0 {
            return 0;
        }
        let bytes = match read_warmup_manifest_bounded(self.path()) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return 0,
            Err(reason) => {
                record_warmup_corrupt_fallback();
                tracing::warn!(
                    path = %self.path().display(),
                    ?reason,
                    "ignoring unreadable cold-start warmup manifest; continuing cold open"
                );
                return 0;
            }
        };
        let mut page_ids = match decode_warmup_manifest(&bytes) {
            Ok(ids) => ids,
            Err(reason) => {
                record_warmup_corrupt_fallback();
                tracing::warn!(
                    path = %self.path().display(),
                    ?reason,
                    "ignoring corrupt cold-start warmup manifest; continuing cold open"
                );
                return 0;
            }
        };
        let total_pages = self.page_count().unwrap_or(0);
        page_ids.retain(|&id| {
            id >= reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE && id < total_pages
        });
        if page_ids.len() > cap {
            page_ids.truncate(cap);
        }
        if page_ids.is_empty() {
            return 0;
        }

        let start = std::time::Instant::now();
        let stream_cfg = self.read_stream.lock().config();
        let mut warmup_exec = reddb_file::read_stream::ReadStreamExecutor::new();
        if self.encryption.is_some() {
            // Encrypted databases store authenticated ciphertext on disk; issue
            // coalesced OS page-cache prefetch without bypassing per-page AEAD
            // or perturbing query-time `read_stream` telemetry counters.
            let pages_u64: Vec<u64> = page_ids.iter().map(|&id| u64::from(id)).collect();
            let planner = reddb_file::read_stream::ReadStreamPlanner::new(stream_cfg);
            let runs = planner.plan_lookahead_runs(&pages_u64);
            if !runs.is_empty() {
                let _ = self.core.with_file_shared(|file| {
                    super::super::prefetch::prefetch_runs_with_executor(
                        &mut warmup_exec,
                        &file.0,
                        &runs,
                        PAGE_SIZE,
                    )
                });
            }
            let elapsed_us = start.elapsed().as_micros() as u64;
            record_warmup_load(page_ids.len(), elapsed_us);
            return page_ids.len();
        }

        let mut installed = 0usize;
        for chunk in page_ids.chunks(PREWARM_BATCH_PAGES) {
            let read_result = self.core.with_file_shared(|file| {
                super::super::prefetch::read_pages_coalesced_raw(
                    &mut warmup_exec,
                    &file.0,
                    chunk,
                    stream_cfg,
                )
            });
            let Ok(Ok(raw_pages)) = read_result else {
                break;
            };
            for (&id, raw) in chunk.iter().zip(raw_pages) {
                if let Ok(arr) = <[u8; PAGE_SIZE]>::try_from(raw) {
                    if self.core.install_prewarmed_page(id, arr) {
                        installed += 1;
                    }
                }
            }
        }
        if installed > 0 {
            let elapsed_us = start.elapsed().as_micros() as u64;
            record_warmup_load(installed, elapsed_us);
        }
        installed
    }

    #[cfg(test)]
    fn dwb_path(path: &Path) -> PathBuf {
        reddb_file::layout::pager_dwb_shadow_path(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn versioned(id: u32, version: u64) -> Page {
        let mut page = Page::new(PageType::BTreeLeaf, id);
        page.content_mut()[..8].copy_from_slice(&version.to_le_bytes());
        page
    }

    fn version(page: &Page) -> u64 {
        u64::from_le_bytes(page.content()[..8].try_into().expect("version"))
    }

    #[test]
    fn a_failed_final_sync_stops_later_writes() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let pager = Pager::open(
            directory.path().join("data.rdb"),
            PagerConfig {
                double_write: false,
                ..Default::default()
            },
        )
        .expect("pager");
        let id = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate")
            .page_id();
        pager.write_page(id, versioned(id, 1)).expect("write");
        pager.sync().expect("publish");

        // Only the page is dirty now, so the sync at the end is the only one.
        pager.write_page(id, versioned(id, 2)).expect("write");
        crate::storage::engine::pager::test_fail_pager_sync_after(0);
        let error = pager.sync().expect_err("the injected failure is reported");
        assert!(error.to_string().contains("injected pager"), "{error}");

        // The system may have dropped the page: a sync that succeeds now would
        // confirm a page that is not on disk.
        assert!(pager.check_writeback_available().is_err());
        assert!(pager.write_page(id, versioned(id, 3)).is_err());
        assert!(pager.sync().is_err());
    }

    #[test]
    fn a_failed_header_sync_stops_later_writes() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let pager = Pager::open(
            directory.path().join("data.rdb"),
            PagerConfig {
                double_write: false,
                ..Default::default()
            },
        )
        .expect("pager");
        let first = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate")
            .page_id();
        pager.write_page(first, versioned(first, 1)).expect("write");
        pager.sync().expect("publish");

        // A new page changes the header too. Its sync comes after the page and
        // is the only one, so it stands for both.
        let second = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate")
            .page_id();
        pager
            .write_page(second, versioned(second, 2))
            .expect("write");
        crate::storage::engine::pager::test_fail_pager_sync_after(0);
        let error = pager.sync().expect_err("the injected failure is reported");
        assert!(error.to_string().contains("injected pager"), "{error}");

        assert!(pager.check_writeback_available().is_err());
        assert!(pager.write_page(second, versioned(second, 3)).is_err());
        assert!(pager.sync().is_err());
    }

    #[test]
    fn a_miss_reads_the_published_page_while_another_thread_holds_the_epoch() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("data.rdb");
        let writer = Pager::open(&path, Default::default()).expect("pager");
        let id = writer
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate")
            .page_id();
        writer.write_page(id, versioned(id, 7)).expect("write");
        writer.sync().expect("publish");
        drop(writer);

        // A fresh pager has nothing cached, so the read below is a miss.
        let pager = Arc::new(
            Pager::open(
                &path,
                PagerConfig {
                    create: false,
                    ..Default::default()
                },
            )
            .expect("reopen"),
        );
        let epoch = pager.lock_ownership_mutations();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let reader_pager = Arc::clone(&pager);
        let reader = std::thread::spawn(move || {
            done_tx
                .send(reader_pager.read_page(id).map(|page| version(&page)))
                .expect("signal read");
        });
        let read = done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("a reader waited for another thread's ownership epoch");
        assert_eq!(read.expect("read"), 7);
        drop(epoch);
        reader.join().expect("reader");
    }

    #[test]
    fn a_miss_outside_the_epoch_never_misses_a_finished_write() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

        let directory = tempfile::tempdir().expect("temporary directory");
        let pager = Arc::new(
            Pager::open(
                directory.path().join("data.rdb"),
                PagerConfig {
                    cache_size: 1,
                    ..Default::default()
                },
            )
            .expect("pager"),
        );
        // Several cache generations, so every round of writes evicts dirty
        // images whose only copy is then on its way to the file.
        let ids: Vec<u32> = (0..pager.cache_capacity() * 4)
            .map(|_| {
                pager
                    .allocate_page(PageType::BTreeLeaf)
                    .expect("allocate")
                    .page_id()
            })
            .collect();
        for &id in &ids {
            pager.write_page(id, versioned(id, 0)).expect("seed");
        }
        pager.sync().expect("publish");

        let written: Arc<Vec<AtomicU64>> =
            Arc::new(ids.iter().map(|_| AtomicU64::new(0)).collect());
        let done = Arc::new(AtomicBool::new(false));
        let reads = Arc::new(AtomicU64::new(0));
        let readers: Vec<_> = (0..3)
            .map(|reader| {
                let (pager, ids, written, done, reads) = (
                    Arc::clone(&pager),
                    ids.clone(),
                    Arc::clone(&written),
                    Arc::clone(&done),
                    Arc::clone(&reads),
                );
                std::thread::spawn(move || {
                    let mut at = reader;
                    while !done.load(Ordering::Acquire) {
                        at = (at + 7) % ids.len();
                        // A write that has returned is the least this read may see.
                        let floor = written[at].load(Ordering::SeqCst);
                        let page = pager.read_page(ids[at]).expect("read");
                        assert!(
                            version(&page) >= floor,
                            "page {} read at version {} after version {floor} was written",
                            ids[at],
                            version(&page)
                        );
                        reads.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();

        // One epoch for every round, as a checkpoint holds it.
        let epoch = pager.lock_ownership_mutations();
        for round in 1..=40u64 {
            for (at, &id) in ids.iter().enumerate() {
                pager.write_page(id, versioned(id, round)).expect("write");
                written[at].store(round, Ordering::SeqCst);
            }
        }
        let during_epoch = reads.load(Ordering::Relaxed);
        drop(epoch);
        done.store(true, Ordering::Release);
        for reader in readers {
            reader.join().expect("reader saw a stale page");
        }
        assert!(
            during_epoch > 0,
            "no read finished while the epoch was held"
        );
    }

    #[test]
    fn ownership_scope_serializes_other_allocators_and_fences_errors() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let pager = Arc::new(
            Pager::open(directory.path().join("data.rdb"), Default::default()).expect("pager"),
        );
        let scope = pager.lock_ownership_mutations();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let other_pager = Arc::clone(&pager);
        let worker = std::thread::spawn(move || {
            started_tx.send(()).expect("signal worker started");
            let page = other_pager.allocate_page(PageType::BTreeLeaf);
            done_tx
                .send(page.map(|page| page.page_id()))
                .expect("signal allocation");
        });
        started_rx.recv().expect("worker started");
        assert!(done_rx
            .recv_timeout(std::time::Duration::from_millis(100))
            .is_err());
        let own = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("reentrant allocation");
        drop(scope);
        let other = done_rx
            .recv()
            .expect("worker result")
            .expect("other allocation");
        worker.join().expect("worker");
        assert_ne!(own.page_id(), other);
        pager.fence_interrupted_ownership();
        assert!(pager.allocate_page(PageType::BTreeLeaf).is_err());
    }

    fn temp_db_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "reddb-pager-{}-{}-{}.rdb",
            name,
            std::process::id(),
            crate::utils::now_unix_nanos()
        ))
    }

    fn cleanup(path: &Path) {
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(Pager::dwb_path(path));
        let _ = std::fs::remove_file(crate::storage::engine::pager_warmup::warmup_manifest_path(
            path,
        ));
    }

    fn read_zone(path: &Path) -> Vec<u8> {
        let mut zone = vec![0u8; SUPERBLOCK_ZONE_SIZE];
        let mut file = File::open(path).expect("open() should succeed");
        file.read_exact(&mut zone)
            .expect("read_exact() should succeed");
        zone
    }

    fn read_owned_zone(pager: &Pager) -> [u8; SUPERBLOCK_ZONE_SIZE] {
        pager
            .core
            .with_file(reddb_engine::storage::pager_io::read_superblock_zone)
            .expect("owned pager file")
            .expect("superblock read")
    }

    #[test]
    fn read_only_dwb_recovery_survives_cache_eviction_without_writing() {
        let directory = tempfile::tempdir().expect("fixture");
        let path = directory.path().join("data.rdb");
        let writer = Pager::open_default(&path).expect("writer");
        let mut pages = Vec::new();
        for _ in 0..100 {
            let mut page = writer.allocate_page(PageType::Overflow).expect("allocate");
            page.update_checksum();
            writer
                .write_page(page.page_id(), page.clone())
                .expect("page");
            pages.push(page);
        }
        writer.sync().expect("checkpoint");
        drop(writer);
        let mut staged = pages.last().expect("tail page").clone();
        staged.content_mut()[0] = 123;
        staged.update_checksum();
        let frame = reddb_file::encode_paged_dwb_frame([(staged.page_id(), staged.as_bytes())]);
        let mut file = OpenOptions::new().write(true).open(&path).expect("fixture");
        file.seek(SeekFrom::Start(
            u64::from(reddb_engine::storage::pager_io::DWB_ZONE_START_PAGE) * PAGE_SIZE as u64,
        ))
        .expect("DWB offset");
        file.write_all(&frame).expect("stage durable image");
        // Simulate interruption before the staged tail page reached its home.
        file.set_len(u64::from(staged.page_id()) * PAGE_SIZE as u64)
            .expect("truncate tail");
        file.sync_all().expect("fixture sync");
        drop(file);
        let before = std::fs::read(&path).expect("source bytes");
        for _ in 0..2 {
            let reader = Pager::open(
                &path,
                PagerConfig {
                    read_only: true,
                    create: false,
                    cache_size: 2,
                    ..Default::default()
                },
            )
            .expect("read-only DWB recovery");
            for page in &pages[..pages.len() - 1] {
                reader
                    .read_page(page.page_id())
                    .expect("evict ordinary cache entries");
            }
            assert_eq!(
                reader
                    .read_page(staged.page_id())
                    .expect("recovered tail")
                    .as_bytes(),
                staged.as_bytes()
            );
            assert!(reader.write_page(staged.page_id(), staged.clone()).is_err());
            drop(reader);
            assert_eq!(std::fs::read(&path).expect("unchanged source"), before);
        }
        let writer = Pager::open_default(&path).expect("ordinary DWB recovery");
        assert_eq!(
            writer
                .read_page(staged.page_id())
                .expect("durable tail")
                .as_bytes(),
            staged.as_bytes()
        );
    }

    #[test]
    fn read_only_dwb_retains_raw_pages_for_host_authentication() {
        let directory = tempfile::tempdir().expect("fixture");
        let path = directory.path().join("data.rdb");
        let writer = Pager::open_default(&path).expect("writer");
        let id = writer
            .allocate_page(PageType::Overflow)
            .expect("page")
            .page_id();
        writer.sync().expect("checkpoint");
        drop(writer);
        // Ciphertext does not carry a plaintext PageHeader or page checksum.
        let raw = [91; PAGE_SIZE];
        let frame = reddb_file::encode_paged_dwb_frame([(id, &raw)]);
        let mut file = OpenOptions::new().write(true).open(&path).expect("fixture");
        file.seek(SeekFrom::Start(
            u64::from(DWB_ZONE_START_PAGE) * PAGE_SIZE as u64,
        ))
        .expect("DWB offset");
        file.write_all(&frame).expect("staged raw frame");
        file.sync_all().expect("fixture sync");
        drop(file);
        let before = std::fs::read(&path).expect("source");
        let reader = Pager::open(
            &path,
            PagerConfig {
                read_only: true,
                create: false,
                ..Default::default()
            },
        )
        .expect("raw DWB recovery");
        assert_eq!(
            reader
                .read_page_no_checksum(id)
                .expect("raw image")
                .as_bytes(),
            &raw
        );
        assert!(
            reader.read_page(id).is_err(),
            "normal reads still require a page checksum"
        );
        drop(reader);
        assert_eq!(std::fs::read(&path).expect("unchanged source"), before);
    }

    #[test]
    fn read_only_recovery_refuses_excess_images_without_writing() {
        let directory = tempfile::tempdir().expect("fixture");
        let path = directory.path().join("data.rdb");
        drop(Pager::open_default(&path).expect("writer"));
        let before = std::fs::read(&path).expect("source");
        let reader = Pager::open(
            &path,
            PagerConfig {
                read_only: true,
                create: false,
                cache_size: 2,
                ..Default::default()
            },
        )
        .expect("reader");
        let limit = reddb_engine::storage::pager_io::DWB_MAX_PAGES_PER_FRAME;
        for index in 0..=limit {
            let id = reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE + index as u32;
            let mut page = Page::new(PageType::Overflow, id);
            page.update_checksum();
            let result = reader.restore_read_only_page(id, page);
            if index < limit {
                result.expect("within recovery budget");
            } else {
                assert!(result
                    .expect_err("bounded recovery")
                    .to_string()
                    .contains("budget"));
            }
        }
        drop(reader);
        assert_eq!(std::fs::read(&path).expect("unchanged source"), before);
    }

    /// Overwrite one superblock slot in place, leaving the sibling untouched.
    fn poke_slot(path: &Path, copy_index: usize, bytes: &[u8]) {
        let mut file = OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open() should succeed");
        file.seek(SeekFrom::Start(reddb_file::paged_superblock_slot_offset(
            copy_index,
        )))
        .expect("operation should succeed");
        file.write_all(bytes).expect("write_all() should succeed");
        file.sync_all().expect("sync_all() should succeed");
    }

    fn stamp_pre_phase3_layout(path: &Path, page_count: u32) {
        let zone = read_zone(path);
        for copy_index in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
            let start = copy_index * SUPERBLOCK_SLOT_SIZE;
            let mut slot = zone[start..start + SUPERBLOCK_SLOT_SIZE].to_vec();
            let generation = reddb_file::paged_superblock_slot_generation(&slot, copy_index)
                .expect("fresh store should publish both slots");
            reddb_file::set_database_header_version(
                &mut slot,
                reddb_file::PAGE_DWB_ZONE_FILE_VERSION - 1,
            )
            .expect("set_database_header_version() should succeed");
            reddb_file::set_database_header_page_count(&mut slot, page_count)
                .expect("set_database_header_page_count() should succeed");
            reddb_file::seal_paged_superblock_slot(&mut slot, copy_index, generation)
                .expect("seal_paged_superblock_slot() should succeed");
            poke_slot(path, copy_index, &slot);
        }
    }

    #[test]
    fn open_refuses_future_database_version() {
        let path = temp_db_path("future-version");
        let pager = Pager::open_default(&path).expect("open_default() should succeed");
        drop(pager);

        // A *valid* superblock slot — correct magic, copy index and CRC — whose
        // database header names a version we cannot read. The slot is intact;
        // the header is from the future.
        let selection = reddb_file::select_paged_superblock(&read_zone(&path))
            .expect("operation should succeed");
        let mut slot = vec![0u8; SUPERBLOCK_SLOT_SIZE];
        reddb_file::init_database_header_page(&mut slot, 1)
            .expect("init_database_header_page() should succeed");
        reddb_file::set_database_header_version(&mut slot, reddb_file::PAGE_FILE_VERSION + 1)
            .expect("operation should succeed");
        reddb_file::seal_paged_superblock_slot(
            &mut slot,
            selection.copy_index,
            selection.generation + 1,
        )
        .expect("operation should succeed");
        poke_slot(&path, selection.copy_index, &slot);

        let err = match Pager::open_default(&path) {
            Ok(_) => panic!("future database version should be rejected"),
            Err(err) => err,
        };
        match err {
            PagerError::InvalidDatabase(msg) => {
                assert!(msg.contains("newer than supported"), "{msg}");
            }
            other => panic!("expected InvalidDatabase, got {other:?}"),
        }

        cleanup(&path);
    }

    #[test]
    fn a_fresh_store_publishes_both_superblock_copies() {
        // The ping-pong invariant must hold from the very first update, which
        // means creation cannot leave one copy blank.
        let path = temp_db_path("fresh-pair");
        let pager = Pager::open_default(&path).expect("open_default() should succeed");
        drop(pager);

        let zone = read_zone(&path);
        for copy_index in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
            let start = copy_index * SUPERBLOCK_SLOT_SIZE;
            assert!(
                reddb_file::paged_superblock_slot_generation(
                    &zone[start..start + SUPERBLOCK_SLOT_SIZE],
                    copy_index
                )
                .is_some(),
                "copy {copy_index} must be valid on a fresh store"
            );
        }
        cleanup(&path);
    }

    #[test]
    fn an_update_writes_the_stale_copy_and_leaves_the_newest_one_intact() {
        let path = temp_db_path("ping-pong");
        let pager = Pager::open_default(&path).expect("open_default() should succeed");
        let before = reddb_file::select_paged_superblock(&read_owned_zone(&pager))
            .expect("operation should succeed");

        pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate_page() should succeed");
        pager.sync().expect("sync() should succeed");

        let zone = read_owned_zone(&pager);
        let after = reddb_file::select_paged_superblock(&zone)
            .expect("select_paged_superblock() should succeed");
        assert_ne!(
            after.copy_index, before.copy_index,
            "an update must target the stale copy"
        );
        assert!(after.generation > before.generation);

        // The copy that was newest before the update is still readable — this
        // is the byte-level statement of "a crash mid-write always leaves one
        // valid copy".
        let start = before.copy_index * SUPERBLOCK_SLOT_SIZE;
        assert_eq!(
            reddb_file::paged_superblock_slot_generation(
                &zone[start..start + SUPERBLOCK_SLOT_SIZE],
                before.copy_index
            ),
            Some(before.generation)
        );

        drop(pager);
        cleanup(&path);
    }

    // A second handle to the locked database fails on *read* on Windows.
    // A read-only copy lets the allocator reach the intended write failure.
    fn fail_trunk_write(pager: &Pager) {
        let copy = tempfile::NamedTempFile::new().unwrap();
        let writable = pager
            .core
            .with_file(|file| {
                std::io::Seek::rewind(&mut file.0).unwrap();
                std::io::copy(&mut file.0, &mut copy.as_file()).unwrap();
                std::mem::replace(&mut file.0, File::open(copy.path()).unwrap())
            })
            .unwrap();
        let result = pager.allocate_page(PageType::BTreeLeaf);
        pager.core.with_file(|file| file.0 = writable).unwrap();
        assert!(result.is_err());
    }

    #[test]
    fn failed_trunk_fence_is_completed_before_retrying_allocation() {
        let path = temp_db_path("retry-trunk-fence");
        let pager = Pager::open_default(&path).expect("pager");
        // An empty trunk is itself reusable, so consuming its last page must
        // still fence both superblocks even outside an ownership epoch.
        let page = pager.allocate_page(PageType::BTreeLeaf).unwrap().page_id();
        pager.sync().unwrap();
        pager.free_page(page).unwrap();
        pager.sync().unwrap();
        let trunk = pager.header().unwrap().freelist_head;
        assert_ne!(trunk, 0);

        // A checkpoint has staged a header but its native pages are not durable yet.
        let published = pager.physical_header().unwrap();
        let mut staged = published;
        staged.sequence += 1;
        pager.update_physical_header(staged).unwrap();

        // A real write error after the trunk has been read must not turn a
        // subsequent allocation into an unfenced fast-path reuse.
        fail_trunk_write(&pager);
        pager.allocate_page(PageType::BTreeLeaf).unwrap();

        let zone = read_owned_zone(&pager);
        for copy in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
            let start = copy * SUPERBLOCK_SLOT_SIZE;
            let header =
                reddb_file::decode_database_header(&zone[start..start + SUPERBLOCK_SLOT_SIZE])
                    .unwrap();
            assert_ne!(
                header.freelist_head, trunk,
                "copy {copy} still owns consumed trunk"
            );
            assert_eq!(
                header.physical, published,
                "copy {copy} leaked a checkpoint"
            );
        }
        assert_eq!(pager.physical_header().unwrap(), staged);
        pager.sync().unwrap();
        let (_, image) = pager.newest_superblock().unwrap();
        let header = reddb_file::decode_database_header(&image).unwrap();
        assert_eq!(header.physical, staged);
        drop(pager);
        cleanup(&path);
    }

    #[test]
    fn failed_unjournaled_trunk_write_requires_reopen_and_preserves_free_pages() {
        let path = temp_db_path("failed-trunk-rewrite");
        let pager = Pager::open_default(&path).expect("pager");
        let mut pages = std::collections::HashSet::new();
        for _ in 0..8 {
            pages.insert(
                pager
                    .allocate_page(PageType::BTreeLeaf)
                    .expect("seed page")
                    .page_id(),
            );
        }
        pager.sync().expect("persist seed");
        for &id in &pages {
            pager.free_page(id).expect("free seed page");
        }
        pager.sync().expect("persist free list");
        let baseline = pager.page_count().expect("page count");
        fail_trunk_write(&pager);
        let error = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect_err("writeback must stay fenced");
        assert!(error.to_string().contains("reopen"), "{error}");
        drop(pager);

        let recovered = Pager::open_default(&path).expect("recover protected write");
        let mut reused = std::collections::HashSet::new();
        for _ in 0..pages.len() {
            let id = recovered
                .allocate_page(PageType::BTreeLeaf)
                .expect("reuse after recovery")
                .page_id();
            if id >= baseline {
                break;
            }
            assert!(pages.contains(&id), "unexpected free page {id}");
            assert!(reused.insert(id), "duplicate reuse {id}");
        }
        // Only the single uncertain reservation may have been removed. The
        // protected write must never detach and lose the rest of the trunk.
        assert!(reused.len() >= pages.len() - 1, "lost free-page remainder");
        drop(recovered);
        cleanup(&path);
    }

    #[test]
    fn sibling_superblock_recovery_does_not_reallocate_live_reused_pages() {
        let path = temp_db_path("reused-allocator-pair");
        let pager = Pager::open_default(&path).expect("pager");
        let mut pages = Vec::new();
        for _ in 0..32 {
            pages.push(
                pager
                    .allocate_page(PageType::BTreeLeaf)
                    .expect("allocate")
                    .page_id(),
            );
        }
        pager.sync().expect("seed");
        for id in pages {
            pager.free_page(id).expect("free");
        }
        pager.sync().expect("publish free list");
        let mut live = std::collections::HashSet::new();
        for _ in 0..8 {
            let page = pager.allocate_page(PageType::BTreeLeaf).expect("reuse");
            live.insert(page.page_id());
            pager
                .write_page(page.page_id(), page)
                .expect("write valid page");
        }
        pager.sync().expect("publish reused ownership");
        drop(pager);
        let selection = reddb_file::select_paged_superblock(&read_zone(&path)).expect("superblock");
        poke_slot(&path, selection.copy_index, &[0; SUPERBLOCK_SLOT_SIZE]);
        let recovered = Pager::open_default(&path).expect("sibling recovery");
        for _ in 0..64 {
            let id = recovered
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate after recovery")
                .page_id();
            assert!(
                !live.contains(&id),
                "sibling allocator still considers live page {id} free"
            );
        }
        drop(recovered);
        cleanup(&path);
    }

    #[test]
    fn open_recovers_from_the_older_copy_when_the_newest_is_torn() {
        let path = temp_db_path("torn-newest");
        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            pager.sync().expect("sync() should succeed");
        }

        let newest = reddb_file::select_paged_superblock(&read_zone(&path))
            .expect("operation should succeed");
        // Tear the newest copy: a torn write leaves its CRC broken.
        let mut torn = vec![0u8; SUPERBLOCK_SLOT_SIZE];
        torn.copy_from_slice(
            &read_zone(&path)[newest.copy_index * SUPERBLOCK_SLOT_SIZE
                ..newest.copy_index * SUPERBLOCK_SLOT_SIZE + SUPERBLOCK_SLOT_SIZE],
        );
        torn[64] ^= 0xFF;
        poke_slot(&path, newest.copy_index, &torn);

        let before = std::fs::read(&path).expect("torn source");
        let reader = Pager::open(
            &path,
            PagerConfig {
                read_only: true,
                create: false,
                ..Default::default()
            },
        )
        .expect("read-only fallback to older superblock");
        assert!(reader.page_count().expect("read-only page count") >= 3);
        drop(reader);
        assert_eq!(std::fs::read(&path).expect("preserved torn source"), before);

        let pager = Pager::open_default(&path).expect("older copy must root the store");
        assert!(pager.page_count().expect("page_count() should succeed") >= 3);
        drop(pager);
        cleanup(&path);
    }

    #[test]
    fn open_refuses_didactically_when_both_superblock_copies_are_invalid() {
        let path = temp_db_path("both-invalid");
        {
            let _ = Pager::open_default(&path).expect("open_default() should succeed");
        }

        let zone = read_zone(&path);
        for copy_index in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
            let start = copy_index * SUPERBLOCK_SLOT_SIZE;
            let mut slot = zone[start..start + SUPERBLOCK_SLOT_SIZE].to_vec();
            slot[64] ^= 0xFF;
            poke_slot(&path, copy_index, &slot);
        }

        let err = match Pager::open_default(&path) {
            Ok(_) => panic!("a rootless store must not open"),
            Err(err) => err,
        };
        let rendered = err.to_string();
        assert!(matches!(err, PagerError::SuperblockZoneUnrecoverable(_)));
        assert!(rendered.contains("superblock zone"), "{rendered}");
        assert!(rendered.contains("Preserve the database"), "{rendered}");
        assert!(rendered.contains("verified backup"), "{rendered}");
        assert!(!rendered.contains("salvage"), "{rendered}");

        cleanup(&path);
    }

    #[test]
    fn open_refuses_a_legacy_sidecar_store_and_names_the_migration_tool() {
        let path = temp_db_path("legacy-sidecar");
        {
            let _ = Pager::open_default(&path).expect("open_default() should succeed");
        }

        let sidecar = reddb_file::layout::retired::pager_header_path_v0(&path);
        std::fs::write(&sidecar, b"legacy header shadow").expect("write() should succeed");

        let err = match Pager::open_default(&path) {
            Ok(_) => panic!("legacy stores need migration first"),
            Err(err) => err,
        };
        let rendered = err.to_string();
        assert!(matches!(err, PagerError::LegacySidecarStore { .. }));
        assert!(rendered.contains("migration tool"), "{rendered}");

        let _ = std::fs::remove_file(&sidecar);
        cleanup(&path);
    }

    #[test]
    fn pre_phase3_large_store_without_sidecar_routes_to_migration() {
        let path = temp_db_path("pre-phase3-large");
        {
            let _ = Pager::open_default(&path).expect("open_default() should succeed");
        }
        stamp_pre_phase3_layout(&path, FIRST_ALLOCATABLE_PAGE);

        let err = match Pager::open_default(&path) {
            Ok(_) => panic!("pre-phase-3 stores need migration first"),
            Err(err) => err,
        };
        let rendered = err.to_string();
        assert!(matches!(err, PagerError::LegacyPagedStore { .. }));
        assert!(rendered.contains("migration tool"), "{rendered}");

        cleanup(&path);
    }

    #[test]
    fn pre_phase3_small_store_without_sidecar_routes_to_migration() {
        let path = temp_db_path("pre-phase3-small");
        {
            let _ = Pager::open_default(&path).expect("open_default() should succeed");
        }
        stamp_pre_phase3_layout(&path, 3);
        OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open() should succeed")
            .set_len(3 * PAGE_SIZE as u64)
            .expect("set_len() should succeed");

        let err = match Pager::open_default(&path) {
            Ok(_) => panic!("pre-phase-3 stores need migration first"),
            Err(err) => err,
        };
        assert!(matches!(err, PagerError::LegacyPagedStore { .. }));

        cleanup(&path);
    }

    #[test]
    fn no_phase_one_sidecar_survives_a_create_write_reopen_cycle() {
        let path = temp_db_path("census");
        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            let page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate_page() should succeed");
            pager
                .write_page(page.page_id(), page)
                .expect("operation should succeed");
            pager.sync().expect("sync() should succeed");
        }
        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            pager.sync().expect("sync() should succeed");
        }

        assert_eq!(
            reddb_file::layout::retired::first_present_phase1_sidecar(&path),
            None,
            "the pager must never create a retired phase-1 sidecar"
        );
        cleanup(&path);
    }

    #[test]
    fn coalesced_cold_scan_reads_match_single_page_reads_and_ramp_adaptively() {
        let path = temp_db_path("wave6a-coalesced");
        let mut page_ids = Vec::new();
        {
            let pager = Pager::open_default(&path).expect("open_default() should succeed");
            for seq in 0..12u64 {
                let mut page = pager
                    .allocate_page(PageType::BTreeLeaf)
                    .expect("allocate_page() should succeed");
                let id = page.page_id();
                page.content_mut()[..8].copy_from_slice(&seq.to_le_bytes());
                pager
                    .write_page(id, page)
                    .expect("write_page() should succeed");
                page_ids.push(id);
            }
            pager.sync().expect("sync() should succeed");
        }
        // Without the list of recently used pages: only a page on disk gets a hint.
        let _ = std::fs::remove_file(crate::storage::engine::pager_warmup::warmup_manifest_path(
            &path,
        ));

        // Reopen cold and exercise split readahead_distance / combine_distance.
        {
            let pager = Pager::open_default(&path).expect("reopen should succeed");
            pager.configure_read_stream(reddb_file::read_stream::ReadStreamConfig::new(
                16, 4, PAGE_SIZE,
            ));

            // Sequential prefetch hints ramp distance exponentially.
            for &id in &page_ids[..6] {
                pager.prefetch_hint(id);
            }
            let snap_mid = pager.read_stream_snapshot();
            assert!(
                snap_mid.current_distance >= 8,
                "sequential prefetch hints should ramp lookahead distance, got {}",
                snap_mid.current_distance
            );
            assert!(snap_mid.pages_prefetched >= 6);

            // Governor yielding live cap shrinks lookahead immediately.
            pager.set_readahead_ceiling(4);
            assert_eq!(pager.read_stream_snapshot().current_distance, 4);

            // Coalesced multi-page read matches individual read_page byte-for-byte.
            let batched = pager
                .read_pages_coalesced(&page_ids)
                .expect("read_pages_coalesced() should succeed");
            assert_eq!(batched.len(), page_ids.len());
            for (idx, (&id, page)) in page_ids.iter().zip(batched.iter()).enumerate() {
                assert_eq!(page.page_id(), id);
                assert_eq!(version(page), idx as u64);
            }

            let snap_end = pager.read_stream_snapshot();
            assert_eq!(snap_end.pages_read_batched, page_ids.len() as u64);
            assert!(
                snap_end.pages_coalesced > 0,
                "contiguous pages must be coalesced into fewer syscalls"
            );

            // Hot buffer-pool hit decays distance smoothly.
            pager.record_read_stream_hit();
            assert!(pager.read_stream_snapshot().current_distance <= 2);
        }

        cleanup(&path);
    }

    #[test]
    fn a_cached_page_needs_no_read_ahead() {
        let path = temp_db_path("read-stream-cached");
        cleanup(&path);
        let ids: Vec<u32> = {
            let pager = Pager::open_default(&path).expect("open");
            let ids = (0..8)
                .map(|_| {
                    let page = pager.allocate_page(PageType::BTreeLeaf).expect("allocate");
                    let id = page.page_id();
                    pager.write_page(id, page).expect("write");
                    id
                })
                .collect();
            pager.sync().expect("sync");
            ids
        };
        let _ = std::fs::remove_file(crate::storage::engine::pager_warmup::warmup_manifest_path(
            &path,
        ));
        let pager = Pager::open_default(&path).expect("reopen");
        pager.prefetch_hint(ids[0]);
        let cold = pager.read_stream_snapshot().runs_submitted;
        assert!(cold > 0, "a page on disk gets its read-ahead");
        for id in &ids {
            pager.read_page(*id).expect("read");
        }
        for id in &ids {
            // As a scan does, with the page before it still borrowed.
            pager
                .with_read_page(ids[0], |_| pager.prefetch_hint(*id))
                .expect("borrow");
        }
        assert_eq!(pager.read_stream_snapshot().runs_submitted, cold);
        drop(pager);
        cleanup(&path);
    }

    #[test]
    fn pager_read_stream_config_and_live_hit_decay_callback() {
        let path = temp_db_path("read-stream-hit-decay");
        cleanup(&path);

        let mut page_ids = Vec::new();
        {
            let pager = Pager::open_default(&path).expect("open");
            for i in 0..16u64 {
                let mut page = pager.allocate_page(PageType::BTreeLeaf).expect("allocate");
                let id = page.page_id();
                page.content_mut()[..8].copy_from_slice(&i.to_le_bytes());
                pager.write_page(id, page).expect("write");
                page_ids.push(id);
            }
            pager.sync().expect("sync");
        }
        // Without the list of recently used pages: only a page on disk gets a hint.
        let _ = std::fs::remove_file(crate::storage::engine::pager_warmup::warmup_manifest_path(
            &path,
        ));

        {
            let cfg = reddb_file::read_stream::ReadStreamConfig::new(24, 8, PAGE_SIZE);
            let pager = Pager::open_with_read_stream(
                &path,
                PagerConfig {
                    create: false,
                    ..Default::default()
                },
                cfg,
            )
            .expect("reopen with explicit read_stream config");

            // Pager::open_with_read_stream must honor ReadStreamConfig directly at initialization.
            let initial = pager.read_stream_snapshot();
            assert_eq!(initial.max_readahead_distance, 24);
            assert_eq!(initial.effective_combine_pages, 8);
            assert_eq!(initial.current_distance, 1);

            // Cold sequential prefetch hints ramp lookahead distance and record live OS backend calls.
            for &id in &page_ids[..6] {
                pager.prefetch_hint(id);
            }
            let ramped = pager.read_stream_snapshot();
            assert!(
                ramped.current_distance >= 8,
                "expected ramped lookahead >= 8, got {}",
                ramped.current_distance
            );
            assert!(ramped.runs_submitted > 0);
            assert!(ramped.pages_prefetched > 0);
            assert!(
                ramped.io_uring_submissions > 0 || ramped.fadvise_hits > 0,
                "expected nonzero io_uring submissions or fadvise hits"
            );

            // First read_page is a cold miss (loads into PageCache); second read_page
            // is a hot PageCache HIT and MUST invoke the live read-stream decay callback!
            let _ = pager.read_page(page_ids[0]).expect("cold read");
            let before_hit_dist = pager.read_stream_snapshot().current_distance;
            let _ = pager.read_page(page_ids[0]).expect("warm cache hit");
            let after_hit = pager.read_stream_snapshot();
            assert!(
                after_hit.cache_hit_decays >= 1,
                "warm Pager::read_page cache hit must trigger read_stream hit-decay callback"
            );
            assert!(
                after_hit.current_distance < before_hit_dist,
                "lookahead distance must decay on cache hit ({before_hit_dist} -> {})",
                after_hit.current_distance
            );

            // Coalesced batch read exercises preadv / io_uring READ counters.
            let pages = pager
                .read_pages_coalesced(&page_ids[..4])
                .expect("coalesced read");
            assert_eq!(pages.len(), 4);
            let final_snap = pager.read_stream_snapshot();
            assert!(final_snap.pages_read_batched >= 4);
            assert!(
                final_snap.io_uring_completions > 0 || final_snap.preadv_hits > 0,
                "expected nonzero io_uring completions or preadv hits"
            );
        }

        cleanup(&path);
    }

    #[test]
    fn native_pager_writes_drive_live_write_governor_and_sync_credits() {
        let path = temp_db_path("write-governor-live");
        cleanup(&path);

        let before = reddb_file::global_write_governor().snapshot();
        {
            let pager = Pager::open_default(&path).expect("open");
            for i in 0..32u64 {
                let mut page = pager.allocate_page(PageType::BTreeLeaf).expect("allocate");
                let id = page.page_id();
                page.content_mut()[..8].copy_from_slice(&i.to_le_bytes());
                pager.write_page(id, page).expect("write");
            }
            pager.sync().expect("sync");
        }
        let after = reddb_file::global_write_governor().snapshot();
        assert!(
            after.enabled,
            "global write governor should default enabled"
        );
        assert!(
            after.bytes_recorded_total >= before.bytes_recorded_total + (32 * PAGE_SIZE as u64),
            "expected live paged writes to record >= {} bytes, delta was {}",
            32 * PAGE_SIZE as u64,
            after
                .bytes_recorded_total
                .saturating_sub(before.bytes_recorded_total)
        );

        cleanup(&path);
    }

    #[test]
    fn btree_sequential_scan_uses_bulk_read_ring_and_preserves_hot_oltp_pages() {
        use reddb_engine::storage::btree::BTree;
        use reddb_engine::storage::page_cache::scan_ring_stats_snapshot;

        let path = temp_db_path("scan-ring-btree-live");
        cleanup(&path);

        let mut hot_ids = Vec::new();
        let root_id: u32;
        let expected_rows: usize = 600;
        let before_bulk = scan_ring_stats_snapshot();

        {
            let pager = Arc::new(Pager::open_default(&path).expect("open seed"));
            // Reserve 8 dedicated OLTP pages on the same pager.
            for idx in 0..8u64 {
                let mut page = pager.allocate_page(PageType::Overflow).expect("alloc hot");
                let id = page.page_id();
                page.content_mut()[..8].copy_from_slice(&(0xCAFE_0000 + idx).to_le_bytes());
                pager.write_page(id, page).expect("write hot");
                hot_ids.push(id);
            }
            // Bulk-load 600 × ~1 KiB rows into a B-tree (> 40 leaf pages, > 2× BulkRead ring).
            let tree = BTree::new(Arc::clone(&pager));
            let items: Vec<(Vec<u8>, Vec<u8>)> = (0..expected_rows as u64)
                .map(|i| {
                    let key = i.to_be_bytes().to_vec();
                    let val = vec![(i % 251) as u8; 1024];
                    (key, val)
                })
                .collect();
            tree.bulk_insert_sorted(&items).expect("bulk load");
            root_id = tree.root_page_id();
            pager.sync().expect("sync seed");
        }

        let after_bulk = scan_ring_stats_snapshot();
        assert!(
            after_bulk.bulk_write_pages_total > before_bulk.bulk_write_pages_total,
            "bulk_insert_sorted (>= 64 items) must route writes through BulkWrite ring"
        );

        // Reopen cold with a tight 48-page cache (`< hot + cold_leaves`) so an
        // unguarded sequential scan would evict hot OLTP pages.
        {
            let pager = Arc::new(
                Pager::open(
                    &path,
                    PagerConfig {
                        create: false,
                        cache_size: 48,
                        ..Default::default()
                    },
                )
                .expect("reopen tight cache"),
            );
            // Warm the 8 hot OLTP pages via normal OLTP reads (`visited = 1`).
            for &id in &hot_ids {
                let _ = pager.read_page(id).expect("cold hot load");
                let (_, was_hit) = pager.core.read_page_observed(id).expect("warm hot");
                assert!(was_hit, "hot page {id} must be warm before scan");
            }

            let before_scan = scan_ring_stats_snapshot();
            let tree = BTree::with_root(Arc::clone(&pager), root_id);
            let mut cursor = tree.cursor_first().expect("cursor_first");
            let mut seen = 0usize;
            while let Some((k, _)) = cursor.next().expect("scan row") {
                assert_eq!(k, (seen as u64).to_be_bytes());
                seen += 1;
            }
            assert_eq!(seen, expected_rows);

            let after_scan = scan_ring_stats_snapshot();
            assert!(
                after_scan.bulk_read_reads_total > before_scan.bulk_read_reads_total,
                "cursor_first full scan must increment live BulkRead ring counter"
            );
            assert!(
                after_scan.recycled_pages_total > before_scan.recycled_pages_total,
                "multi-leaf sequential scan must recycle its own BulkRead ring slots"
            );

            // Every single hot OLTP page must STILL be resident in the PageCache!
            for &id in &hot_ids {
                let (_, still_hot) = pager.core.read_page_observed(id).expect("re-read hot");
                assert!(
                    still_hot,
                    "hot OLTP page {id} was evicted by sequential scan despite BulkRead ring"
                );
            }

            // Multi-leaf `cursor_seek` range scan also promotes to BulkRead ring.
            let before_seek = scan_ring_stats_snapshot();
            let mut seek_cur = tree.cursor_seek(&50u64.to_be_bytes()).expect("cursor_seek");
            let mut seek_seen = 0usize;
            while seek_cur.next().expect("seek row").is_some() {
                seek_seen += 1;
            }
            assert_eq!(seek_seen, expected_rows - 50);
            let after_seek = scan_ring_stats_snapshot();
            assert!(
                after_seek.bulk_read_reads_total > before_seek.bulk_read_reads_total,
                "multi-leaf cursor_seek range scan must promote to BulkRead ring"
            );
        }

        cleanup(&path);
    }

    #[test]
    fn borrowed_page_hits_preserve_read_only_overlay_proofs_and_overflow_parity() {
        use reddb_engine::storage::btree::BTree;
        use reddb_engine::storage::page_cache::borrowed_page_stats_snapshot;

        let path = temp_db_path("m15-borrowed-page-hits");
        cleanup(&path);

        // 1. Multi-level B-tree with BOTH inline (~256 B) and overflow (~12 KiB)
        //    values, sealed with BLAKE3 page proofs, verified zero-clone on hot hits.
        let inline_key = 150u64.to_be_bytes().to_vec();
        let inline_val = vec![0x4Au8; 256];
        let overflow_key = 250u64.to_be_bytes().to_vec();
        let overflow_val: Vec<u8> = (0..12 * 1024).map(|i| ((i * 31) % 251) as u8).collect();
        let missing_key = 999_999u64.to_be_bytes().to_vec();
        let root_id: u32;
        let sealed_proof: reddb_file::page_proof::PageProofRoot;
        let extra_page_id: u32;

        {
            let pager = Arc::new(Pager::open_default(&path).expect("open seed"));
            let extra = pager
                .allocate_page(PageType::Overflow)
                .expect("alloc extra");
            extra_page_id = extra.page_id();
            pager.write_page(extra_page_id, extra).expect("write extra");

            let tree = BTree::new_verified(Arc::clone(&pager)).expect("verified tree");
            for i in 0..300u64 {
                let k = i.to_be_bytes().to_vec();
                let v = if i == 150 {
                    inline_val.clone()
                } else if i == 250 {
                    overflow_val.clone()
                } else {
                    vec![(i % 200) as u8; 256]
                };
                tree.insert(&k, &v).expect("insert");
            }
            let (r, proof) = tree
                .seal_page_proofs()
                .expect("seal")
                .expect("proof root present");
            root_id = r;
            sealed_proof = proof;
            pager.sync().expect("sync");
        }

        // Reopen cold, warm once, then verify hot zero-clone borrowed hits on
        // BLAKE3-verified inline, overflow, and missing-key point lookups.
        {
            let pager = Arc::new(
                Pager::open(
                    &path,
                    PagerConfig {
                        create: false,
                        ..Default::default()
                    },
                )
                .expect("reopen"),
            );
            let tree = BTree::with_verified_root(Arc::clone(&pager), root_id, sealed_proof)
                .expect("open verified");

            // Cold pass loads root, interior, and leaf pages into cache.
            assert_eq!(
                tree.get(&inline_key).expect("cold inline"),
                Some(inline_val.clone())
            );
            assert_eq!(
                tree.get(&overflow_key).expect("cold overflow"),
                Some(overflow_val.clone())
            );
            assert_eq!(tree.get(&missing_key).expect("cold missing"), None);

            // Warm pass must hit PageCache zero-clone (`borrowed_hits_total` grows).
            let before = borrowed_page_stats_snapshot();
            assert_eq!(
                tree.get(&inline_key).expect("warm inline"),
                Some(inline_val)
            );
            assert_eq!(
                tree.get(&overflow_key).expect("warm overflow"),
                Some(overflow_val)
            );
            assert_eq!(tree.get(&missing_key).expect("warm missing"), None);
            let after = borrowed_page_stats_snapshot();
            assert!(
                after.borrowed_hits_total >= before.borrowed_hits_total + 4,
                "expected >= 4 zero-clone borrowed page hits across warm verified lookups, got delta {}",
                after
                    .borrowed_hits_total
                    .saturating_sub(before.borrowed_hits_total)
            );
            assert!(
                after.bytes_clone_avoided_total
                    >= before.bytes_clone_avoided_total + (4 * PAGE_SIZE as u64),
                "expected >= 64 KiB of Page::clone avoided"
            );
        }

        // 2. Read-only recovery overlay precedence: `with_read_page` MUST observe
        //    the staged DWB recovery image and invoke its callback exactly once.
        {
            let mut staged = Page::new(PageType::Overflow, extra_page_id);
            staged.content_mut()[0] = 0x7E;
            staged.update_checksum();
            let frame = reddb_file::encode_paged_dwb_frame([(extra_page_id, staged.as_bytes())]);
            let mut file = OpenOptions::new()
                .write(true)
                .open(&path)
                .expect("dwb open");
            file.seek(SeekFrom::Start(
                u64::from(DWB_ZONE_START_PAGE) * PAGE_SIZE as u64,
            ))
            .expect("dwb seek");
            file.write_all(&frame).expect("stage dwb");
            file.sync_all().expect("sync dwb");
            drop(file);

            let reader = Pager::open(
                &path,
                PagerConfig {
                    read_only: true,
                    create: false,
                    cache_size: 4,
                    ..Default::default()
                },
            )
            .expect("read-only reopen");
            let mut calls = 0usize;
            let marker = reader
                .with_read_page(extra_page_id, |page| {
                    calls += 1;
                    page.content()[0]
                })
                .expect("borrowed read-only overlay hit");
            assert_eq!(calls, 1);
            assert_eq!(marker, 0x7E);
        }

        cleanup(&path);
    }
}
