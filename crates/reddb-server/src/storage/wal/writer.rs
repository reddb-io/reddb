use super::record::WalRecord;
use reddb_file::{OpenMode, StdVfs, Vfs, VfsFile};
use std::io::{self, SeekFrom};
use std::path::Path;
use std::sync::Arc;

/// User-space buffer size for the WAL writer.
///
/// Chosen so that ~5 000 small records (Begin/Commit ≈ 21 bytes,
/// small PageWrite ≈ 34 bytes) coalesce into a single `write` syscall
/// before the next `sync()` drains the buffer. Tunable; reflects the
/// postgres XLOG block size (8 KiB) scaled up because we batch
/// record-level rather than page-level.
pub const WAL_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalSyncMethod {
    /// Non-extending overwrite into a synced preallocated V4 WAL opened with
    /// OS write-through (`FILE_FLAG_WRITE_THROUGH` on Windows, `O_DSYNC` on
    /// Linux): `VfsBufWriter::flush()` already persisted the write directly to
    /// non-volatile media via NVMe/SCSI FUA.
    WriteThrough,
    Data,
    All,
}

pub(crate) struct WalGroupSync<F: VfsFile> {
    target_lsn: u64,
    sync_handle: Arc<F>,
    method: WalSyncMethod,
}

impl<F: VfsFile> WalGroupSync<F> {
    pub(crate) fn target_lsn(&self) -> u64 {
        self.target_lsn
    }

    pub(crate) fn sync(&self) -> io::Result<()> {
        match self.method {
            WalSyncMethod::WriteThrough => Ok(()),
            WalSyncMethod::Data => self.sync_handle.sync_data(),
            WalSyncMethod::All => self.sync_handle.sync_all(),
        }
    }
}

struct VfsBufWriter<F: VfsFile> {
    file: F,
    buffer: Vec<u8>,
    write_error: Option<io::Error>,
    #[cfg(test)]
    test_fail_flush_after: Option<usize>,
}

impl<F: VfsFile> VfsBufWriter<F> {
    fn with_capacity(capacity: usize, file: F) -> Self {
        Self {
            file,
            buffer: Vec::with_capacity(capacity),
            write_error: None,
            #[cfg(test)]
            test_fail_flush_after: None,
        }
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.check_write_error()?;
        if self.buffer.len() + bytes.len() > self.buffer.capacity() {
            self.flush()?;
        }
        if bytes.len() >= self.buffer.capacity() {
            let result = self.file.write_all(bytes);
            self.record_write_result(result)
        } else {
            self.buffer.extend_from_slice(bytes);
            Ok(())
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.check_write_error()?;
        if !self.buffer.is_empty() {
            #[cfg(test)]
            // The fault tears the flush that crosses `limit` bytes written
            // since it was armed; earlier flushes are written whole.
            let result = match self.test_fail_flush_after {
                Some(limit) if self.buffer.len() <= limit => {
                    self.test_fail_flush_after = Some(limit - self.buffer.len());
                    self.file.write_all(&self.buffer)
                }
                Some(limit) => {
                    self.test_fail_flush_after = None;
                    let prefix = limit.min(self.buffer.len().saturating_sub(1));
                    self.file.write_all(&self.buffer[..prefix]).and_then(|_| {
                        Err(io::Error::new(
                            io::ErrorKind::StorageFull,
                            "injected disk full",
                        ))
                    })
                }
                None => self.file.write_all(&self.buffer),
            };
            #[cfg(not(test))]
            let result = self.file.write_all(&self.buffer);
            self.record_write_result(result)?;
            self.buffer.clear();
        }
        Ok(())
    }

    fn check_write_error(&self) -> io::Result<()> {
        match &self.write_error {
            Some(error) => Err(io::Error::new(
                error.kind(),
                format!("WAL write failed; reopen required: {error}"),
            )),
            None => Ok(()),
        }
    }

    fn record_write_result(&mut self, result: io::Result<()>) -> io::Result<()> {
        if let Err(error) = &result {
            // write_all may have advanced the file by an unknown prefix. Never
            // append after that tail or retry this buffer, including on Drop:
            // doing so can corrupt framing or publish a rejected transaction.
            self.write_error = Some(io::Error::new(error.kind(), error.to_string()));
        }
        result
    }

    fn get_ref(&self) -> &F {
        &self.file
    }

    fn get_mut(&mut self) -> &mut F {
        &mut self.file
    }
}

impl<F: VfsFile> Drop for VfsBufWriter<F> {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

/// Whether a `fallocate` failure means "this filesystem can't preallocate"
/// (tmpfs, overlayfs, many network filesystems) rather than a real I/O error.
/// Those are soft failures that flip the feature off; anything else is left to
/// the normal write path to surface (e.g. a genuine `ENOSPC`).
fn fallocate_unsupported(err: &io::Error) -> bool {
    if err.kind() == io::ErrorKind::Unsupported {
        return true;
    }
    #[cfg(target_os = "linux")]
    {
        matches!(
            err.raw_os_error(),
            Some(libc::EOPNOTSUPP) | Some(libc::ENOSYS) | Some(libc::EINVAL)
        )
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

/// Writer for the Write-Ahead Log
///
/// Wraps the underlying file in a [`VfsBufWriter`] so each `append` does
/// not pay a write syscall — bytes accumulate in a 64 KiB user-space
/// buffer until `sync()` (or `flush_until()`) drains them and then
/// calls `sync_data()`/`sync_all()` on the raw file. This is how postgres turns
/// per-record append cost from ~500 ns down to ~5 ns; reddb's previous
/// per-append `write_all` directly to the file paid the syscall on
/// every record.
///
/// **Critical contract:** every code path that syncs the underlying
/// file *must* drain the [`VfsBufWriter`] first via
/// `VfsBufWriter::flush()`. Otherwise the bytes in user-space never reach
/// the kernel before fsync, and durability is silently broken.
pub struct WalWriter<V: Vfs = StdVfs> {
    file: VfsBufWriter<V::File>,
    /// Cloned file descriptor for `sync_all()` outside the writer
    /// mutex. Both this and `file`'s inner `File` point at the same
    /// kernel inode; calling `sync_all()` on either flushes ALL
    /// pending bytes for that inode. This is the trick that lets
    /// the group-commit leader release the WAL writer lock during
    /// the expensive fsync — see [`WalWriter::drain_for_group_sync`].
    ///
    /// Without this clone, a leader holding the writer mutex during
    /// `sync_all()` blocks every other writer from appending,
    /// defeating the entire purpose of group commit.
    sync_handle: Arc<V::File>,
    /// Log Sequence Number — byte offset of the next record. Advances
    /// every `append`; survives across restarts via `seek(End)`.
    current_lsn: u64,
    /// Highest LSN that has been `sync_all()`'d to disk. The WAL-first
    /// flush invariant relies on this: a page with `header.lsn = L` may
    /// only be written to its data file once `durable_lsn >= L`.
    /// See `src/storage/cache/README.md` § Invariant 2 and the Target 3
    /// section of `PLAN.md`.
    durable_lsn: u64,
    /// WAL byte frontier covered by the last full file sync. Appends that stay
    /// inside this synced preallocation range can use `sync_data()`; crossing
    /// it, or syncing after fresh preallocation metadata, falls back to
    /// `sync_all()`.
    last_synced_size: u64,
    /// Exclusive byte offset up to which disk blocks are pre-reserved via
    /// `fallocate(FALLOC_FL_KEEP_SIZE)`. Advances one
    /// [`reddb_file::MAIN_WAL_SEGMENT_BYTES`]
    /// segment at a time as `current_lsn` approaches it (issue #893). Reset to
    /// `0` on [`truncate`](Self::truncate) — which frees the blocks — and
    /// immediately re-extended (the checkpoint re-extend path).
    preallocated_to: u64,
    /// Cleared the first time `fallocate` reports the backing filesystem can't
    /// preallocate (tmpfs/overlay/NFS → `EOPNOTSUPP`/`ENOSYS`, or any non-Linux
    /// target) so we stop issuing syscalls that will always fail. Preallocation
    /// is a best-effort optimization; clearing this never affects correctness.
    prealloc_supported: bool,
    /// Set when `fallocate(FALLOC_FL_KEEP_SIZE)` successfully reserved a new
    /// range and that allocation metadata has not yet been covered by a full
    /// sync.
    prealloc_metadata_dirty: bool,
    /// True when this WAL uses V4 preallocated fixed-VDL zero-tailed storage.
    preallocated_v4: bool,
    /// Physical byte length already zero-filled and `sync_all()`'d on disk
    /// (so writes with `end <= synced_vdl_len` never extend EOF or NTFS VDL).
    synced_vdl_len: u64,
    /// Probed filesystem characteristics governing write-through, preallocation
    /// caps, CoW avoidance, and volatile-FS sync elision.
    fs_profile: reddb_file::FsProfile,
    /// VFS handle and path retained for buffered zero-fill extensions on V4
    /// write-through WALs without issuing dozens of synchronous FUA writes.
    vfs: V,
    path: std::path::PathBuf,
    /// True if `FS_NOCOW_FL` was successfully applied on a fresh Btrfs WAL file
    /// (or not needed because the filesystem is non-CoW).
    fua_effective: bool,
    #[cfg(test)]
    last_sync_method: Option<WalSyncMethod>,
}

impl WalWriter<StdVfs> {
    /// Open a WAL file for writing. Creates it if it doesn't exist.
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        Self::open_with_vfs(StdVfs, path)
    }

    /// Open a WAL file in V4 preallocated fixed-VDL write-through mode
    /// (`FILE_FLAG_WRITE_THROUGH` on Windows, `O_DSYNC` on Linux). Existing
    /// legacy V2/V3 files are opened seamlessly in legacy mode.
    pub fn open_preallocated<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        Self::open_preallocated_with_vfs(StdVfs, path)
    }

    pub(crate) fn rename_to(&mut self, path: &Path) -> io::Result<()> {
        std::fs::rename(&self.path, path)?;
        // Buffered growth and truncation reopen the same WAL by name.
        self.path = path.to_path_buf();
        Ok(())
    }
}

impl<V: Vfs> WalWriter<V> {
    #[cfg(test)]
    pub(crate) fn test_fail_flush_after(&mut self, bytes: usize) {
        self.file.test_fail_flush_after = Some(bytes);
    }

    /// Open a WAL file through `vfs`. Creates it if it doesn't exist.
    pub fn open_with_vfs<P: AsRef<Path>>(vfs: V, path: P) -> io::Result<Self> {
        Self::open_impl(vfs, path.as_ref(), false)
    }

    /// Open a WAL file through `vfs` using V4 preallocated fixed-VDL mode for
    /// new files (or existing V4 files).
    pub fn open_preallocated_with_vfs<P: AsRef<Path>>(vfs: V, path: P) -> io::Result<Self> {
        Self::open_impl(vfs, path.as_ref(), true)
    }

    fn zero_fill_range(raw: &mut V::File, start: u64, end: u64) -> io::Result<()> {
        if end <= start {
            return Ok(());
        }
        raw.seek(SeekFrom::Start(start))?;
        let zeros = [0u8; 256 * 1024];
        let mut remaining = end - start;
        while remaining > 0 {
            let chunk = usize::try_from(remaining.min(zeros.len() as u64)).unwrap_or(zeros.len());
            raw.write_all(&zeros[..chunk])?;
            remaining -= chunk as u64;
        }
        Ok(())
    }

    /// Scan an existing V4 WAL file through `raw` to locate its exact logical
    /// append frontier (stopping at the first `0x00` tail sentinel or at an
    /// incomplete torn tail frame).
    fn scan_v4_logical_end(raw: &mut V::File, file_len: u64) -> io::Result<u64> {
        struct RawReader<'a, F: VfsFile> {
            file: &'a mut F,
            count: u64,
        }
        impl<F: VfsFile> io::Read for RawReader<'_, F> {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let n = self.file.read(buf)?;
                self.count += n as u64;
                Ok(n)
            }
        }

        let mut position = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        raw.seek(SeekFrom::Start(position))?;
        while position < file_len {
            let mut reader = RawReader {
                file: raw,
                count: 0,
            };
            match WalRecord::read_with_format_version(&mut reader, reddb_file::WAL_FILE_VERSION_V4)
            {
                Ok(Some(_)) => {
                    position += reader.count;
                }
                Ok(None) => {
                    break;
                }
                Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                    break;
                }
                Err(err) if err.kind() == io::ErrorKind::InvalidData => {
                    // Check whether this is a torn tail into zeroed space; if
                    // so stop at `position` so recovery can truncate_incomplete_tail.
                    raw.seek(SeekFrom::Start(position))?;
                    let rem_len = usize::try_from(file_len.saturating_sub(position))
                        .map_err(|_| io::Error::other("WAL tail exceeds addressable memory"))?;
                    let mut tail = vec![0u8; rem_len];
                    raw.read_exact(&mut tail)?;
                    if let Some(last_nz) = tail.iter().rposition(|&b| b != 0) {
                        let mut trimmed = io::Cursor::new(&tail[..=last_nz]);
                        if matches!(
                            WalRecord::read_with_format_version(
                                &mut trimmed,
                                reddb_file::WAL_FILE_VERSION,
                            ),
                            Err(ref e) if e.kind() == io::ErrorKind::UnexpectedEof
                        ) {
                            break;
                        }
                    }
                    return Err(err);
                }
                Err(err) => return Err(err),
            }
        }
        Ok(position)
    }

    fn open_impl(vfs: V, path: &Path, prefer_v4: bool) -> io::Result<Self> {
        let fs_profile = vfs.fs_profile(path);
        // On CoW filesystems (ZFS/APFS/ReFS), network mounts (NFS/SMB),
        // FAT32/exFAT, and overlayfs, do not blindly open with O_DSYNC /
        // FILE_FLAG_WRITE_THROUGH (CoW triggers write amplification; network FS
        // turns every frame into a synchronous COMMIT RPC). On fresh Btrfs
        // files we still attempt FS_NOCOW_FL before writing byte 0.
        let want_write_through = prefer_v4
            && (fs_profile.fua_write_through_safe || fs_profile.kind == reddb_file::FsKind::Btrfs);
        let mode = if want_write_through {
            OpenMode::wal_write_through()
        } else {
            OpenMode::create_keep()
        };
        let mut raw = vfs.open(path, mode)?;
        let existing_len = raw.file_len()?;
        let nocow_applied =
            if existing_len == 0 && fs_profile.kind == reddb_file::FsKind::Btrfs && prefer_v4 {
                raw.try_disable_cow()
            } else {
                false
            };
        let fua_effective =
            (fs_profile.fua_write_through_safe || nocow_applied) && raw.is_write_through();
        // On Btrfs where FS_NOCOW_FL could not be applied (e.g. non-empty or
        // unprivileged/nested mount), fall back to ordinary buffered handle so
        // O_DSYNC overwrites do not fragment the CoW extent tree.
        if prefer_v4
            && fs_profile.kind == reddb_file::FsKind::Btrfs
            && !nocow_applied
            && raw.is_write_through()
        {
            drop(raw);
            raw = vfs.open(path, OpenMode::create_keep())?;
        }

        let (current_lsn, preallocated_v4, synced_vdl_len) = if existing_len == 0 {
            if prefer_v4 {
                raw.write_all(&reddb_file::encode_wal_file_header_v4())?;
                let target = reddb_file::PREALLOC_WAL_INITIAL_BYTES;
                Self::zero_fill_range(&mut raw, reddb_file::WAL_FILE_HEADER_BYTES as u64, target)?;
                if !fs_profile.is_volatile {
                    raw.sync_all()?;
                }
                raw.seek(SeekFrom::Start(reddb_file::WAL_FILE_HEADER_BYTES as u64))?;
                (reddb_file::WAL_FILE_HEADER_BYTES as u64, true, target)
            } else {
                raw.write_all(&reddb_file::encode_wal_file_header())?;
                if !fs_profile.is_volatile {
                    raw.sync_all()?;
                }
                (
                    reddb_file::WAL_FILE_HEADER_BYTES as u64,
                    false,
                    reddb_file::WAL_FILE_HEADER_BYTES as u64,
                )
            }
        } else if existing_len >= reddb_file::WAL_FILE_HEADER_BYTES as u64 {
            let mut header = [0u8; reddb_file::WAL_FILE_HEADER_BYTES];
            raw.seek(SeekFrom::Start(0))?;
            raw.read_exact(&mut header)?;
            let decoded = reddb_file::decode_wal_file_header(&header)?;
            if decoded.version == reddb_file::WAL_FILE_VERSION_V4 {
                let logical_end = Self::scan_v4_logical_end(&mut raw, existing_len)?;
                let target = existing_len.max(Self::capped_prealloc_size(&fs_profile, logical_end));
                if target > existing_len {
                    Self::zero_fill_range(&mut raw, existing_len, target)?;
                    if !fs_profile.is_volatile {
                        raw.sync_all()?;
                    }
                }
                raw.seek(SeekFrom::Start(logical_end))?;
                (logical_end, true, target)
            } else {
                let end = raw.seek(SeekFrom::End(0))?;
                (end, false, end)
            }
        } else {
            let end = raw.seek(SeekFrom::End(0))?;
            (end, false, end)
        };

        let sync_handle = Arc::new(raw.try_clone()?);
        let file = VfsBufWriter::with_capacity(WAL_BUFFER_BYTES, raw);

        let mut writer = Self {
            file,
            sync_handle,
            current_lsn,
            durable_lsn: current_lsn,
            last_synced_size: if preallocated_v4 {
                synced_vdl_len
            } else {
                current_lsn
            },
            preallocated_to: if preallocated_v4 { synced_vdl_len } else { 0 },
            prealloc_supported: !preallocated_v4 && fs_profile.supports_fallocate,
            prealloc_metadata_dirty: false,
            preallocated_v4,
            synced_vdl_len,
            fs_profile,
            vfs,
            path: path.to_path_buf(),
            fua_effective,
            #[cfg(test)]
            last_sync_method: None,
        };
        if !preallocated_v4 {
            writer.ensure_preallocated()?;
        }
        Ok(writer)
    }

    /// Return the probed filesystem profile for this WAL file.
    pub fn fs_profile(&self) -> &reddb_file::FsProfile {
        &self.fs_profile
    }

    fn capped_prealloc_size(fs_profile: &reddb_file::FsProfile, needed_end: u64) -> u64 {
        let base = reddb_file::next_prealloc_wal_size(needed_end);
        let Some(cap) = fs_profile.recommended_wal_prealloc_cap else {
            return base;
        };
        if needed_end <= cap {
            cap
        } else {
            // On removable/FAT32 media grow in small 256 KiB increments past
            // the cap rather than multi-megabyte synchronous zero-fills.
            let step = cap.max(64 * 1024);
            let rem = needed_end % step;
            if rem == 0 {
                needed_end
            } else {
                needed_end.saturating_add(step - rem)
            }
        }
    }

    fn ensure_v4_capacity(&mut self, needed_end: u64) -> io::Result<()> {
        if !self.preallocated_v4 || needed_end <= self.synced_vdl_len {
            return Ok(());
        }
        self.file.flush()?;
        let target = Self::capped_prealloc_size(&self.fs_profile, needed_end);
        let old_vdl = self.synced_vdl_len;
        let resume_pos = self.current_lsn;
        let growth = target.saturating_sub(old_vdl);
        let zeroed_buffered = if self.file.get_ref().is_write_through() && growth > 64 * 1024 {
            // Avoid issuing dozens of sequential synchronous FUA writes to
            // zero-extend a multi-MiB V4 growth step: write zeros through a
            // buffered handle into the page cache and flush durably once via
            // `sync_all()` below (identical crash-safety before `synced_vdl_len`
            // advances).
            match self.vfs.open(&self.path, OpenMode::create_keep()) {
                Ok(mut buffered) => {
                    Self::zero_fill_range(&mut buffered, old_vdl, target)?;
                    if !self.fs_profile.is_volatile {
                        buffered.sync_all()?;
                    }
                    true
                }
                Err(_) => false,
            }
        } else {
            false
        };
        {
            let raw = self.file.get_mut();
            if !zeroed_buffered {
                Self::zero_fill_range(raw, old_vdl, target)?;
                if !self.fs_profile.is_volatile {
                    raw.sync_all()?;
                }
            }
            raw.seek(SeekFrom::Start(resume_pos))?;
        }
        self.synced_vdl_len = target;
        self.preallocated_to = target;
        self.last_synced_size = target;
        Ok(())
    }

    /// Ensure disk blocks are reserved at least up to the next segment
    /// boundary above the current write frontier (`current_lsn`).
    ///
    /// Cheap (pure arithmetic) until the frontier crosses a
    /// [`reddb_file::MAIN_WAL_SEGMENT_BYTES`] boundary, at which point it issues a single
    /// `fallocate`. Best-effort: a filesystem that can't preallocate disables
    /// the feature; a transient error is swallowed so a write never fails
    /// because preallocation hiccuped (the write path surfaces a genuine
    /// `ENOSPC` on its own). Never grows the file's logical length, so it is
    /// invisible to crash recovery.
    fn ensure_preallocated(&mut self) -> io::Result<()> {
        if !self.prealloc_supported {
            return Ok(());
        }
        let target = reddb_file::next_main_wal_segment_boundary(self.current_lsn);
        if target <= self.preallocated_to {
            return Ok(());
        }
        let from = self.preallocated_to;
        match self.file.get_ref().reserve(from, target - from) {
            Ok(()) => {
                self.preallocated_to = target;
                self.prealloc_metadata_dirty = true;
            }
            Err(ref e) if fallocate_unsupported(e) => self.prealloc_supported = false,
            Err(_) => {
                // Best-effort: leave `preallocated_to` as-is and retry at the
                // next boundary. Never propagate.
            }
        }
        Ok(())
    }

    /// Append a record to the WAL.
    ///
    /// Bytes go into the BufWriter — they are NOT durable on disk
    /// after this call returns. Callers that need durability must
    /// follow up with [`WalWriter::sync`] or
    /// [`WalWriter::flush_until`].
    ///
    /// Returns the LSN (Log Sequence Number) of the record.
    pub fn append(&mut self, record: &WalRecord) -> io::Result<u64> {
        let bytes = record.encode();
        self.ensure_v4_capacity(self.current_lsn.saturating_add(bytes.len() as u64))?;
        self.file.write_all(&bytes)?;

        let record_lsn = self.current_lsn;
        self.current_lsn += bytes.len() as u64;

        self.ensure_preallocated()?;
        Ok(record_lsn)
    }

    /// Write already-encoded bytes and advance the LSN counter to
    /// match. Used by the lock-free append path: writers encode +
    /// atomically reserve an LSN range outside this writer, the
    /// group-commit coordinator drains the pending queue in LSN
    /// order, then calls `append_bytes` for each batch.
    ///
    /// The bytes MUST be a valid `WalRecord::encode()` payload (or a
    /// concatenation of such) — no structural validation happens
    /// here. The caller is responsible for keeping the on-disk
    /// byte offset synchronised with the externally-tracked LSN
    /// counter; this method just appends and advances.
    pub fn append_bytes(&mut self, bytes: &[u8]) -> io::Result<u64> {
        let record_lsn = self.current_lsn;
        let needed_end = record_lsn.saturating_add(bytes.len() as u64);
        // Fast single-pass V4 growth + large batch write: when a bulk batch
        // (>= 256 KiB, e.g. PGWire COPY 25k) crosses `synced_vdl_len` on a
        // write-through handle, write `bytes` directly at `current_lsn` and
        // zero-fill ONLY the trailing slack `[needed_end..target]` through a
        // buffered handle + 1 `sync_all()`. Eliminates double-writing the
        // entire payload (zero-fill + write-through overwrite) while preserving
        // exact crash-recovery semantics.
        if self.preallocated_v4
            && needed_end > self.synced_vdl_len
            && bytes.len() >= 256 * 1024
            && self.file.get_ref().is_write_through()
        {
            self.file.flush()?;
            let target = Self::capped_prealloc_size(&self.fs_profile, needed_end);
            if let Ok(mut buffered) = self.vfs.open(&self.path, OpenMode::create_keep()) {
                buffered.seek(SeekFrom::Start(record_lsn))?;
                buffered.write_all(bytes)?;
                if target > needed_end {
                    Self::zero_fill_range(&mut buffered, needed_end, target)?;
                }
                if !self.fs_profile.is_volatile {
                    buffered.sync_all()?;
                }
                self.file.get_mut().seek(SeekFrom::Start(needed_end))?;
                self.current_lsn = needed_end;
                self.durable_lsn = needed_end;
                self.synced_vdl_len = target;
                self.preallocated_to = target;
                self.last_synced_size = target;
                self.prealloc_metadata_dirty = false;
                return Ok(record_lsn);
            }
        }
        self.ensure_v4_capacity(needed_end)?;
        self.file.write_all(bytes)?;
        self.current_lsn = needed_end;
        self.ensure_preallocated()?;
        Ok(record_lsn)
    }

    /// Rewind the writer's LSN counter to a specific value. Used
    /// by the lock-free append path to resync the writer with the
    /// externally-tracked `next_lsn` after a drain batch; the
    /// coordinator knows the exact byte offset it just wrote to
    /// and needs `current_lsn` to match so subsequent direct
    /// callers of `append` stay consistent.
    pub fn set_current_lsn(&mut self, lsn: u64) {
        self.current_lsn = lsn;
    }

    /// Drop an ordinary record that recovery proved was interrupted at EOF.
    /// The caller must validate ownership state before invoking this method.
    pub(crate) fn truncate_incomplete_tail(&mut self, valid_lsn: u64) -> io::Result<()> {
        if valid_lsn < reddb_file::WAL_FILE_HEADER_BYTES as u64 || valid_lsn > self.current_lsn {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid incomplete WAL tail boundary",
            ));
        }
        self.file.flush()?;
        if self.preallocated_v4 {
            let vdl = self.synced_vdl_len;
            {
                let raw = self.file.get_mut();
                // Zero every chunk past `valid_lsn` that contains any non-zero
                // torn bytes while keeping the preallocated fixed VDL intact.
                let mut offset = valid_lsn;
                let mut probe = vec![0u8; 64 * 1024];
                let zeros = [0u8; 64 * 1024];
                while offset < vdl {
                    let chunk = usize::try_from((vdl - offset).min(probe.len() as u64))
                        .unwrap_or(probe.len());
                    raw.seek(SeekFrom::Start(offset))?;
                    raw.read_exact(&mut probe[..chunk])?;
                    if probe[..chunk].iter().any(|&b| b != 0) {
                        raw.seek(SeekFrom::Start(offset))?;
                        raw.write_all(&zeros[..chunk])?;
                    }
                    offset += chunk as u64;
                }
                raw.sync_all()?;
                raw.seek(SeekFrom::Start(valid_lsn))?;
            }
            self.current_lsn = valid_lsn;
            self.durable_lsn = valid_lsn;
            self.last_synced_size = self.synced_vdl_len;
            self.prealloc_metadata_dirty = false;
            return Ok(());
        }
        {
            let raw = self.file.get_mut();
            raw.set_len(valid_lsn)?;
            raw.seek(SeekFrom::Start(valid_lsn))?;
        }
        self.file.get_ref().sync_all()?;
        self.current_lsn = valid_lsn;
        self.durable_lsn = valid_lsn;
        self.last_synced_size = self.preallocated_to.max(valid_lsn);
        self.prealloc_metadata_dirty = false;
        Ok(())
    }

    /// Force sync to disk.
    ///
    /// Drains the user-space [`BufWriter`] first, then calls
    /// `sync_all()` on the underlying file so every byte appended
    /// since the last sync is durable. Updates `durable_lsn` so
    /// subsequent `flush_until` calls become no-ops up to
    /// `current_lsn`.
    pub fn sync(&mut self) -> io::Result<()> {
        self.file.flush()?;
        if self.durable_lsn >= self.current_lsn && !self.prealloc_metadata_dirty {
            return self.file.check_write_error();
        }
        self.sync_flushed_file()?;
        self.durable_lsn = self.current_lsn;
        Ok(())
    }

    /// Ensure the WAL is durable on disk at least up to byte offset
    /// `target`. No-op when `target <= durable_lsn`.
    ///
    /// This is the postgres `XLogFlush(LSN)` analogue. Pager flush
    /// paths call this with `max(dirty.header.lsn)` before writing
    /// any data page so the WAL record describing the change is
    /// guaranteed to be on disk before the page itself.
    pub fn flush_until(&mut self, target: u64) -> io::Result<()> {
        if self.durable_lsn >= target {
            return self.file.check_write_error();
        }
        self.file.flush()?;
        self.sync_flushed_file()?;
        self.durable_lsn = self.current_lsn;
        Ok(())
    }

    fn sync_flushed_file(&mut self) -> io::Result<()> {
        let method = self.next_sync_method();
        let result = match method {
            WalSyncMethod::WriteThrough => Ok(()),
            WalSyncMethod::Data => self.file.get_ref().sync_data(),
            WalSyncMethod::All => self.file.get_ref().sync_all(),
        };
        // A failed durability barrier has an uncertain outcome. Keep the
        // writer fenced even if a later sync would succeed.
        self.file.record_write_result(result)?;
        self.mark_sync_complete(method, self.current_lsn);
        Ok(())
    }

    fn next_sync_method(&self) -> WalSyncMethod {
        if self.fs_profile.is_volatile {
            // RAM-backed tmpfs/ramfs has no non-volatile media to flush.
            WalSyncMethod::WriteThrough
        } else if self.preallocated_v4
            && self.fua_effective
            && self.current_lsn <= self.synced_vdl_len
        {
            WalSyncMethod::WriteThrough
        } else if !self.prealloc_metadata_dirty && self.current_lsn <= self.last_synced_size {
            WalSyncMethod::Data
        } else {
            WalSyncMethod::All
        }
    }

    fn mark_sync_complete(&mut self, method: WalSyncMethod, lsn: u64) {
        match method {
            WalSyncMethod::WriteThrough | WalSyncMethod::Data => {}
            WalSyncMethod::All => {
                self.last_synced_size = self.preallocated_to.max(lsn);
                self.prealloc_metadata_dirty = false;
            }
        }
        #[cfg(test)]
        {
            self.last_sync_method = Some(method);
        }
    }

    /// Highest byte offset that is durable on disk. Used by the pager
    /// to decide whether a `flush_until` call would actually need a
    /// `fsync`.
    pub fn durable_lsn(&self) -> u64 {
        self.durable_lsn
    }

    /// Get current LSN (end of file offset)
    pub fn current_lsn(&self) -> u64 {
        self.current_lsn
    }

    /// Drain the BufWriter into the kernel and return the captured
    /// LSN plus a cloned file handle and sync method for the caller
    /// **without holding the WAL writer mutex**.
    ///
    /// Used by the group-commit leader path. The flow is:
    ///
    /// 1. Take the WAL writer mutex.
    /// 2. Call this method — drains user-space buffer to the kernel
    ///    and captures a size-aware sync plan.
    /// 3. Release the WAL writer mutex.
    /// 4. Execute the sync plan — this is the expensive ~100 µs syscall,
    ///    and other writers can keep appending while it runs.
    /// 5. Take the WAL writer mutex briefly and call
    ///    [`WalWriter::mark_durable`] to publish the new durable position.
    ///
    /// The cloned `sync_handle` shares the same kernel inode with
    /// the writer's `file`, so syncing the clone flushes bytes that
    /// have reached the kernel for that file.
    /// This is the coalescing window that makes group commit win.
    pub(crate) fn drain_for_group_sync(&mut self) -> io::Result<WalGroupSync<V::File>> {
        // Drain user-space buffer into the kernel.
        self.file.flush()?;
        Ok(WalGroupSync {
            target_lsn: self.current_lsn,
            sync_handle: Arc::clone(&self.sync_handle),
            method: self.next_sync_method(),
        })
    }

    /// Manually advance `durable_lsn` after a successful out-of-lock
    /// sync performed via [`WalWriter::drain_for_group_sync`].
    ///
    /// Monotonic — never lowers `durable_lsn`. Safe to call with a
    /// stale `lsn`; just becomes a no-op.
    pub(crate) fn mark_durable(&mut self, sync: &WalGroupSync<V::File>) {
        let lsn = sync.target_lsn;
        if lsn > self.durable_lsn {
            self.durable_lsn = lsn;
        }
        self.mark_sync_complete(sync.method, lsn);
    }

    /// Truncate the WAL (usually after checkpoint).
    ///
    /// Drains the BufWriter first so no pending bytes hit the file
    /// after the truncate. Then resets the underlying file, rewrites
    /// the header through the buffered writer (header is small; the
    /// followup `flush + sync_all` makes it durable), and resets
    /// LSN bookkeeping.
    pub fn truncate(&mut self) -> io::Result<()> {
        // Drop any pending bytes BEFORE the truncate; otherwise the
        // BufWriter would flush them to a re-shrunken file in
        // confused order.
        self.file.flush()?;

        if self.preallocated_v4 {
            let header_len = reddb_file::WAL_FILE_HEADER_BYTES as u64;
            let clear_end = self.current_lsn.min(self.synced_vdl_len);
            let shrink_after_burst = self.synced_vdl_len > 1024 * 1024;
            {
                let raw = self.file.get_mut();
                // Zero the leading page at offset 8 first so a crash mid-zero
                // always leaves a clean `0x00` sentinel at the start of the log.
                let first_end = clear_end.min(header_len + 4096);
                if first_end > header_len {
                    Self::zero_fill_range(raw, header_len, first_end)?;
                    if !raw.is_write_through() {
                        raw.sync_all()?;
                    }
                }
                let final_vdl = if shrink_after_burst {
                    reddb_file::PREALLOC_WAL_INITIAL_BYTES
                } else {
                    self.synced_vdl_len
                };
                let rest_end = clear_end.min(final_vdl);
                if rest_end > first_end {
                    let zeroed_buffered =
                        if raw.is_write_through() && rest_end - first_end > 64 * 1024 {
                            match self.vfs.open(&self.path, OpenMode::create_keep()) {
                                Ok(mut buffered) => {
                                    Self::zero_fill_range(&mut buffered, first_end, rest_end)?;
                                    true
                                }
                                Err(_) => false,
                            }
                        } else {
                            false
                        };
                    if !zeroed_buffered {
                        Self::zero_fill_range(raw, first_end, rest_end)?;
                    }
                }
                if shrink_after_burst {
                    raw.set_len(final_vdl)?;
                }
                raw.sync_all()?;
                raw.seek(SeekFrom::Start(header_len))?;
            }
            if shrink_after_burst {
                self.synced_vdl_len = reddb_file::PREALLOC_WAL_INITIAL_BYTES;
                self.preallocated_to = self.synced_vdl_len;
            }
            self.current_lsn = header_len;
            self.durable_lsn = header_len;
            self.last_synced_size = self.synced_vdl_len;
            self.prealloc_metadata_dirty = false;
            #[cfg(test)]
            {
                self.last_sync_method = Some(WalSyncMethod::All);
            }
            return Ok(());
        }

        {
            let raw = self.file.get_mut();
            raw.set_len(0)?;
            raw.seek(SeekFrom::Start(0))?;
        }

        // Rewrite header through the BufWriter then drain.
        self.file.write_all(&reddb_file::encode_wal_file_header())?;
        self.file.flush()?;
        self.file.get_ref().sync_all()?;

        self.current_lsn = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        self.durable_lsn = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        self.last_synced_size = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        self.prealloc_metadata_dirty = false;
        #[cfg(test)]
        {
            self.last_sync_method = Some(WalSyncMethod::All);
        }

        // `set_len(0)` freed every reserved block, so the WAL would otherwise
        // grow page-by-page again from here. Re-extend a fresh segment now —
        // this is the "truncate/re-extend on checkpoint" half of issue #893.
        self.preallocated_to = 0;
        self.ensure_preallocated()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::reader::WalReader;
    use super::*;
    use std::path::PathBuf;

    struct FileGuard(PathBuf);
    impl Drop for FileGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn temp_wal(name: &str) -> (FileGuard, PathBuf) {
        let path = reddb_file::layout::wal_component_temp_path(
            &std::env::temp_dir(),
            "writer",
            name,
            std::process::id(),
        );
        let _ = std::fs::remove_file(&path);
        (FileGuard(path.clone()), path)
    }

    fn file_len(path: &Path) -> u64 {
        std::fs::metadata(path)
            .expect("metadata() should succeed")
            .len()
    }

    fn allocated_bytes(path: &Path) -> u64 {
        use fs2::FileExt;
        std::fs::File::open(path)
            .expect("open")
            .allocated_size()
            .expect("allocated_size")
    }

    fn read_records(path: &Path) -> Vec<WalRecord> {
        WalReader::open(path)
            .expect("reader")
            .iter()
            .map(|r| r.expect("valid record").1)
            .collect()
    }

    #[test]
    fn test_basic_append_lsn_sync_truncate_and_reopen() {
        let (_g1, p1) = temp_wal("create");
        let w = WalWriter::open(&p1).unwrap();
        assert_eq!((w.current_lsn(), w.durable_lsn()), (8, 8));
        assert!(p1.exists());

        let (_g2, p2) = temp_wal("append_multi");
        let mut w = WalWriter::open(&p2).unwrap();
        assert_eq!(w.append(&WalRecord::Begin { tx_id: 1 }).unwrap(), 8);
        assert_eq!(w.current_lsn(), 8 + 29);
        assert_eq!(w.append(&WalRecord::Begin { tx_id: 2 }).unwrap(), 8 + 29);
        assert_eq!(w.append(&WalRecord::Commit { tx_id: 1 }).unwrap(), 8 + 58);

        let (_g3, p3) = temp_wal("pagewrite");
        let mut w = WalWriter::open(&p3).unwrap();
        assert_eq!(w.append(&WalRecord::Begin { tx_id: 1 }).unwrap(), 8);
        assert_eq!(
            w.append(&WalRecord::PageWrite {
                tx_id: 1,
                page_id: 100,
                data: vec![1, 2, 3, 4, 5]
            })
            .unwrap(),
            8 + 29
        );
        assert_eq!(w.current_lsn(), 8 + 29 + 42);

        let (_g4, p4) = temp_wal("checkpoint");
        let mut w = WalWriter::open(&p4).unwrap();
        assert_eq!(w.append(&WalRecord::Checkpoint { lsn: 12345 }).unwrap(), 8);
        assert_eq!(w.current_lsn(), 8 + 29);

        let (_g5, p5) = temp_wal("truncate_reopen");
        let lsn_after;
        {
            let mut w = WalWriter::open(&p5).unwrap();
            w.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
            w.append(&WalRecord::PageWrite {
                tx_id: 1,
                page_id: 0,
                data: vec![0; 100],
            })
            .unwrap();
            w.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
            assert!(w.current_lsn() > 8);
            w.sync().unwrap();
            assert_eq!(w.durable_lsn(), w.current_lsn());
            w.truncate().unwrap();
            assert_eq!((w.current_lsn(), w.durable_lsn(), file_len(&p5)), (8, 8, 8));
            w.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
            w.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
            w.sync().unwrap();
            lsn_after = w.current_lsn();
        }
        let reopened = WalWriter::open(&p5).unwrap();
        assert_eq!(
            (reopened.current_lsn(), reopened.durable_lsn()),
            (lsn_after, lsn_after)
        );
    }

    #[test]
    fn test_flush_until_and_sync_methods() {
        let (_g1, p1) = temp_wal("flush_until");
        let mut w = WalWriter::open(&p1).unwrap();
        w.flush_until(0).unwrap();
        w.flush_until(8).unwrap();
        assert_eq!(w.durable_lsn(), 8);
        w.append(&WalRecord::Begin { tx_id: 7 }).unwrap();
        let lo = w.current_lsn();
        assert_eq!(w.durable_lsn(), 8);
        w.flush_until(lo).unwrap();
        assert_eq!(w.durable_lsn(), lo);
        w.append(&WalRecord::Commit { tx_id: 7 }).unwrap();
        let hi = w.current_lsn();
        w.flush_until(hi).unwrap();
        assert_eq!(w.durable_lsn(), hi);
        w.flush_until(lo).unwrap();
        assert_eq!(w.durable_lsn(), hi);

        let (_g2, p2) = temp_wal("sync_methods");
        let mut w = WalWriter::open(&p2).unwrap();
        w.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
        w.sync().unwrap();
        assert_eq!(w.last_sync_method, Some(WalSyncMethod::All));
        assert!(w.last_synced_size >= w.current_lsn());
        assert!(!w.prealloc_metadata_dirty);
        let synced_size = w.last_synced_size;
        w.last_sync_method = None;
        w.sync().unwrap();
        assert_eq!(w.last_sync_method, None, "durable WAL needs no extra sync");
        w.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
        w.sync().unwrap();
        if w.current_lsn() <= synced_size {
            assert_eq!(w.last_sync_method, Some(WalSyncMethod::Data));
            assert_eq!(w.last_synced_size, synced_size);
        } else {
            // Filesystems without preallocation must persist the new file length.
            assert_eq!(w.last_sync_method, Some(WalSyncMethod::All));
            assert_eq!(w.last_synced_size, w.current_lsn());
        }
        assert_eq!(w.durable_lsn(), w.current_lsn());
    }

    #[test]
    fn test_prealloc_sync_methods_and_group_sync() {
        let (_g1, p1) = temp_wal("sync_all_prealloc_metadata");
        let mut w = WalWriter::open(&p1).unwrap();
        if !w.prealloc_supported {
            return;
        }
        assert_eq!(w.current_lsn(), 8);
        assert!(w.prealloc_metadata_dirty);
        w.sync().unwrap();
        assert_eq!(w.last_sync_method, Some(WalSyncMethod::All));
        assert_eq!(w.last_synced_size, w.preallocated_to);
        assert!(!w.prealloc_metadata_dirty);

        w.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
        w.sync().unwrap();
        assert_eq!(w.last_sync_method, Some(WalSyncMethod::Data));
        assert!(w.current_lsn() <= w.last_synced_size);

        let (_g2, p2) = temp_wal("group_sync_data_preallocated_append");
        let mut w = WalWriter::open(&p2).unwrap();
        w.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
        w.sync().unwrap();
        assert_eq!(w.last_sync_method, Some(WalSyncMethod::All));
        w.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
        let sync = w.drain_for_group_sync().unwrap();
        assert_eq!(sync.method, WalSyncMethod::Data);
        sync.sync().unwrap();
        w.mark_durable(&sync);
        assert_eq!(w.last_sync_method, Some(WalSyncMethod::Data));
        assert_eq!(w.durable_lsn(), w.current_lsn());
    }

    #[test]
    fn bufwriter_coalescing_drains_and_reopen_contract() {
        let (_g1, p1) = temp_wal("bufwriter_coalesce");
        let mut w = WalWriter::open(&p1).unwrap();
        for tx in 0..100u64 {
            w.append(&WalRecord::Begin { tx_id: tx }).unwrap();
        }
        assert_eq!(w.current_lsn(), 8 + 100 * 29);
        assert_eq!(
            file_len(&p1),
            8,
            "BufWriter leaked bytes to disk before sync"
        );
        w.sync().unwrap();
        assert_eq!(file_len(&p1), w.current_lsn());
        assert_eq!(w.durable_lsn(), w.current_lsn());

        let (_g2, p2) = temp_wal("flush_until_drains");
        let mut w = WalWriter::open(&p2).unwrap();
        for tx in 0..30u64 {
            w.append(&WalRecord::Begin { tx_id: tx }).unwrap();
        }
        let target = w.current_lsn();
        w.flush_until(target).unwrap();
        assert_eq!((file_len(&p2), w.durable_lsn()), (target, target));

        let (_g3, p3) = temp_wal("truncate_drain");
        let mut w = WalWriter::open(&p3).unwrap();
        for tx in 0..200u64 {
            w.append(&WalRecord::Begin { tx_id: tx }).unwrap();
        }
        assert_eq!(file_len(&p3), 8);
        w.truncate().unwrap();
        assert_eq!((file_len(&p3), w.current_lsn(), w.durable_lsn()), (8, 8, 8));
        w.append(&WalRecord::Begin { tx_id: 99 }).unwrap();
        w.sync().unwrap();
        assert_eq!(file_len(&p3), 8 + 29);

        let (_g4, p4) = temp_wal("reopen_synced_only");
        let synced_lsn;
        {
            let mut w = WalWriter::open(&p4).unwrap();
            w.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
            w.sync().unwrap();
            synced_lsn = w.current_lsn();
            for tx in 100..120u64 {
                w.append(&WalRecord::Begin { tx_id: tx }).unwrap();
            }
        }
        assert!(WalWriter::open(&p4).unwrap().durable_lsn() >= synced_lsn);
    }

    #[test]
    fn segment_preallocation_bounds_logical_len_truncate_and_recovery() {
        let seg = reddb_file::MAIN_WAL_SEGMENT_BYTES;
        for (input, expected) in [
            (0, seg),
            (8, seg),
            (seg - 1, seg),
            (seg, 2 * seg),
            (seg + 1, 2 * seg),
        ] {
            assert_eq!(reddb_file::next_main_wal_segment_boundary(input), expected);
        }

        let (_g1, p1) = temp_wal("prealloc_open_truncate");
        let mut w = WalWriter::open(&p1).unwrap();
        if w.prealloc_supported {
            assert_eq!(w.preallocated_to, seg);
            assert!(allocated_bytes(&p1) >= seg);
            assert_eq!(file_len(&p1), 8);
        }
        for tx in 0..50u64 {
            w.append(&WalRecord::Begin { tx_id: tx }).unwrap();
        }
        w.sync().unwrap();
        assert_eq!(file_len(&p1), 8 + 50 * 29, "preallocation inflated i_size");
        assert_eq!(w.current_lsn(), file_len(&p1));

        w.truncate().unwrap();
        assert_eq!((w.current_lsn(), file_len(&p1)), (8, 8));
        if w.prealloc_supported {
            assert_eq!(w.preallocated_to, seg);
            assert!(allocated_bytes(&p1) >= seg);
        }

        let (_g2, p2) = temp_wal("prealloc_recover");
        {
            let mut w = WalWriter::open(&p2).unwrap();
            w.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
            w.append(&WalRecord::PageWrite {
                tx_id: 1,
                page_id: 7,
                data: vec![1, 2, 3, 4],
            })
            .unwrap();
            w.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
            w.sync().unwrap();
        }
        let records = read_records(&p2);
        assert_eq!(records.len(), 3);
        assert_eq!(records[0], WalRecord::Begin { tx_id: 1 });
        assert_eq!(records[2], WalRecord::Commit { tx_id: 1 });
    }

    #[test]
    fn published_wal_grows_and_truncates_only_at_its_new_path() {
        let (_tmp, temporary) = temp_wal("retained_tmp");
        let (_dest, path) = temp_wal("retained_live");
        let mut writer = WalWriter::open_preallocated(&temporary).unwrap();
        writer.rename_to(&path).unwrap();
        let record = WalRecord::TxCommitBatch {
            tx_id: 1,
            actions: vec![vec![42; reddb_file::PREALLOC_WAL_INITIAL_BYTES as usize]],
        };
        writer.append_bytes(&record.encode()).unwrap();
        writer.sync().unwrap();
        assert_eq!(read_records(&path), [record]);
        writer.truncate().unwrap();
        assert!(read_records(&path).is_empty());
        assert!(!temporary.exists());
    }

    #[test]
    fn v4_preallocated_wal_round_trip_grow_truncate_and_reopen() {
        let (_guard, path) = temp_wal("v4_prealloc_roundtrip");
        let mut expected = Vec::new();
        {
            let mut w = WalWriter::open_preallocated(&path).expect("open_preallocated");
            assert!(w.preallocated_v4);
            assert_eq!(file_len(&path), reddb_file::PREALLOC_WAL_INITIAL_BYTES);
            for i in 0..90u64 {
                let rec = WalRecord::TxCommitBatch {
                    tx_id: i + 1,
                    actions: vec![vec![(i % 251) as u8; 3_500]],
                };
                w.append(&rec).unwrap();
                expected.push(rec);
            }
            w.sync().unwrap();
            #[cfg(any(windows, target_os = "linux"))]
            assert_eq!(
                w.last_sync_method,
                Some(WalSyncMethod::WriteThrough),
                "V4 preallocated WAL must use OS write-through inside synced VDL"
            );
            assert_eq!(file_len(&path), 512 * 1024);
        }
        {
            let mut w = WalWriter::open_preallocated(&path).expect("reopen v4");
            assert!(w.current_lsn() < 400_000);
            let extra = WalRecord::TxCommitBatch {
                tx_id: 999,
                actions: vec![b"post-reopen-payload".to_vec()],
            };
            w.append(&extra).unwrap();
            w.sync().unwrap();
            expected.push(extra);
        }
        assert_eq!(read_records(&path), expected);

        {
            let mut w = WalWriter::open_preallocated(&path).expect("reopen for truncate");
            w.truncate().unwrap();
            assert_eq!(w.current_lsn(), 8);
            assert_eq!(WalReader::open(&path).unwrap().iter().count(), 0);
            let raw = std::fs::read(&path).unwrap();
            assert_eq!(&raw[..8], &reddb_file::encode_wal_file_header_v4());
            assert!(
                raw[8..].iter().all(|&b| b == 0),
                "truncate must zero every byte past header"
            );
            w.append(&WalRecord::Begin { tx_id: 42 }).unwrap();
            w.sync().unwrap();
        }
        assert_eq!(read_records(&path), vec![WalRecord::Begin { tx_id: 42 }]);
    }

    #[test]
    fn v4_preallocated_wal_torn_tail_recovers_while_bitrot_fails_closed() {
        use std::io::{Seek, Write};
        let (_guard, path) = temp_wal("v4_torn_and_bitrot");
        let valid_lsn = {
            let mut w = WalWriter::open_preallocated(&path).unwrap();
            for tx in 1..=5u64 {
                w.append(&WalRecord::TxCommitBatch {
                    tx_id: tx,
                    actions: vec![format!("committed-batch-{tx}").into_bytes()],
                })
                .unwrap();
            }
            w.sync().unwrap();
            w.current_lsn()
        };

        let full_6 = WalRecord::TxCommitBatch {
            tx_id: 6,
            actions: vec![b"this-record-will-be-torn-mid-write-on-power-loss".to_vec()],
        }
        .encode();
        {
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            f.seek(SeekFrom::Start(valid_lsn)).unwrap();
            f.write_all(&full_6[..full_6.len() / 2]).unwrap();
            f.sync_all().unwrap();
        }
        {
            let mut iter = WalReader::open(&path).unwrap().iter();
            for tx in 1..=5u64 {
                let (_, rec) = iter.next().unwrap().unwrap();
                assert!(matches!(rec, WalRecord::TxCommitBatch { tx_id, .. } if tx_id == tx));
            }
            let err = iter.next().unwrap().expect_err("torn tail must fail");
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
            assert_eq!(iter.next_record_lsn(), valid_lsn);
        }
        {
            let mut w = WalWriter::open_preallocated(&path).unwrap();
            assert_eq!(w.current_lsn(), valid_lsn);
            w.truncate_incomplete_tail(valid_lsn).unwrap();
            w.append(&WalRecord::TxCommitBatch {
                tx_id: 6,
                actions: vec![b"clean-sixth-commit".to_vec()],
            })
            .unwrap();
            w.sync().unwrap();
        }
        let recovered: Vec<_> = WalReader::open(&path)
            .unwrap()
            .iter()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(recovered.len(), 6);

        let rec6_pos = recovered[5].0;
        {
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            let mut byte = [0u8; 1];
            f.seek(SeekFrom::Start(rec6_pos + 20)).unwrap();
            io::Read::read_exact(&mut f, &mut byte).unwrap();
            byte[0] ^= 0x01;
            f.seek(SeekFrom::Start(rec6_pos + 20)).unwrap();
            f.write_all(&byte).unwrap();
            f.sync_all().unwrap();
        }
        let err = WalReader::open(&path)
            .unwrap()
            .iter()
            .collect::<Result<Vec<_>, _>>()
            .expect_err("bitrot must fail closed");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn v4_preallocated_open_remains_backward_compatible_with_legacy_v3() {
        let (_guard, path) = temp_wal("v4_opens_v3");
        {
            let mut v3 = WalWriter::open(&path).unwrap();
            v3.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
            v3.sync().unwrap();
        }
        {
            let mut reopened = WalWriter::open_preallocated(&path).unwrap();
            assert!(!reopened.preallocated_v4);
            reopened.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
            reopened.sync().unwrap();
        }
        assert_eq!(
            read_records(&path),
            vec![
                WalRecord::Begin { tx_id: 1 },
                WalRecord::Commit { tx_id: 1 }
            ]
        );
    }

    #[test]
    fn v4_wal_adapts_sync_and_prealloc_to_filesystem_profile() {
        #[derive(Clone)]
        struct ProfiledVfs(reddb_file::FsProfile);
        impl Vfs for ProfiledVfs {
            type File = reddb_file::vfs::StdFile;
            fn open(&self, p: &Path, m: OpenMode) -> io::Result<Self::File> {
                StdVfs.open(p, m)
            }
            fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
                StdVfs.rename(a, b)
            }
            fn sync_dir(&self, d: &Path) -> io::Result<()> {
                StdVfs.sync_dir(d)
            }
            fn create_dir_all(&self, d: &Path) -> io::Result<()> {
                StdVfs.create_dir_all(d)
            }
            fn read_dir(&self, d: &Path) -> io::Result<Vec<reddb_file::vfs::VfsDirEntry>> {
                StdVfs.read_dir(d)
            }
            fn remove_file(&self, p: &Path) -> io::Result<()> {
                StdVfs.remove_file(p)
            }
            fn remove_dir_all(&self, p: &Path) -> io::Result<()> {
                StdVfs.remove_dir_all(p)
            }
            fn exists(&self, p: &Path) -> bool {
                StdVfs.exists(p)
            }
            fn is_file(&self, p: &Path) -> bool {
                StdVfs.is_file(p)
            }
            fn fs_profile(&self, _: &Path) -> reddb_file::FsProfile {
                self.0.clone()
            }
        }

        let (_g, path) = temp_wal("fs_fat32");
        let vfs = ProfiledVfs(reddb_file::FsProfile::from_kind(
            reddb_file::FsKind::Fat32,
            "FAT32",
            4096,
        ));
        let mut w = WalWriter::open_preallocated_with_vfs(vfs, &path).unwrap();
        assert!(!w.fua_effective, "FAT32 must not enable FUA write-through");
        w.append(&WalRecord::TxCommitBatch {
            tx_id: 1,
            actions: vec![vec![0xAB; 300 * 1024]],
        })
        .unwrap();
        w.sync().unwrap();
        assert_eq!(w.last_sync_method, Some(WalSyncMethod::Data));
        assert_eq!(
            file_len(&path),
            512 * 1024,
            "FAT32 growth must use 256 KiB steps"
        );

        for (tag, kind, expected_sync, expect_no_fua) in [
            ("fs_nfs", reddb_file::FsKind::Nfs, WalSyncMethod::Data, true),
            ("fs_zfs", reddb_file::FsKind::Zfs, WalSyncMethod::Data, true),
            (
                "fs_tmpfs",
                reddb_file::FsKind::Tmpfs,
                WalSyncMethod::WriteThrough,
                false,
            ),
        ] {
            let (_g, path) = temp_wal(tag);
            let vfs = ProfiledVfs(reddb_file::FsProfile::from_kind(kind, kind.as_str(), 4096));
            let mut w = WalWriter::open_preallocated_with_vfs(vfs, &path).unwrap();
            if expect_no_fua {
                assert!(!w.fua_effective, "{tag} must not enable FUA write-through");
            }
            w.append(&WalRecord::Begin { tx_id: 7 }).unwrap();
            w.sync().unwrap();
            assert_eq!(w.last_sync_method, Some(expected_sync));
        }
    }
}
