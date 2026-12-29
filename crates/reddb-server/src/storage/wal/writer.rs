use super::record::{WalRecord, WAL_DEFAULT_TERM};
use reddb_file::{OpenMode, StdVfs, Vfs, VfsFile};
use std::io::{self, Read, Seek, SeekFrom};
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
    fault: WriteFault,
}

/// Tears the first write that crosses a limit. Only tests can arm it.
#[derive(Default)]
struct WriteFault {
    #[cfg(test)]
    after: Option<usize>,
}

impl WriteFault {
    fn write_all<F: VfsFile>(&mut self, file: &mut F, bytes: &[u8]) -> io::Result<()> {
        #[cfg(test)]
        if let Some(limit) = self.after {
            if bytes.len() > limit {
                self.after = None;
                file.write_all(&bytes[..limit])?;
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    "injected disk full",
                ));
            }
            self.after = Some(limit - bytes.len());
        }
        file.write_all(bytes)
    }
}

impl<F: VfsFile> VfsBufWriter<F> {
    fn with_capacity(capacity: usize, file: F) -> Self {
        Self {
            file,
            buffer: Vec::with_capacity(capacity),
            write_error: None,
            fault: WriteFault::default(),
        }
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.check_write_error()?;
        if self.buffer.len() + bytes.len() > self.buffer.capacity() {
            self.flush()?;
        }
        if bytes.len() >= self.buffer.capacity() {
            let result = self.fault.write_all(&mut self.file, bytes);
            self.record_write_result(result)
        } else {
            self.buffer.extend_from_slice(bytes);
            Ok(())
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.check_write_error()?;
        if !self.buffer.is_empty() {
            let result = self.fault.write_all(&mut self.file, &self.buffer);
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

    #[cfg(target_os = "linux")]
    fn is_buf_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    #[cfg(all(test, target_os = "linux"))]
    fn has_test_fault(&self) -> bool {
        self.fault.after.is_some()
    }
}

impl<F: VfsFile> Drop for VfsBufWriter<F> {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

struct RawReader<'a, F: VfsFile>(&'a mut F);

impl<F: VfsFile> Read for RawReader<'_, F> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf)
    }
}

impl<F: VfsFile> Seek for RawReader<'_, F> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.0.seek(pos)
    }
}

/// What the opening of a V4 log found in it.
struct ScannedLog {
    /// Behind the last record.
    records_end: u64,
    /// Behind everything that could be read: marks can follow the last record.
    end: u64,
    last_wave_start: Option<u64>,
    /// The log ends in a write that never finished. Recovery decides whether
    /// it can be cut, see [`WalWriter::truncate_incomplete_tail`].
    incomplete_tail: bool,
    /// The last write is not complete, and only zeros stand in its place.
    dropped_end: bool,
    /// Bytes of the last write that lie behind the end of the file.
    missing: u64,
}

pub(crate) fn refused_at_a_start(log: &Path, error: &io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("cannot write to the log {}: {error}", log.display()),
    )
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
    /// The header of the V4 log says that its first write begins with a mark.
    header_marked: bool,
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
    /// Optional hardware-tuned V4 preallocation growth cap (`AutoTuningPlan::wal_prealloc_bytes`).
    prealloc_target_bytes: Option<u64>,
    /// Probed Linux `io_uring` ring handle for single-syscall linked
    /// `IORING_OP_WRITE | IOSQE_IO_LINK` + `IORING_OP_FSYNC` durability.
    /// `None` on non-Linux targets, volatile filesystems, or restricted containers.
    io_uring: Option<reddb_file::IoUringWalHandle>,
    /// Set after positional `io_uring` writes so any subsequent cursor-based
    /// `VfsFile` write re-seeks lazily to `current_lsn`.
    cursor_desynced: bool,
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

    /// Open a V4 preallocated WAL with an explicit hardware-tuned growth cap
    /// (e.g. from `AutoTuningPlan::wal_prealloc_bytes`).
    pub fn open_preallocated_with_target<P: AsRef<Path>>(
        path: P,
        prealloc_target_bytes: Option<u64>,
    ) -> io::Result<Self> {
        Self::open_impl(StdVfs, path.as_ref(), true, prealloc_target_bytes)
    }
}

impl<V: Vfs> WalWriter<V> {
    #[cfg(test)]
    pub(crate) fn test_fail_flush_after(&mut self, bytes: usize) {
        self.file.fault.after = Some(bytes);
    }

    /// Open a WAL file through `vfs`. Creates it if it doesn't exist.
    pub fn open_with_vfs<P: AsRef<Path>>(vfs: V, path: P) -> io::Result<Self> {
        Self::open_impl(vfs, path.as_ref(), false, None)
    }

    /// Open a WAL file through `vfs` using V4 preallocated fixed-VDL mode for
    /// new files (or existing V4 files).
    pub fn open_preallocated_with_vfs<P: AsRef<Path>>(vfs: V, path: P) -> io::Result<Self> {
        Self::open_impl(vfs, path.as_ref(), true, None)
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

    /// Read an existing V4 log through `raw` to find where it goes on: behind
    /// its last mark or record, or in front of a write that never finished.
    fn scan_v4(
        raw: &mut V::File,
        header: reddb_file::WalFileHeader,
        file_len: u64,
    ) -> io::Result<ScannedLog> {
        raw.seek(SeekFrom::Start(reddb_file::WAL_FILE_HEADER_BYTES as u64))?;
        let reader = io::BufReader::with_capacity(WAL_BUFFER_BYTES, RawReader(raw));
        let mut frames = reddb_file::WalFrames::new(reader, header, WAL_DEFAULT_TERM);
        let incomplete_tail = loop {
            match frames.next() {
                Some(Ok(_)) => {}
                None => break false,
                Some(Err(error)) if error.kind() == io::ErrorKind::UnexpectedEof => break true,
                Some(Err(error)) => return Err(error),
            }
        };
        Ok(ScannedLog {
            records_end: frames.records_end(),
            end: frames.position(),
            last_wave_start: frames.last_wave_start(),
            incomplete_tail,
            dropped_end: !incomplete_tail && frames.last_wave_is_shorter(),
            missing: frames
                .last_wave_end()
                .map_or(0, |end| end.saturating_sub(file_len)),
        })
    }

    /// Write `[start, end)` again with the same bytes. After a failed flush the
    /// system can forget that it still holds data the disk never got, and the
    /// next flush then succeeds without it.
    fn write_again(raw: &mut V::File, start: u64, end: u64) -> io::Result<()> {
        let mut part = vec![0u8; (end - start).min(1024 * 1024) as usize];
        let mut at = start;
        while at < end {
            let length = (end - at).min(part.len() as u64) as usize;
            raw.seek(SeekFrom::Start(at))?;
            raw.read_exact(&mut part[..length])?;
            raw.seek(SeekFrom::Start(at))?;
            raw.write_all(&part[..length])?;
            at += length as u64;
        }
        Ok(())
    }

    fn open_impl(
        vfs: V,
        path: &Path,
        prefer_v4: bool,
        prealloc_target_bytes: Option<u64>,
    ) -> io::Result<Self> {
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
        let mut existing_len = raw.file_len()?;
        let header = reddb_file::read_wal_file_header(&mut RawReader(&mut raw))?;
        if header.is_none() && existing_len > 0 {
            // A power cut while the log was made or emptied: nothing is in it.
            raw.set_len(0)?;
            existing_len = 0;
        }
        raw.seek(SeekFrom::Start(0))?;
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

        let mut header_marked = false;
        let mut scanned = None;
        let (current_lsn, preallocated_v4, synced_vdl_len) = if let Some(decoded) = header {
            if decoded.version == reddb_file::WAL_FILE_VERSION_V4 {
                // Reopening after a small or interrupted checkpoint must not need
                // free space: growth waits until an append actually needs it.
                header_marked = decoded.marked;
                let found = Self::scan_v4(&mut raw, decoded, existing_len)?;
                if found.missing > 0 {
                    // No crash shortens the file, but a copy can end too early.
                    tracing::warn!(
                        path = %path.display(),
                        byte = found.records_end,
                        missing_bytes = found.missing,
                        "the log file ends before its last write does; the rest of this write \
                         is dropped, although it can have been confirmed"
                    );
                }
                if let Some(start) = found.last_wave_start.filter(|_| !fs_profile.is_volatile) {
                    Self::write_again(&mut raw, start, found.end)
                        .map_err(|error| refused_at_a_start(path, &error))?;
                }
                let logical_end = if found.incomplete_tail {
                    found.records_end
                } else {
                    found.end
                };
                raw.seek(SeekFrom::Start(logical_end))?;
                scanned = Some(found);
                (logical_end, true, existing_len)
            } else {
                let end = raw.seek(SeekFrom::End(0))?;
                (end, false, end)
            }
        } else if prefer_v4 {
            header_marked = true;
            raw.write_all(&reddb_file::encode_marked_wal_file_header())?;
            // Before the zeros: the disk could get only those in a power cut,
            // and zeros in place of the header are damage.
            if !fs_profile.is_volatile {
                raw.sync_all()?;
            }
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
        };

        // A process killed between a write and its flush leaves records that only
        // the system's memory holds. Recovery reads them and `durable_lsn` counts
        // them, but a write-through append flushes only its own range: a power cut
        // would then leave a hole in front of records that were confirmed.
        if existing_len > 0 && !fs_profile.is_volatile {
            raw.sync_all()
                .map_err(|error| refused_at_a_start(path, &error))?;
        }

        let sync_handle = Arc::new(raw.try_clone()?);
        let io_uring = if !fs_profile.is_volatile {
            #[cfg(target_os = "linux")]
            {
                if raw.raw_fd().is_some() {
                    reddb_file::IoUringWalHandle::try_probe()
                } else {
                    None
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                reddb_file::IoUringWalHandle::try_probe()
            }
        } else {
            None
        };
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
            header_marked,
            synced_vdl_len,
            fs_profile,
            vfs,
            path: path.to_path_buf(),
            fua_effective,
            prealloc_target_bytes,
            io_uring,
            cursor_desynced: false,
            #[cfg(test)]
            last_sync_method: None,
        };
        if !preallocated_v4 {
            writer.ensure_preallocated()?;
        }
        if let Some(found) = scanned.filter(|found| !found.incomplete_tail) {
            writer
                .close_scanned_log(&found)
                .map_err(|error| refused_at_a_start(path, &error))?;
        }
        Ok(writer)
    }

    /// Make the next write to an existing log one whose loss can be told from
    /// damage: behind a mark, or as the first one of a marked log.
    fn close_scanned_log(&mut self, found: &ScannedLog) -> io::Result<()> {
        let header_len = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        if found.dropped_end && found.missing == 0 {
            tracing::warn!(
                path = %self.path.display(),
                byte = found.records_end,
                "the last write to the log never finished; its end is dropped"
            );
        }
        if found.records_end > header_len {
            // It must not need free space: a start has to work on a full disk.
            // Behind a dropped end there is no other way: the next write would
            // be judged by the mark of the write that was cut.
            return self.mark_end(found.dropped_end);
        }
        if found.end > header_len {
            // Nothing but marks: an empty log.
            return self.truncate();
        }
        if !self.header_marked {
            let mut result = self.write_marked_header();
            if result.is_ok() && !self.fs_profile.is_volatile {
                result = self.file.get_ref().sync_all();
            }
            self.file.record_write_result(result)?;
        }
        Ok(())
    }

    /// Only an empty log can get this header. The caller flushes it.
    fn write_marked_header(&mut self) -> io::Result<()> {
        let raw = self.file.get_mut();
        raw.seek(SeekFrom::Start(0))?;
        raw.write_all(&reddb_file::encode_marked_wal_file_header())?;
        raw.seek(SeekFrom::Start(reddb_file::WAL_FILE_HEADER_BYTES as u64))?;
        self.header_marked = true;
        Ok(())
    }

    /// Write and flush a mark of its own behind the last record of a V4 log.
    /// Without it the next write is judged by the mark of an earlier write
    /// that was cut, or by none. An empty log gets none. If the reserve is
    /// full and must not grow, the log stays as it is.
    pub(crate) fn mark_end(&mut self, grow: bool) -> io::Result<()> {
        let start = self.current_lsn;
        let end = start + reddb_file::WAL_WAVE_MARK_BYTES as u64;
        if !self.preallocated_v4
            || start <= reddb_file::WAL_FILE_HEADER_BYTES as u64
            || (!grow && end > self.synced_vdl_len)
        {
            return Ok(());
        }
        let mut mark = [0u8; reddb_file::WAL_WAVE_MARK_BYTES];
        reddb_file::complete_wal_wave_mark(&mut mark, start)?;
        self.append_bytes_and_sync(&mark)?;
        Ok(())
    }

    /// Whether every write to this log has to begin with a mark.
    pub(crate) fn takes_marks(&self) -> bool {
        self.preallocated_v4
    }

    /// Return the probed filesystem profile for this WAL file.
    pub fn fs_profile(&self) -> &reddb_file::FsProfile {
        &self.fs_profile
    }

    /// Whether this writer is using the probed Linux `io_uring` linked
    /// `WRITE + FSYNC` backend.
    pub fn io_uring_active(&self) -> bool {
        self.io_uring.is_some()
    }

    #[inline]
    fn resync_cursor_if_needed(&mut self) -> io::Result<()> {
        if self.cursor_desynced {
            self.file
                .get_mut()
                .seek(SeekFrom::Start(self.current_lsn))?;
            self.cursor_desynced = false;
        }
        Ok(())
    }

    /// Keep buffered growth writes on the same file as the open WAL handle.
    pub(crate) fn rename_to(&mut self, destination: &Path) -> io::Result<()> {
        self.vfs.rename(&self.path, destination)?;
        self.path = destination.to_path_buf();
        Ok(())
    }

    fn open_buffered(&self) -> io::Result<V::File> {
        // The WAL already exists. Never recreate a missing name as a second WAL.
        self.vfs.open(
            &self.path,
            OpenMode {
                create: false,
                ..OpenMode::create_keep()
            },
        )
    }

    fn capped_prealloc_size(
        fs_profile: &reddb_file::FsProfile,
        needed_end: u64,
        prealloc_target_bytes: Option<u64>,
    ) -> u64 {
        let base = reddb_file::next_prealloc_wal_size_with_cap(needed_end, prealloc_target_bytes);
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
        let target =
            Self::capped_prealloc_size(&self.fs_profile, needed_end, self.prealloc_target_bytes);
        // A partial zero fill can leave the cursor beyond the append frontier.
        let result = self.extend_v4(self.synced_vdl_len, target, self.current_lsn);
        self.file.record_write_result(result)
    }

    fn extend_v4(&mut self, old_vdl: u64, target: u64, resume_pos: u64) -> io::Result<()> {
        let growth = target.saturating_sub(old_vdl);
        let zeroed_buffered = if self.file.get_ref().is_write_through() && growth > 64 * 1024 {
            // Avoid issuing dozens of sequential synchronous FUA writes to
            // zero-extend a multi-MiB V4 growth step: write zeros through a
            // buffered handle into the page cache and flush durably once via
            // `sync_all()` below (identical crash-safety before `synced_vdl_len`
            // advances).
            match self.open_buffered() {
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
        self.cursor_desynced = false;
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
        self.ensure_preallocated_for(self.current_lsn)
    }

    fn ensure_preallocated_for(&mut self, frontier: u64) -> io::Result<()> {
        if !self.prealloc_supported {
            return Ok(());
        }
        let target = reddb_file::next_main_wal_segment_boundary(frontier);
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
        self.resync_cursor_if_needed()?;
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
            let target = Self::capped_prealloc_size(
                &self.fs_profile,
                needed_end,
                self.prealloc_target_bytes,
            );
            if let Ok(mut buffered) = self.open_buffered() {
                let result = (|| -> io::Result<()> {
                    buffered.seek(SeekFrom::Start(record_lsn))?;
                    self.file.fault.write_all(&mut buffered, bytes)?;
                    if target > needed_end {
                        Self::zero_fill_range(&mut buffered, needed_end, target)?;
                    }
                    if !self.fs_profile.is_volatile {
                        buffered.sync_all()?;
                    }
                    self.file.get_mut().seek(SeekFrom::Start(needed_end))?;
                    Ok(())
                })();
                // Even a padding or sync error may leave the whole batch on disk.
                self.file.record_write_result(result)?;
                self.current_lsn = needed_end;
                self.durable_lsn = needed_end;
                self.synced_vdl_len = target;
                self.preallocated_to = target;
                self.last_synced_size = target;
                self.prealloc_metadata_dirty = false;
                self.cursor_desynced = false;
                return Ok(record_lsn);
            }
        }
        self.ensure_v4_capacity(needed_end)?;
        self.resync_cursor_if_needed()?;
        self.file.write_all(bytes)?;
        self.current_lsn = needed_end;
        self.ensure_preallocated()?;
        Ok(record_lsn)
    }

    /// Append already-encoded WAL bytes and make them durable in one call.
    ///
    /// On Linux kernels where `io_uring` is permitted (and not disabled via
    /// `REDDB_WAL_IO_URING=0`), submits a single linked
    /// `IORING_OP_WRITE | IOSQE_IO_LINK` + `IORING_OP_FSYNC` chain in one
    /// `io_uring_enter` syscall; falls back seamlessly to `append_bytes` +
    /// `sync` on all other platforms or when containers block `io_uring`.
    pub fn append_bytes_and_sync(&mut self, bytes: &[u8]) -> io::Result<u64> {
        self.file.check_write_error()?;
        if bytes.is_empty() {
            self.sync()?;
            return Ok(self.current_lsn);
        }
        #[cfg(target_os = "linux")]
        {
            let record_lsn = self.current_lsn;
            let needed_end = record_lsn.saturating_add(bytes.len() as u64);
            let use_large_v4_shortcut = self.preallocated_v4
                && needed_end > self.synced_vdl_len
                && bytes.len() >= 256 * 1024
                && self.file.get_ref().is_write_through();
            #[cfg(test)]
            let fault_armed = self.file.has_test_fault();
            #[cfg(not(test))]
            let fault_armed = false;

            if self.io_uring.is_some()
                && !use_large_v4_shortcut
                && !fault_armed
                && self.file.is_buf_empty()
            {
                if let Some(fd) = self.file.get_ref().raw_fd() {
                    self.ensure_v4_capacity(needed_end)?;
                    self.ensure_preallocated_for(needed_end)?;
                    let method = self.next_sync_method_for_end(needed_end);
                    let sync_mode = match method {
                        WalSyncMethod::WriteThrough => reddb_file::IoUringSyncMode::None,
                        WalSyncMethod::Data => reddb_file::IoUringSyncMode::DataSync,
                        WalSyncMethod::All => reddb_file::IoUringSyncMode::FullSync,
                    };
                    let ring_result = self
                        .io_uring
                        .as_mut()
                        .expect("io_uring checked above")
                        .write_and_sync(fd, record_lsn, bytes, sync_mode);
                    match ring_result {
                        Ok(()) => {
                            self.current_lsn = needed_end;
                            self.durable_lsn = needed_end;
                            self.cursor_desynced = true;
                            self.mark_sync_complete(method, needed_end);
                            return Ok(record_lsn);
                        }
                        Err(reddb_file::IoUringWriteError::Unsupported(_)) => {
                            // Kernel/seccomp rejected before touching file: permanently
                            // fall back to standard VFS write + fsync.
                            self.io_uring = None;
                        }
                        Err(reddb_file::IoUringWriteError::Io(err)) => {
                            self.file.record_write_result(Err(err))?;
                        }
                    }
                }
            }
        }
        let start = self.append_bytes(bytes)?;
        self.sync()?;
        Ok(start)
    }

    /// Take nothing more: records that callers wait for are gone. Not every
    /// failed append says so by itself, one that finds no room for the reserve
    /// does not.
    pub(crate) fn refuse_writes(&mut self, error: &io::Error) {
        if self.file.write_error.is_none() {
            self.file.write_error = Some(io::Error::new(error.kind(), error.to_string()));
        }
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

    /// Callers have flushed and authorized removal of everything after `valid_lsn`.
    /// Persist the cut before restoring the zero reserve. Zeroing in place can
    /// leave a durable sentinel followed by old records if interrupted. A cut
    /// inside of a block can do the same: the disk can get the zeroed rest of
    /// the block before the new length. Behind `valid_lsn` that only hits a
    /// write that never finished, but an empty log is cut to nothing instead,
    /// and gets a new header.
    fn truncate_v4_to(&mut self, valid_lsn: u64, target: u64) -> io::Result<()> {
        let empty = valid_lsn == reddb_file::WAL_FILE_HEADER_BYTES as u64;
        let result = self
            .file
            .get_ref()
            .set_len(if empty { 0 } else { valid_lsn })
            .and_then(|_| match empty {
                true => self.write_marked_header(),
                false => Ok(()),
            })
            .and_then(|_| self.file.get_ref().sync_all())
            .and_then(|_| self.extend_v4(valid_lsn, target, valid_lsn));
        // After a failed cut or extension the old append position is unsafe.
        self.file.record_write_result(result)?;
        self.current_lsn = valid_lsn;
        self.durable_lsn = valid_lsn;
        self.mark_sync_complete(WalSyncMethod::All, valid_lsn);
        Ok(())
    }

    /// Drop an ordinary record that recovery proved was interrupted at EOF.
    /// The caller must validate ownership state before invoking this method.
    #[doc(hidden)]
    pub fn truncate_incomplete_tail(&mut self, valid_lsn: u64) -> io::Result<()> {
        if valid_lsn < reddb_file::WAL_FILE_HEADER_BYTES as u64 || valid_lsn > self.current_lsn {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid incomplete WAL tail boundary",
            ));
        }
        self.file.flush()?;
        if self.preallocated_v4 {
            return self.truncate_v4_to(valid_lsn, self.synced_vdl_len);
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
        self.cursor_desynced = false;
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
        if self.durable_lsn >= self.current_lsn {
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
        self.next_sync_method_for_end(self.current_lsn)
    }

    fn next_sync_method_for_end(&self, end_lsn: u64) -> WalSyncMethod {
        if self.fs_profile.is_volatile {
            // RAM-backed tmpfs/ramfs has no non-volatile media to flush.
            WalSyncMethod::WriteThrough
        } else if self.preallocated_v4 && self.fua_effective && end_lsn <= self.synced_vdl_len {
            WalSyncMethod::WriteThrough
        } else if !self.prealloc_metadata_dirty && end_lsn <= self.last_synced_size {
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
            // A small cycle needs just one buffer. Rebuilding the full initial
            // reserve here also reopens a second handle on write-through disks.
            let final_vdl = if self.current_lsn <= WAL_BUFFER_BYTES as u64 {
                WAL_BUFFER_BYTES as u64
            } else if self.synced_vdl_len > 1024 * 1024 {
                reddb_file::PREALLOC_WAL_INITIAL_BYTES
            } else {
                self.synced_vdl_len
            };
            return self.truncate_v4_to(header_len, final_vdl);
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
        self.cursor_desynced = false;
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
    use super::*;
    use std::path::PathBuf;

    struct FileGuard {
        path: PathBuf,
    }

    impl Drop for FileGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn temp_wal(name: &str) -> (FileGuard, PathBuf) {
        let path = reddb_file::layout::wal_component_temp_path(
            &std::env::temp_dir(),
            "writer",
            name,
            std::process::id(),
        );
        let guard = FileGuard { path: path.clone() };
        let _ = std::fs::remove_file(&path);
        (guard, path)
    }

    #[test]
    fn test_create_new_wal() {
        let (_guard, path) = temp_wal("create");
        let writer = WalWriter::open(&path).expect("open() should succeed");

        // Should start at LSN 8 (after 8-byte header)
        assert_eq!(writer.current_lsn(), 8);
        assert!(path.exists());
    }

    #[test]
    fn test_append_record() {
        let (_guard, path) = temp_wal("append");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");

        let record = WalRecord::Begin { tx_id: 42 };
        let lsn = writer.append(&record).expect("append() should succeed");

        // First record starts at LSN 8
        assert_eq!(lsn, 8);

        // Next record should start after encoded size
        // Begin record (v3 framing): 1 (type) + 8 (term) + 8 (ownership_epoch)
        //   + 8 (tx_id) + 4 (checksum) = 29 bytes
        assert_eq!(writer.current_lsn(), 8 + 29);
    }

    #[test]
    fn test_append_multiple_records() {
        let (_guard, path) = temp_wal("multi");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");

        let lsn1 = writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        let lsn2 = writer
            .append(&WalRecord::Begin { tx_id: 2 })
            .expect("append() should succeed");
        let lsn3 = writer
            .append(&WalRecord::Commit { tx_id: 1 })
            .expect("append() should succeed");

        assert_eq!(lsn1, 8);
        assert_eq!(lsn2, 8 + 29);
        assert_eq!(lsn3, 8 + 29 + 29);
    }

    #[test]
    fn test_page_write_lsn() {
        let (_guard, path) = temp_wal("pagewrite");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");

        // First record
        let lsn1 = writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        assert_eq!(lsn1, 8);

        // PageWrite record (v3 framing): +8 bytes for ownership_epoch vs v2
        let data = vec![1, 2, 3, 4, 5];
        let lsn2 = writer
            .append(&WalRecord::PageWrite {
                tx_id: 1,
                page_id: 100,
                data: data.clone(),
            })
            .expect("value is present");

        assert_eq!(lsn2, 8 + 29); // after Begin

        // Next LSN = lsn2 + (1 + 8 + 8 + 8 + 4 + 4 + 5 + 4) = lsn2 + 42
        assert_eq!(writer.current_lsn(), 8 + 29 + 42);
    }

    #[test]
    fn test_sync() {
        let (_guard, path) = temp_wal("sync");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");

        writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        writer.sync().expect("sync() should succeed");

        // File should be synced, just verify no error
        assert!(path.exists());
    }

    #[test]
    fn test_truncate() {
        let (_guard, path) = temp_wal("truncate");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");

        // Write some records
        writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        writer
            .append(&WalRecord::PageWrite {
                tx_id: 1,
                page_id: 0,
                data: vec![0; 100],
            })
            .expect("value is present");
        writer
            .append(&WalRecord::Commit { tx_id: 1 })
            .expect("append() should succeed");

        let lsn_before = writer.current_lsn();
        assert!(lsn_before > 8);

        // Truncate
        writer.truncate().expect("truncate() should succeed");

        // LSN should be back to 8
        assert_eq!(writer.current_lsn(), 8);

        // File should be 8 bytes (just header)
        let len = std::fs::metadata(&path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(len, 8);
    }

    #[test]
    fn test_reopen_existing() {
        let (_guard, path) = temp_wal("reopen");

        // Create and write
        let lsn_after_write;
        {
            let mut writer = WalWriter::open(&path).expect("open() should succeed");
            writer
                .append(&WalRecord::Begin { tx_id: 1 })
                .expect("append() should succeed");
            writer
                .append(&WalRecord::Commit { tx_id: 1 })
                .expect("append() should succeed");
            lsn_after_write = writer.current_lsn();
        }

        // Reopen
        {
            let writer = WalWriter::open(&path).expect("open() should succeed");
            // Should continue from where we left off
            assert_eq!(writer.current_lsn(), lsn_after_write);
        }
    }

    #[test]
    fn test_checkpoint_record() {
        let (_guard, path) = temp_wal("checkpoint");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");

        // Checkpoint is same size as Begin (v3: 1 + 8 + 8 + 8 + 4 = 29)
        let lsn = writer
            .append(&WalRecord::Checkpoint { lsn: 12345 })
            .expect("value is present");
        assert_eq!(lsn, 8);
        assert_eq!(writer.current_lsn(), 8 + 29);
    }

    // -----------------------------------------------------------------
    // Target 3: durable_lsn / flush_until tests
    // -----------------------------------------------------------------

    #[test]
    fn fresh_wal_has_durable_lsn_at_header_end() {
        let (_guard, path) = temp_wal("durable_init");
        let writer = WalWriter::open(&path).expect("open() should succeed");
        assert_eq!(writer.durable_lsn(), 8);
        assert_eq!(writer.current_lsn(), 8);
    }

    #[test]
    fn flush_until_below_durable_is_noop() {
        let (_guard, path) = temp_wal("flush_noop");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        // After open, durable_lsn == 8.
        let before = writer.durable_lsn();
        writer.flush_until(0).expect("flush_until() should succeed");
        writer.flush_until(8).expect("flush_until() should succeed");
        assert_eq!(writer.durable_lsn(), before);
    }

    #[test]
    fn flush_until_advances_durable_to_current() {
        let (_guard, path) = temp_wal("flush_advance");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        writer
            .append(&WalRecord::Begin { tx_id: 7 })
            .expect("append() should succeed");
        writer
            .append(&WalRecord::Commit { tx_id: 7 })
            .expect("append() should succeed");
        let target = writer.current_lsn();
        // Before flush_until, durable still at the header.
        assert_eq!(writer.durable_lsn(), 8);
        writer
            .flush_until(target)
            .expect("flush_until() should succeed");
        assert_eq!(writer.durable_lsn(), target);
    }

    #[test]
    fn flush_until_is_monotonic() {
        let (_guard, path) = temp_wal("flush_monotonic");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        let lo = writer.current_lsn();
        writer
            .flush_until(lo)
            .expect("flush_until() should succeed");
        let durable_after_lo = writer.durable_lsn();
        writer
            .append(&WalRecord::Commit { tx_id: 1 })
            .expect("append() should succeed");
        let hi = writer.current_lsn();
        writer
            .flush_until(hi)
            .expect("flush_until() should succeed");
        assert!(writer.durable_lsn() >= durable_after_lo);
        // Calling flush_until(lo) after flush_until(hi) is a no-op.
        writer
            .flush_until(lo)
            .expect("flush_until() should succeed");
        assert_eq!(writer.durable_lsn(), hi);
    }

    #[test]
    fn sync_advances_durable_lsn_too() {
        let (_guard, path) = temp_wal("sync_durable");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        writer
            .append(&WalRecord::Begin { tx_id: 9 })
            .expect("append() should succeed");
        let before = writer.durable_lsn();
        let after_append = writer.current_lsn();
        assert!(after_append > before);
        writer.sync().expect("sync() should succeed");
        assert_eq!(writer.durable_lsn(), after_append);
    }

    #[test]
    fn sync_all_is_used_when_wal_size_grew() {
        let (_guard, path) = temp_wal("sync_all_grew");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");

        writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        writer.sync().expect("sync() should succeed");

        assert_eq!(writer.last_sync_method, Some(WalSyncMethod::All));
        assert!(writer.last_synced_size >= writer.current_lsn());
        assert!(!writer.prealloc_metadata_dirty);
    }

    #[test]
    fn first_commit_after_metadata_only_preallocation_uses_sync_all() {
        let (_guard, path) = temp_wal("sync_all_prealloc_metadata");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        if !writer.prealloc_supported {
            return;
        }

        assert_eq!(writer.current_lsn(), 8);
        assert!(writer.prealloc_metadata_dirty);

        // Nothing to confirm yet, so there is no barrier and the preallocation
        // still waits for one.
        writer.sync().expect("sync() should succeed");
        assert_eq!(writer.last_sync_method, None);
        assert!(writer.prealloc_metadata_dirty);

        writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        writer.sync().expect("sync() should succeed");

        assert_eq!(writer.last_sync_method, Some(WalSyncMethod::All));
        assert_eq!(writer.last_synced_size, writer.preallocated_to);
        assert!(!writer.prealloc_metadata_dirty);
    }

    #[test]
    fn sync_skips_the_barrier_when_the_wal_is_already_durable() {
        let (_guard, path) = temp_wal("sync_data_unchanged");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");

        writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        writer.sync().expect("sync() should succeed");
        let synced_size = writer.last_synced_size;
        assert!(writer.last_sync_method.take().is_some());
        assert_eq!(writer.durable_lsn(), writer.current_lsn());
        if !writer.fs_profile.is_volatile {
            assert_eq!(writer.next_sync_method(), WalSyncMethod::Data);
        }
        writer.sync().expect("sync() should succeed");

        // No new bytes. A redundant sync must not issue another barrier.
        assert_eq!(writer.last_sync_method, None);
        assert_eq!(writer.last_synced_size, synced_size);
        assert_eq!(writer.durable_lsn(), writer.current_lsn());
    }

    #[test]
    fn sync_data_is_used_for_appends_within_synced_preallocation() {
        let (_guard, path) = temp_wal("sync_data_preallocated_append");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        if !writer.prealloc_supported {
            return;
        }

        writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        writer.sync().expect("sync() should succeed");
        assert_eq!(writer.last_sync_method, Some(WalSyncMethod::All));

        writer
            .append(&WalRecord::Commit { tx_id: 1 })
            .expect("append() should succeed");
        writer.sync().expect("sync() should succeed");

        assert_eq!(writer.last_sync_method, Some(WalSyncMethod::Data));
        assert_eq!(writer.durable_lsn(), writer.current_lsn());
        assert!(writer.current_lsn() <= writer.last_synced_size);
    }

    #[test]
    fn group_sync_uses_sync_data_within_synced_preallocation() {
        let (_guard, path) = temp_wal("group_sync_data_preallocated_append");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        if !writer.prealloc_supported {
            return;
        }

        writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        writer.sync().expect("sync() should succeed");
        assert_eq!(writer.last_sync_method, Some(WalSyncMethod::All));

        writer
            .append(&WalRecord::Commit { tx_id: 1 })
            .expect("append() should succeed");
        let sync = writer
            .drain_for_group_sync()
            .expect("drain_for_group_sync() should succeed");
        assert_eq!(sync.method, WalSyncMethod::Data);
        sync.sync().expect("sync() should succeed");
        writer.mark_durable(&sync);

        assert_eq!(writer.last_sync_method, Some(WalSyncMethod::Data));
        assert_eq!(writer.durable_lsn(), writer.current_lsn());
    }

    #[test]
    fn truncate_resets_durable_lsn() {
        let (_guard, path) = temp_wal("truncate_durable");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        writer.sync().expect("sync() should succeed");
        assert!(writer.durable_lsn() > 8);
        writer.truncate().expect("truncate() should succeed");
        assert_eq!(writer.durable_lsn(), 8);
        assert_eq!(writer.current_lsn(), 8);
    }

    #[test]
    fn reopen_initialises_durable_to_current() {
        let (_guard, path) = temp_wal("reopen_durable");
        {
            let mut writer = WalWriter::open(&path).expect("open() should succeed");
            writer
                .append(&WalRecord::Begin { tx_id: 1 })
                .expect("append() should succeed");
            writer.sync().expect("sync() should succeed");
        }
        let writer = WalWriter::open(&path).expect("open() should succeed");
        // After reopen, every byte on disk is durable by definition.
        assert_eq!(writer.durable_lsn(), writer.current_lsn());
    }

    // -----------------------------------------------------------------
    // Perf 1.1: BufWriter coalesces small appends until sync
    // -----------------------------------------------------------------

    #[test]
    fn bufwriter_coalesces_until_sync() {
        // Append 100 small records but DO NOT sync. The on-disk file
        // size must still equal the header (8 bytes) because the
        // bytes are sitting in the BufWriter, not in the kernel.
        let (_guard, path) = temp_wal("bufwriter_coalesce");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        for tx in 0..100u64 {
            writer
                .append(&WalRecord::Begin { tx_id: tx })
                .expect("append() should succeed");
        }
        // current_lsn reflects the in-buffer position. Each v3 Begin record is
        // 29 bytes: 1 (type) + 8 (term) + 8 (ownership_epoch) + 8 (tx_id)
        //   + 4 (checksum).
        assert_eq!(writer.current_lsn(), 8 + 100 * 29);
        // But the file on disk only has the header.
        let on_disk = std::fs::metadata(&path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(on_disk, 8, "BufWriter leaked bytes to disk before sync");
    }

    #[test]
    fn sync_drains_bufwriter_before_fsync() {
        // After sync(), the file size must equal current_lsn — the
        // BufWriter has been flushed and sync_all has hit the kernel.
        let (_guard, path) = temp_wal("sync_drains");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        for tx in 0..50u64 {
            writer
                .append(&WalRecord::Begin { tx_id: tx })
                .expect("append() should succeed");
        }
        writer.sync().expect("sync() should succeed");
        let on_disk = std::fs::metadata(&path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(on_disk, writer.current_lsn());
        assert_eq!(writer.durable_lsn(), writer.current_lsn());
    }

    #[test]
    fn flush_until_drains_bufwriter_too() {
        // flush_until must drain the BufWriter before calling
        // sync_all on the underlying file — otherwise pending bytes
        // never become durable.
        let (_guard, path) = temp_wal("flush_until_drains");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        for tx in 0..30u64 {
            writer
                .append(&WalRecord::Begin { tx_id: tx })
                .expect("append() should succeed");
        }
        let target = writer.current_lsn();
        writer
            .flush_until(target)
            .expect("flush_until() should succeed");
        let on_disk = std::fs::metadata(&path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(on_disk, target);
        assert_eq!(writer.durable_lsn(), target);
    }

    #[test]
    fn truncate_drains_pending_bufwriter_bytes_first() {
        // If truncate did NOT drain BufWriter first, the pending bytes
        // would either land in the post-truncate file (corrupting it
        // with stale records) or be lost. Verify the resulting file
        // contains only a fresh header.
        let (_guard, path) = temp_wal("truncate_drain");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        // Write enough small records to fill some of the 64 KiB buffer
        // but stay below the auto-flush threshold.
        for tx in 0..200u64 {
            writer
                .append(&WalRecord::Begin { tx_id: tx })
                .expect("append() should succeed");
        }
        // Sanity: bytes are buffered.
        assert_eq!(
            std::fs::metadata(&path)
                .expect("metadata() should succeed")
                .len(),
            8
        );

        writer.truncate().expect("truncate() should succeed");
        // After truncate the file is just the header again.
        let on_disk = std::fs::metadata(&path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(on_disk, 8);
        assert_eq!(writer.current_lsn(), 8);
        assert_eq!(writer.durable_lsn(), 8);

        // And we can append again successfully.
        writer
            .append(&WalRecord::Begin { tx_id: 99 })
            .expect("append() should succeed");
        writer.sync().expect("sync() should succeed");
        assert_eq!(
            std::fs::metadata(&path)
                .expect("metadata() should succeed")
                .len(),
            8 + 29
        );
    }

    #[test]
    fn reopen_sees_only_synced_records() {
        // Records that were appended but never sync'd must NOT
        // survive a reopen — they lived in the BufWriter, never made
        // it to the kernel, and the previous WalWriter went out of
        // scope. The new WalWriter reopens the file and reads from
        // EOF, which reflects only the bytes that hit disk.
        //
        // We sync some records, then drop the writer mid-buffer, and
        // assert the reopen LSN matches only the synced prefix.
        let (_guard, path) = temp_wal("reopen_synced_only");
        let synced_lsn;
        {
            let mut writer = WalWriter::open(&path).expect("open() should succeed");
            writer
                .append(&WalRecord::Begin { tx_id: 1 })
                .expect("append() should succeed");
            writer.sync().expect("sync() should succeed");
            synced_lsn = writer.current_lsn();
            // These records are never sync'd before drop. Drop runs
            // BufWriter::flush which DOES write them — see note below.
            for tx in 100..120u64 {
                writer
                    .append(&WalRecord::Begin { tx_id: tx })
                    .expect("append() should succeed");
            }
            // Without a sync, the in-buffer bytes are still pending.
            // BufWriter's Drop impl does flush to the file but does
            // not call sync_all. For reopen-LSN purposes, on-disk
            // bytes count regardless of fsync, so the reopened LSN
            // will reflect the dropped writes too.
        }
        let writer = WalWriter::open(&path).expect("open() should succeed");
        // The reopen LSN reflects what's physically on disk after
        // BufWriter::Drop flushes its buffer. That may or may not
        // include the unsync'd records depending on platform; the
        // contract we care about is that durable_lsn ≥ synced_lsn.
        assert!(writer.durable_lsn() >= synced_lsn);
    }

    // -----------------------------------------------------------------
    // Issue #893: fallocate-based WAL segment preallocation
    // -----------------------------------------------------------------

    /// On-disk blocks reserved by `fallocate`, in bytes. Returns the
    /// allocated size (st_blocks × 512), independent of the logical length.
    fn allocated_bytes(path: &std::path::Path) -> u64 {
        use fs2::FileExt;
        let f = std::fs::File::open(path).expect("open() should succeed");
        f.allocated_size().expect("allocated_size() should succeed")
    }

    #[test]
    fn segment_boundary_rounds_strictly_up() {
        // Always lands one boundary ahead so the reservation stays in front
        // of the write frontier.
        assert_eq!(
            reddb_file::next_main_wal_segment_boundary(0),
            reddb_file::MAIN_WAL_SEGMENT_BYTES
        );
        assert_eq!(
            reddb_file::next_main_wal_segment_boundary(8),
            reddb_file::MAIN_WAL_SEGMENT_BYTES
        );
        assert_eq!(
            reddb_file::next_main_wal_segment_boundary(reddb_file::MAIN_WAL_SEGMENT_BYTES - 1),
            reddb_file::MAIN_WAL_SEGMENT_BYTES
        );
        // Exactly on a boundary still advances to the next one.
        assert_eq!(
            reddb_file::next_main_wal_segment_boundary(reddb_file::MAIN_WAL_SEGMENT_BYTES),
            2 * reddb_file::MAIN_WAL_SEGMENT_BYTES
        );
        assert_eq!(
            reddb_file::next_main_wal_segment_boundary(reddb_file::MAIN_WAL_SEGMENT_BYTES + 1),
            2 * reddb_file::MAIN_WAL_SEGMENT_BYTES
        );
    }

    #[test]
    fn open_preallocates_first_segment() {
        // A freshly opened WAL must reserve a whole segment up front instead
        // of growing incrementally (acceptance #1).
        let (_guard, path) = temp_wal("prealloc_open");
        let writer = WalWriter::open(&path).expect("open() should succeed");
        if !writer.prealloc_supported {
            return; // filesystem without fallocate — feature is a no-op.
        }
        assert_eq!(writer.preallocated_to, reddb_file::MAIN_WAL_SEGMENT_BYTES);
        // The reservation is real on disk, yet the logical file is still just
        // the 8-byte header.
        assert!(allocated_bytes(&path) >= reddb_file::MAIN_WAL_SEGMENT_BYTES);
        assert_eq!(
            std::fs::metadata(&path)
                .expect("metadata() should succeed")
                .len(),
            8
        );
    }

    #[test]
    fn preallocation_does_not_grow_logical_length() {
        // The load-bearing invariant for crash recovery: appending records
        // must NOT inflate the logical file size beyond the real data, or the
        // EOF scan in WalReader would walk into the reserved tail. Holds on
        // every filesystem (fallocate keeps i_size pinned; absent fallocate
        // there is no reservation at all).
        let (_guard, path) = temp_wal("prealloc_logical");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        for tx in 0..50u64 {
            writer
                .append(&WalRecord::Begin { tx_id: tx })
                .expect("append() should succeed");
        }
        writer.sync().expect("sync() should succeed");
        let logical = std::fs::metadata(&path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(logical, 8 + 50 * 29, "preallocation inflated i_size");
        assert_eq!(writer.current_lsn(), logical);
    }

    #[test]
    fn truncate_re_extends_a_fresh_segment() {
        // After checkpoint truncation the WAL must re-extend rather than grow
        // unbounded page-by-page (acceptance #2).
        let (_guard, path) = temp_wal("prealloc_truncate");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        writer.sync().expect("sync() should succeed");

        writer.truncate().expect("truncate() should succeed");

        assert_eq!(writer.current_lsn(), 8);
        assert_eq!(
            std::fs::metadata(&path)
                .expect("metadata() should succeed")
                .len(),
            8
        );
        if writer.prealloc_supported {
            assert_eq!(writer.preallocated_to, reddb_file::MAIN_WAL_SEGMENT_BYTES);
            assert!(allocated_bytes(&path) >= reddb_file::MAIN_WAL_SEGMENT_BYTES);
        }
    }

    #[test]
    fn preallocated_wal_recovers_records_without_trailing_garbage() {
        // End-to-end: a preallocated WAL must read back exactly the records
        // written — the reserved (unwritten) tail must be invisible to the
        // reader, proving crash-recovery is unchanged (acceptance #3).
        use super::super::reader::WalReader;
        let (_guard, path) = temp_wal("prealloc_recover");
        {
            let mut writer = WalWriter::open(&path).expect("open() should succeed");
            writer
                .append(&WalRecord::Begin { tx_id: 1 })
                .expect("append() should succeed");
            writer
                .append(&WalRecord::PageWrite {
                    tx_id: 1,
                    page_id: 7,
                    data: vec![1, 2, 3, 4],
                })
                .expect("value is present");
            writer
                .append(&WalRecord::Commit { tx_id: 1 })
                .expect("append() should succeed");
            writer.sync().expect("sync() should succeed");
        }
        let records: Vec<_> = WalReader::open(&path)
            .expect("value is present")
            .iter()
            .collect::<Result<_, _>>()
            .expect("reader must stop cleanly at real EOF, not in reserved tail");
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].1, WalRecord::Begin { tx_id: 1 });
        assert_eq!(records[2].1, WalRecord::Commit { tx_id: 1 });
    }

    #[test]
    fn v4_preallocated_wal_round_trip_grow_truncate_and_reopen() {
        use super::super::reader::WalReader;
        let (_guard, path) = temp_wal("v4_prealloc_roundtrip");

        // 1. Fresh open preallocates initial 256 KiB zeroed file with V4 header.
        let mut expected = Vec::new();
        {
            let mut writer = WalWriter::open_preallocated(&path).expect("open_preallocated");
            assert!(writer.preallocated_v4);
            assert_eq!(
                std::fs::metadata(&path).expect("meta").len(),
                reddb_file::PREALLOC_WAL_INITIAL_BYTES
            );
            // Cross the 256 KiB -> 1 MiB growth tier with real TxCommitBatch frames.
            for i in 0..90u64 {
                let rec = WalRecord::TxCommitBatch {
                    tx_id: i + 1,
                    actions: vec![vec![(i % 251) as u8; 3_500]],
                };
                writer.append(&rec).expect("append");
                expected.push(rec);
            }
            writer.sync().expect("sync");
            #[cfg(any(windows, target_os = "linux"))]
            assert_eq!(
                writer.last_sync_method,
                Some(WalSyncMethod::WriteThrough),
                "V4 preallocated WAL must use OS write-through inside synced VDL"
            );
            assert_eq!(
                std::fs::metadata(&path).expect("meta grown").len(),
                512 * 1024
            );
        }

        // 2. Reopen via open_preallocated must resume at exact logical end (not 1 MiB).
        {
            let mut writer = WalWriter::open_preallocated(&path).expect("reopen v4");
            assert!(writer.current_lsn() < 400_000);
            let extra = WalRecord::TxCommitBatch {
                tx_id: 999,
                actions: vec![b"post-reopen-payload".to_vec()],
            };
            writer.append(&extra).expect("append after reopen");
            writer.sync().expect("sync after reopen");
            expected.push(extra);
        }

        let read_back: Vec<_> = WalReader::open(&path)
            .expect("reader open")
            .iter()
            .map(|r| r.expect("valid v4 record").1)
            .collect();
        assert_eq!(read_back, expected);

        // 3. Truncate clears logical records in-place and re-enables clean appends.
        {
            let mut writer = WalWriter::open_preallocated(&path).expect("reopen for truncate");
            writer.truncate().expect("truncate");
            assert_eq!(writer.current_lsn(), 8);
            assert_eq!(WalReader::open(&path).expect("reader").iter().count(), 0);
            let raw = std::fs::read(&path).expect("read truncated v4");
            assert_eq!(&raw[..8], &reddb_file::encode_marked_wal_file_header());
            assert!(
                raw[8..].iter().all(|&b| b == 0),
                "truncate must zero every byte past header"
            );

            let fresh = WalRecord::Begin { tx_id: 42 };
            writer.append(&fresh).expect("append after truncate");
            writer.sync().expect("sync after truncate");
        }
        let after_trunc: Vec<_> = WalReader::open(&path)
            .expect("reader after truncate")
            .iter()
            .map(|r| r.expect("post-truncate record").1)
            .collect();
        assert_eq!(after_trunc, vec![WalRecord::Begin { tx_id: 42 }]);
    }

    /// Behind the log stand zeros, so a damaged length finds enough bytes, and
    /// without the zeros it looks like a write that a crash cut off.
    #[test]
    fn v4_damaged_length_with_commits_behind_it_is_no_torn_tail() {
        use super::super::reader::WalReader;
        let (_guard, path) = temp_wal("v4_damaged_length");
        let action = reddb_file::encode_store_wal_action_frame(
            &reddb_file::StoreWalActionFrame::UpsertEntityRecord {
                collection: "t".into(),
                record: vec![7; 100],
            },
        )
        .expect("encode");
        let mut second = 0;
        {
            let mut writer = WalWriter::open_preallocated(&path).expect("open v4");
            for tx_id in 1..=5u64 {
                if tx_id == 2 {
                    second = writer.current_lsn();
                }
                let actions = vec![action.clone()];
                writer
                    .append(&WalRecord::TxCommitBatch { tx_id, actions })
                    .expect("append");
            }
            writer.sync().expect("sync");
        }
        let log = std::fs::read(&path).expect("read log");
        // Type, term, ownership, transaction and count stand before it.
        let length_at = second as usize + 1 + 8 + 8 + 8 + 4;
        let right = action.len() as u32;
        assert_eq!(log[length_at..length_at + 4], right.to_le_bytes());
        for length in [right + 1, 2_000, log.len() as u32 / 2, 300 << 20, u32::MAX] {
            let mut damaged = log.clone();
            damaged[length_at..length_at + 4].copy_from_slice(&length.to_le_bytes());
            std::fs::write(&path, &damaged).expect("write damaged log");
            let mut records = WalReader::open(&path).expect("reader").iter();
            assert!(records.next().expect("first commit").is_ok());
            let error = records.next().expect("second commit").unwrap_err();
            assert_eq!(
                error.kind(),
                io::ErrorKind::InvalidData,
                "{length}: {error}"
            );
            assert!(
                error.to_string().contains(&format!("at byte {second}")),
                "{error}"
            );
        }
    }

    #[test]
    fn v4_preallocated_wal_torn_tail_recovers_while_bitrot_fails_closed() {
        use super::super::reader::WalReader;
        use std::io::{Seek, Write};
        let (_guard, path) = temp_wal("v4_torn_and_bitrot");

        let valid_lsn;
        {
            let mut writer = WalWriter::open_preallocated(&path).expect("open v4");
            for tx in 1..=5u64 {
                writer
                    .append(&WalRecord::TxCommitBatch {
                        tx_id: tx,
                        actions: vec![format!("committed-batch-{tx}").into_bytes()],
                    })
                    .expect("append");
            }
            writer.sync().expect("sync");
            valid_lsn = writer.current_lsn();
        }

        // 1. Simulate a power-loss torn write: write only the first half of a 6th
        //    frame into the pre-zeroed tail, leaving zeros after it.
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
                .expect("raw open");
            f.seek(SeekFrom::Start(valid_lsn)).expect("seek");
            f.write_all(&full_6[..full_6.len() / 2])
                .expect("write half frame");
            f.sync_all().expect("sync");
        }

        {
            let mut iter = WalReader::open(&path).expect("reader").iter();
            for tx in 1..=5u64 {
                let (_, rec) = iter
                    .next()
                    .expect("record exists")
                    .expect("valid committed record");
                assert!(matches!(rec, WalRecord::TxCommitBatch { tx_id, .. } if tx_id == tx));
            }
            let err = iter
                .next()
                .expect("torn tail must surface an error")
                .expect_err("torn tail must fail");
            assert_eq!(
                err.kind(),
                io::ErrorKind::UnexpectedEof,
                "torn tail in preallocated V4 WAL must report UnexpectedEof for recovery"
            );
            assert_eq!(iter.next_record_lsn(), valid_lsn);
        }

        // Recover torn tail cleanly via truncate_incomplete_tail, then append record #6.
        {
            let mut writer = WalWriter::open_preallocated(&path).expect("reopen after torn tail");
            assert_eq!(writer.current_lsn(), valid_lsn);
            writer
                .truncate_incomplete_tail(valid_lsn)
                .expect("zero torn tail");
            writer
                .append(&WalRecord::TxCommitBatch {
                    tx_id: 6,
                    actions: vec![b"clean-sixth-commit".to_vec()],
                })
                .expect("append 6");
            writer.sync().expect("sync 6");
        }
        let recovered: Vec<_> = WalReader::open(&path)
            .expect("reader")
            .iter()
            .collect::<Result<_, _>>()
            .expect("clean recovery after torn tail");
        assert_eq!(recovered.len(), 6);

        // 2. Flip a single bit in the last committed frame (record #6): MUST fail
        //    closed with InvalidData, NEVER silently truncate committed data!
        let rec6_pos = recovered[5].0;
        {
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .expect("raw open");
            let mut byte = [0u8; 1];
            f.seek(SeekFrom::Start(rec6_pos + 20)).expect("seek");
            io::Read::read_exact(&mut f, &mut byte).expect("read");
            byte[0] ^= 0x01;
            f.seek(SeekFrom::Start(rec6_pos + 20)).expect("seek");
            f.write_all(&byte).expect("flip bit");
            f.sync_all().expect("sync");
        }
        let err = WalReader::open(&path)
            .expect("reader")
            .iter()
            .collect::<Result<Vec<_>, _>>()
            .expect_err("bitrot in committed frame must fail closed");
        assert_eq!(
            err.kind(),
            io::ErrorKind::InvalidData,
            "bitrot must report InvalidData, not UnexpectedEof"
        );
    }

    /// A crash does not shorten the log, so what is missing then can have been
    /// confirmed. The server starts, but its log says so (B-1017).
    #[test]
    fn a_log_file_that_ends_inside_its_last_write_gets_a_warning() {
        #[derive(Clone, Default)]
        struct Output(Arc<std::sync::Mutex<Vec<u8>>>);
        impl io::Write for Output {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().write(bytes)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let commit = |tx_id| WalRecord::TxCommitBatch {
            tx_id,
            actions: vec![vec![0xA5; 700]],
        };
        let (_guard, path) = temp_wal("short_log");
        // Two writes of two commits each.
        let (mut starts, mut end) = (Vec::new(), 0);
        {
            let mut writer = WalWriter::open_preallocated(&path).expect("open");
            for tx_id in [1, 3] {
                let start = writer.current_lsn();
                let mut wave = vec![0; reddb_file::WAL_WAVE_MARK_BYTES];
                for tx_id in [tx_id, tx_id + 1] {
                    starts.push(start + wave.len() as u64);
                    wave.extend(commit(tx_id).encode());
                }
                reddb_file::complete_wal_wave_mark(&mut wave, start).expect("mark");
                writer.append_bytes_and_sync(&wave).expect("append");
                end = writer.current_lsn();
            }
        }
        let whole = std::fs::read(&path).expect("log");
        // How long the file is, and how many commits are left.
        for (length, commits) in [
            (whole.len() as u64, 4),
            (end, 4),
            (end - 1, 3),
            (starts[3] + 1, 3),
            // Between two records: what is left can be read to its end.
            (starts[3], 3),
            (starts[3] - 1, 2),
            (starts[2], 2),
        ] {
            std::fs::write(&path, &whole[..length as usize]).expect("cut");
            let output = Output::default();
            let sink = output.clone();
            let subscriber = tracing_subscriber::fmt()
                .json()
                .with_max_level(tracing::Level::WARN)
                .with_writer(move || sink.clone())
                .finish();
            tracing::subscriber::with_default(subscriber, || {
                WalWriter::open_preallocated(&path).expect("open again");
            });
            let log = String::from_utf8(output.0.lock().unwrap().clone()).unwrap();
            let missing = end.saturating_sub(length);
            if missing == 0 {
                assert_eq!(log, "", "{length}");
            } else {
                assert_eq!(log.lines().count(), 1, "{length}: {log}");
                let bytes = format!("\"missing_bytes\":{missing}");
                assert!(log.contains(&bytes), "{length}: {log}");
                assert!(log.contains("can have been confirmed"), "{length}: {log}");
            }
            let records = super::super::reader::WalReader::open(&path)
                .expect("reader")
                .iter()
                .take_while(Result::is_ok);
            assert_eq!(records.count(), commits, "{length}");
        }
    }

    #[test]
    fn v4_preallocated_open_remains_backward_compatible_with_legacy_v3() {
        use super::super::reader::WalReader;
        let (_guard, path) = temp_wal("v4_opens_v3");
        {
            let mut v3 = WalWriter::open(&path).expect("open v3");
            v3.append(&WalRecord::Begin { tx_id: 1 }).expect("append 1");
            v3.sync().expect("sync 1");
        }
        {
            let mut reopened = WalWriter::open_preallocated(&path).expect("open legacy v3");
            assert!(!reopened.preallocated_v4);
            reopened
                .append(&WalRecord::Commit { tx_id: 1 })
                .expect("append 2");
            reopened.sync().expect("sync 2");
        }
        let recs: Vec<_> = WalReader::open(&path)
            .expect("reader")
            .iter()
            .map(|r| r.expect("record").1)
            .collect();
        assert_eq!(
            recs,
            vec![
                WalRecord::Begin { tx_id: 1 },
                WalRecord::Commit { tx_id: 1 }
            ]
        );
    }

    #[test]
    fn v4_wal_adapts_sync_and_prealloc_to_filesystem_profile() {
        #[derive(Clone)]
        struct ProfiledVfs {
            profile: reddb_file::FsProfile,
        }
        impl Vfs for ProfiledVfs {
            type File = reddb_file::vfs::StdFile;
            fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File> {
                StdVfs.open(path, mode)
            }
            fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
                StdVfs.rename(from, to)
            }
            fn sync_dir(&self, dir: &Path) -> io::Result<()> {
                StdVfs.sync_dir(dir)
            }
            fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
                StdVfs.create_dir_all(dir)
            }
            fn read_dir(&self, dir: &Path) -> io::Result<Vec<reddb_file::vfs::VfsDirEntry>> {
                StdVfs.read_dir(dir)
            }
            fn remove_file(&self, path: &Path) -> io::Result<()> {
                StdVfs.remove_file(path)
            }
            fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
                StdVfs.remove_dir_all(path)
            }
            fn exists(&self, path: &Path) -> bool {
                StdVfs.exists(path)
            }
            fn is_file(&self, path: &Path) -> bool {
                StdVfs.is_file(path)
            }
            fn fs_profile(&self, _path: &Path) -> reddb_file::FsProfile {
                self.profile.clone()
            }
        }

        // 1. FAT32: disables write-through FUA and grows in 256 KiB steps instead
        //    of multi-megabyte jumps.
        {
            let (_guard, path) = temp_wal("fs_fat32");
            let vfs = ProfiledVfs {
                profile: reddb_file::FsProfile::from_kind(reddb_file::FsKind::Fat32, "FAT32", 4096),
            };
            let mut w = WalWriter::open_preallocated_with_vfs(vfs, &path).expect("open fat32");
            assert!(!w.fua_effective, "FAT32 must not enable FUA write-through");
            let big = WalRecord::TxCommitBatch {
                tx_id: 1,
                actions: vec![vec![0xAB; 300 * 1024]],
            };
            w.append(&big).expect("append");
            w.sync().expect("sync");
            assert_eq!(w.last_sync_method, Some(WalSyncMethod::Data));
            assert_eq!(
                std::fs::metadata(&path).expect("meta").len(),
                512 * 1024,
                "FAT32 growth must use 256 KiB steps"
            );
        }

        // 2. NFS & ZFS: disable FUA write-through and use explicit sync_data.
        for (tag, kind) in [
            ("fs_nfs", reddb_file::FsKind::Nfs),
            ("fs_zfs", reddb_file::FsKind::Zfs),
        ] {
            let (_guard, path) = temp_wal(tag);
            let vfs = ProfiledVfs {
                profile: reddb_file::FsProfile::from_kind(kind, kind.as_str(), 4096),
            };
            let mut w = WalWriter::open_preallocated_with_vfs(vfs, &path).expect("open");
            assert!(!w.fua_effective, "{tag} must not enable FUA write-through");
            w.append(&WalRecord::Begin { tx_id: 7 }).expect("append");
            w.sync().expect("sync");
            assert_eq!(w.last_sync_method, Some(WalSyncMethod::Data));
        }

        // 3. tmpfs: volatile RAM disk skips redundant sync barriers.
        {
            let (_guard, path) = temp_wal("fs_tmpfs");
            let vfs = ProfiledVfs {
                profile: reddb_file::FsProfile::from_kind(reddb_file::FsKind::Tmpfs, "tmpfs", 4096),
            };
            let mut w = WalWriter::open_preallocated_with_vfs(vfs, &path).expect("open tmpfs");
            assert!(
                !w.io_uring_active(),
                "volatile tmpfs must not allocate io_uring"
            );
            w.append(&WalRecord::Begin { tx_id: 9 }).expect("append");
            w.sync().expect("sync");
            assert_eq!(w.last_sync_method, Some(WalSyncMethod::WriteThrough));
        }
    }

    #[test]
    fn test_append_bytes_and_sync_preserves_order_and_cursor_resync() {
        for (tag, preallocated) in [("legacy", false), ("v4", true)] {
            let (_guard, path) = temp_wal(&format!("append_and_sync_{tag}"));
            let mut w = if preallocated {
                WalWriter::open_preallocated(&path).expect("open v4")
            } else {
                WalWriter::open(&path).expect("open legacy")
            };
            let r1 = WalRecord::Begin { tx_id: 101 };
            let r2 = WalRecord::Commit { tx_id: 101 };
            let r3 = WalRecord::Begin { tx_id: 102 };
            let r4 = WalRecord::Commit { tx_id: 102 };

            let mut wave1 = r1.encode();
            wave1.extend_from_slice(&r2.encode());
            let start1 = w.append_bytes_and_sync(&wave1).expect("wave1");
            assert_eq!(start1, reddb_file::WAL_FILE_HEADER_BYTES as u64);
            assert_eq!(w.durable_lsn(), start1 + wave1.len() as u64);

            // Interleave cursor-based append after append_bytes_and_sync to verify
            // lazy cursor resync works seamlessly when io_uring is active or absent.
            let start3 = w.append(&r3).expect("append r3");
            assert_eq!(start3, start1 + wave1.len() as u64);
            w.sync().expect("sync r3");

            let r4_bytes = r4.encode();
            let start4 = w.append_bytes_and_sync(&r4_bytes).expect("wave4");
            assert_eq!(start4, w.durable_lsn() - r4_bytes.len() as u64);
            drop(w);

            let reader = crate::storage::wal::WalReader::open(&path).expect("open reader");
            let decoded: Vec<WalRecord> =
                reader.iter().map(|item| item.expect("decode").1).collect();
            assert_eq!(decoded, vec![r1, r2, r3, r4]);
        }
    }
}
