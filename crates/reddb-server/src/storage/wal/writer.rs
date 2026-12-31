use super::record::{WalRecord, WAL_DEFAULT_TERM};
use reddb_file::{OpenMode, StdVfs, Vfs, VfsFile};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

#[cfg(target_os = "linux")]
const ALIGNED_WAL_MAX_RETAINED_BYTES: usize = 4 * 1024 * 1024;

#[cfg(target_os = "linux")]
pub(crate) struct AlignedWalBuf {
    ptr: *mut u8,
    cap: usize,
}

#[cfg(target_os = "linux")]
unsafe impl Send for AlignedWalBuf {}

#[cfg(target_os = "linux")]
impl AlignedWalBuf {
    pub(crate) fn new() -> Self {
        Self {
            ptr: std::ptr::null_mut(),
            cap: 0,
        }
    }
    fn ensure_cap(&mut self, len: usize) -> io::Result<()> {
        if self.cap < len {
            self.free();
            let new_cap = len
                .next_multiple_of(reddb_file::WAL_DIRECT_SECTOR_BYTES)
                .max(64 * 1024);
            let layout =
                std::alloc::Layout::from_size_align(new_cap, reddb_file::WAL_DIRECT_SECTOR_BYTES)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
            let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
            if ptr.is_null() {
                std::alloc::handle_alloc_error(layout);
            }
            self.ptr = ptr;
            self.cap = new_cap;
        }
        Ok(())
    }
    fn as_aligned_mut(&mut self, len: usize) -> io::Result<&mut [u8]> {
        if len == 0 {
            return Ok(&mut []);
        }
        self.ensure_cap(len)?;
        unsafe { Ok(std::slice::from_raw_parts_mut(self.ptr, len)) }
    }
    pub(crate) fn copy_aligned(&mut self, bytes: &[u8]) -> io::Result<&[u8]> {
        let len = bytes.len();
        debug_assert_eq!(len % reddb_file::WAL_DIRECT_MIN_SECTOR_BYTES, 0);
        if len == 0 {
            return Ok(&[]);
        }
        self.ensure_cap(len)?;
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), self.ptr, len);
            Ok(std::slice::from_raw_parts(self.ptr, len))
        }
    }
    pub(crate) fn shrink_if_oversized(&mut self) {
        if self.cap > ALIGNED_WAL_MAX_RETAINED_BYTES {
            self.free();
        }
    }
    fn free(&mut self) {
        if !self.ptr.is_null() && self.cap > 0 {
            if let Ok(layout) =
                std::alloc::Layout::from_size_align(self.cap, reddb_file::WAL_DIRECT_SECTOR_BYTES)
            {
                unsafe {
                    std::alloc::dealloc(self.ptr, layout);
                }
            }
        }
        self.ptr = std::ptr::null_mut();
        self.cap = 0;
    }
}

#[cfg(target_os = "linux")]
impl Drop for AlignedWalBuf {
    fn drop(&mut self) {
        self.free();
    }
}

#[cfg(target_os = "linux")]
fn o_direct_env_disabled() -> bool {
    matches!(
        std::env::var("REDDB_WAL_O_DIRECT")
            .ok()
            .as_deref()
            .map(str::trim),
        Some("0") | Some("false") | Some("FALSE") | Some("off") | Some("OFF")
    )
}

#[cfg(target_os = "linux")]
pub(crate) fn try_open_direct_dsync(
    path: &Path,
    fs_profile: &reddb_file::FsProfile,
    file_len: u64,
) -> Option<(std::fs::File, usize)> {
    use std::os::unix::fs::{FileExt, OpenOptionsExt};
    if o_direct_env_disabled()
        || fs_profile.is_volatile
        || !matches!(
            fs_profile.kind,
            reddb_file::FsKind::Ext4 | reddb_file::FsKind::Xfs
        )
    {
        return None;
    }
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_DIRECT | libc::O_DSYNC)
        .open(path)
        .ok()?;
    let mut probe_buf = AlignedWalBuf::new();
    for align in [
        reddb_file::WAL_DIRECT_MIN_SECTOR_BYTES,
        reddb_file::WAL_DIRECT_SECTOR_BYTES,
    ] {
        let min_len = (align as u64).saturating_mul(2);
        if file_len < min_len {
            continue;
        }
        let Ok(slice) = probe_buf.as_aligned_mut(align) else {
            continue;
        };
        if matches!(file.read_at(slice, align as u64), Ok(n) if n == align) {
            return Some((file, align));
        }
    }
    None
}
pub const WAL_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalSyncMethod {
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

struct ScannedLog {
    records_end: u64,
    end: u64,
    last_wave_start: Option<u64>,
    incomplete_tail: bool,
    dropped_end: bool,
    missing: u64,
}

pub(crate) fn refused_at_a_start(log: &Path, error: &io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("cannot write to the log {}: {error}", log.display()),
    )
}

fn fallocate_unsupported(err: &io::Error) -> bool {
    #[cfg(target_os = "linux")]
    {
        err.kind() == io::ErrorKind::Unsupported
            || matches!(
                err.raw_os_error(),
                Some(libc::EOPNOTSUPP) | Some(libc::ENOSYS) | Some(libc::EINVAL)
            )
    }
    #[cfg(not(target_os = "linux"))]
    {
        err.kind() == io::ErrorKind::Unsupported
    }
}

pub struct WalWriter<V: Vfs = StdVfs> {
    file: VfsBufWriter<V::File>,
    sync_handle: Arc<V::File>,
    current_lsn: u64,
    durable_lsn: u64,
    last_synced_size: u64,
    preallocated_to: u64,
    prealloc_supported: bool,
    prealloc_metadata_dirty: bool,
    preallocated_v4: bool,
    header_marked: bool,
    synced_vdl_len: u64,
    fs_profile: reddb_file::FsProfile,
    vfs: V,
    path: std::path::PathBuf,
    fua_effective: bool,
    prealloc_target_bytes: Option<u64>,
    io_uring: Option<reddb_file::IoUringWalHandle>,
    buffered_async: Option<V::File>,
    has_unsynced_buffered_writes: bool,
    opened_clean_empty: bool,
    open_sync_pending: bool,
    pub(crate) failed_wave_may_replay: bool,
    #[cfg(target_os = "linux")]
    direct_dsync: Option<std::fs::File>,
    #[cfg(target_os = "linux")]
    direct_sector_bytes: usize,
    #[cfg(target_os = "linux")]
    aligned_buf: AlignedWalBuf,
    cursor_desynced: bool,
    #[cfg(test)]
    last_sync_method: Option<WalSyncMethod>,
}

impl WalWriter<StdVfs> {
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        Self::open_with_vfs(StdVfs, path)
    }
    pub fn open_preallocated<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        Self::open_preallocated_with_vfs(StdVfs, path)
    }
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
    pub fn open_with_vfs<P: AsRef<Path>>(vfs: V, path: P) -> io::Result<Self> {
        Self::open_impl(vfs, path.as_ref(), false, None)
    }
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
        if prefer_v4
            && fs_profile.kind == reddb_file::FsKind::Btrfs
            && !nocow_applied
            && raw.is_write_through()
        {
            drop(raw);
            raw = vfs.open(path, OpenMode::create_keep())?;
        }
        let header_len = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        let mut header_marked = false;
        let mut scanned = None;
        let (current_lsn, preallocated_v4, synced_vdl_len, opened_clean_empty, defer_open_sync) =
            if let Some(decoded) = header {
                if decoded.version == reddb_file::WAL_FILE_VERSION_V4 {
                    header_marked = decoded.marked;
                    let found = Self::scan_v4(&mut raw, decoded, existing_len)?;
                    if found.missing > 0 {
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
                    let clean_empty = decoded.marked
                        && found.records_end == header_len
                        && found.end == header_len
                        && found.last_wave_start.is_none()
                        && !found.incomplete_tail
                        && !found.dropped_end
                        && found.missing == 0;
                    scanned = Some(found);
                    (logical_end, true, existing_len, clean_empty, clean_empty)
                } else {
                    let end = raw.seek(SeekFrom::End(0))?;
                    let clean_empty = end == header_len;
                    (end, false, end, clean_empty, clean_empty)
                }
            } else if prefer_v4 {
                header_marked = true;
                raw.write_all(&reddb_file::encode_marked_wal_file_header())?;
                if !fs_profile.is_volatile {
                    raw.sync_all()?;
                }
                let target = reddb_file::PREALLOC_WAL_INITIAL_BYTES;
                Self::zero_fill_range(&mut raw, header_len, target)?;
                if !fs_profile.is_volatile {
                    raw.sync_all()?;
                }
                raw.seek(SeekFrom::Start(header_len))?;
                (header_len, true, target, true, false)
            } else {
                raw.write_all(&reddb_file::encode_wal_file_header())?;
                if !fs_profile.is_volatile {
                    raw.sync_all()?;
                }
                (header_len, false, header_len, true, false)
            };
        // Back-of-the-envelope: skipping 1 fsync (~2-15 ms) + 2 redundant 64-256 KiB
        // WAL scans on clean empty reopen; defer full sync until the first write.
        let open_sync_pending = if existing_len > 0 && !fs_profile.is_volatile {
            if defer_open_sync {
                true
            } else {
                raw.sync_all()
                    .map_err(|error| refused_at_a_start(path, &error))?;
                false
            }
        } else {
            false
        };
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
        #[cfg(target_os = "linux")]
        let (direct_dsync, direct_sector_bytes) =
            if preallocated_v4 && fua_effective && raw.raw_fd().is_some() {
                match try_open_direct_dsync(path, &fs_profile, synced_vdl_len) {
                    Some((file, align)) => (Some(file), align),
                    None => (None, 0),
                }
            } else {
                (None, 0)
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
            buffered_async: None,
            has_unsynced_buffered_writes: false,
            opened_clean_empty,
            open_sync_pending,
            failed_wave_may_replay: false,
            #[cfg(target_os = "linux")]
            direct_dsync,
            #[cfg(target_os = "linux")]
            direct_sector_bytes,
            #[cfg(target_os = "linux")]
            aligned_buf: AlignedWalBuf::new(),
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
            return self.mark_end(found.dropped_end);
        }
        if found.end > header_len {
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
    fn write_marked_header(&mut self) -> io::Result<()> {
        let raw = self.file.get_mut();
        raw.seek(SeekFrom::Start(0))?;
        raw.write_all(&reddb_file::encode_marked_wal_file_header())?;
        raw.seek(SeekFrom::Start(reddb_file::WAL_FILE_HEADER_BYTES as u64))?;
        self.header_marked = true;
        Ok(())
    }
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
    pub(crate) fn takes_marks(&self) -> bool {
        self.preallocated_v4
    }
    pub(crate) fn opened_clean_empty(&self) -> bool {
        self.opened_clean_empty
            && self.current_lsn == reddb_file::WAL_FILE_HEADER_BYTES as u64
            && !self.has_unsynced_buffered_writes
    }
    pub(crate) fn sector_align_bytes(&self) -> usize {
        #[cfg(target_os = "linux")]
        {
            if self.preallocated_v4 && self.direct_dsync.is_some() {
                self.direct_sector_bytes
            } else {
                0
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            0
        }
    }
    pub fn fs_profile(&self) -> &reddb_file::FsProfile {
        &self.fs_profile
    }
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
    pub(crate) fn rename_to(&mut self, destination: &Path) -> io::Result<()> {
        self.vfs.rename(&self.path, destination)?;
        self.path = destination.to_path_buf();
        self.buffered_async = None;
        Ok(())
    }
    fn open_buffered(&self) -> io::Result<V::File> {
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
        let result = self.extend_v4(self.synced_vdl_len, target, self.current_lsn);
        self.file.record_write_result(result)
    }
    fn extend_v4(&mut self, old_vdl: u64, target: u64, resume_pos: u64) -> io::Result<()> {
        let growth = target.saturating_sub(old_vdl);
        let zeroed_buffered = if self.file.get_ref().is_write_through() && growth > 64 * 1024 {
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
        self.open_sync_pending = false;
        self.cursor_desynced = false;
        Ok(())
    }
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
            Err(_) => {}
        }
        Ok(())
    }
    pub fn append(&mut self, record: &WalRecord) -> io::Result<u64> {
        self.opened_clean_empty = false;
        let bytes = record.encode();
        self.ensure_v4_capacity(self.current_lsn.saturating_add(bytes.len() as u64))?;
        self.resync_cursor_if_needed()?;
        self.file.write_all(&bytes)?;
        let record_lsn = self.current_lsn;
        self.current_lsn += bytes.len() as u64;
        self.ensure_preallocated()?;
        Ok(record_lsn)
    }
    pub fn append_bytes(&mut self, bytes: &[u8]) -> io::Result<u64> {
        if !bytes.is_empty() {
            self.opened_clean_empty = false;
        }
        let record_lsn = self.current_lsn;
        let needed_end = record_lsn.saturating_add(bytes.len() as u64);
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
                self.file.record_write_result(result)?;
                self.current_lsn = needed_end;
                self.durable_lsn = needed_end;
                self.synced_vdl_len = target;
                self.preallocated_to = target;
                self.last_synced_size = target;
                self.prealloc_metadata_dirty = false;
                self.open_sync_pending = false;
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
    pub fn append_bytes_to_os_cache(&mut self, bytes: &[u8]) -> io::Result<u64> {
        self.file.check_write_error()?;
        let record_lsn = self.current_lsn;
        if bytes.is_empty() {
            return Ok(record_lsn);
        }
        self.opened_clean_empty = false;
        let needed_end = record_lsn.saturating_add(bytes.len() as u64);
        self.ensure_v4_capacity(needed_end)?;
        self.file.flush()?;
        if self.file.get_ref().is_write_through() {
            if self.buffered_async.is_none() {
                self.buffered_async = Some(self.open_buffered()?);
            }
            let result = {
                let buffered = self
                    .buffered_async
                    .as_mut()
                    .expect("buffered_async opened above");
                buffered
                    .seek(SeekFrom::Start(record_lsn))
                    .and_then(|_| self.file.fault.write_all(buffered, bytes))
            };
            self.file.record_write_result(result)?;
            self.cursor_desynced = true;
        } else {
            self.resync_cursor_if_needed()?;
            self.file.write_all(bytes)?;
            self.file.flush()?;
        }
        self.current_lsn = needed_end;
        self.has_unsynced_buffered_writes = true;
        self.ensure_preallocated()?;
        Ok(record_lsn)
    }
    pub fn append_bytes_and_sync(&mut self, bytes: &[u8]) -> io::Result<u64> {
        self.file.check_write_error()?;
        if bytes.is_empty() {
            self.sync()?;
            return Ok(self.current_lsn);
        }
        self.opened_clean_empty = false;
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::FileExt;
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
            let direct_align = self.direct_sector_bytes;
            if self.direct_dsync.is_some()
                && direct_align > 0
                && !self.open_sync_pending
                && !self.has_unsynced_buffered_writes
                && !use_large_v4_shortcut
                && !fault_armed
                && self.file.is_buf_empty()
                && record_lsn % (direct_align as u64) == 0
                && bytes.len() % direct_align == 0
            {
                self.ensure_v4_capacity(needed_end)?;
                self.ensure_preallocated_for(needed_end)?;
                let aligned = self.aligned_buf.copy_aligned(bytes)?;
                let direct_res = self
                    .direct_dsync
                    .as_ref()
                    .expect("direct_dsync checked above")
                    .write_all_at(aligned, record_lsn);
                self.aligned_buf.shrink_if_oversized();
                match direct_res {
                    Ok(()) => {
                        self.current_lsn = needed_end;
                        self.durable_lsn = needed_end;
                        self.cursor_desynced = true;
                        self.mark_sync_complete(WalSyncMethod::WriteThrough, needed_end);
                        return Ok(record_lsn);
                    }
                    Err(err)
                        if matches!(
                            err.raw_os_error(),
                            Some(libc::EINVAL) | Some(libc::EOPNOTSUPP) | Some(libc::ENOSYS)
                        ) =>
                    {
                        self.direct_dsync = None;
                        self.direct_sector_bytes = 0;
                    }
                    Err(err) => {
                        self.file.record_write_result(Err(err))?;
                    }
                }
            }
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
    pub(crate) fn refuse_writes(&mut self, error: &io::Error) {
        if self.file.write_error.is_none() {
            self.file.write_error = Some(io::Error::new(error.kind(), error.to_string()));
        }
    }
    pub(crate) fn discard_failed_wave(&mut self, start: u64) -> io::Result<()> {
        debug_assert!(self.file.write_error.is_some());
        self.failed_wave_may_replay = true;
        let raw = self.file.get_ref();
        raw.set_len(start)?;
        raw.sync_all()?;
        self.current_lsn = start;
        self.failed_wave_may_replay = false;
        Ok(())
    }
    pub fn set_current_lsn(&mut self, lsn: u64) {
        self.current_lsn = lsn;
    }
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
        self.file.record_write_result(result)?;
        self.current_lsn = valid_lsn;
        self.durable_lsn = valid_lsn;
        self.has_unsynced_buffered_writes = false;
        self.mark_sync_complete(WalSyncMethod::All, valid_lsn);
        Ok(())
    }
    #[doc(hidden)]
    pub fn truncate_incomplete_tail(&mut self, valid_lsn: u64) -> io::Result<()> {
        if valid_lsn < reddb_file::WAL_FILE_HEADER_BYTES as u64 || valid_lsn > self.current_lsn {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid incomplete WAL tail boundary",
            ));
        }
        self.file.flush()?;
        self.opened_clean_empty = false;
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
        self.has_unsynced_buffered_writes = false;
        self.open_sync_pending = false;
        self.last_synced_size = self.preallocated_to.max(valid_lsn);
        self.prealloc_metadata_dirty = false;
        self.cursor_desynced = false;
        Ok(())
    }
    pub fn sync(&mut self) -> io::Result<()> {
        self.file.flush()?;
        if self.durable_lsn >= self.current_lsn {
            return self.file.check_write_error();
        }
        self.sync_flushed_file()?;
        self.durable_lsn = self.current_lsn;
        Ok(())
    }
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
        self.file.record_write_result(result)?;
        self.mark_sync_complete(method, self.current_lsn);
        Ok(())
    }
    fn next_sync_method(&self) -> WalSyncMethod {
        self.next_sync_method_for_end(self.current_lsn)
    }
    fn next_sync_method_for_end(&self, end_lsn: u64) -> WalSyncMethod {
        if self.fs_profile.is_volatile {
            WalSyncMethod::WriteThrough
        } else if self.open_sync_pending {
            WalSyncMethod::All
        } else if self.has_unsynced_buffered_writes {
            if !self.prealloc_metadata_dirty
                && (end_lsn <= self.last_synced_size
                    || (self.preallocated_v4 && end_lsn <= self.synced_vdl_len))
            {
                WalSyncMethod::Data
            } else {
                WalSyncMethod::All
            }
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
            WalSyncMethod::WriteThrough => {
                if self.fs_profile.is_volatile && lsn >= self.current_lsn {
                    self.has_unsynced_buffered_writes = false;
                }
            }
            WalSyncMethod::Data => {
                if lsn >= self.current_lsn {
                    self.has_unsynced_buffered_writes = false;
                }
            }
            WalSyncMethod::All => {
                self.last_synced_size = self.preallocated_to.max(lsn);
                self.prealloc_metadata_dirty = false;
                self.open_sync_pending = false;
                if lsn >= self.current_lsn {
                    self.has_unsynced_buffered_writes = false;
                }
            }
        }
        #[cfg(test)]
        {
            self.last_sync_method = Some(method);
        }
    }
    pub fn durable_lsn(&self) -> u64 {
        self.durable_lsn
    }
    pub fn current_lsn(&self) -> u64 {
        self.current_lsn
    }
    pub(crate) fn drain_for_group_sync(&mut self) -> io::Result<WalGroupSync<V::File>> {
        self.file.flush()?;
        Ok(WalGroupSync {
            target_lsn: self.current_lsn,
            sync_handle: Arc::clone(&self.sync_handle),
            method: self.next_sync_method(),
        })
    }
    pub(crate) fn mark_durable(&mut self, sync: &WalGroupSync<V::File>) {
        let lsn = sync.target_lsn;
        if lsn > self.durable_lsn {
            self.durable_lsn = lsn;
        }
        self.mark_sync_complete(sync.method, lsn);
    }
    pub fn truncate(&mut self) -> io::Result<()> {
        self.file.flush()?;
        self.opened_clean_empty = false;
        if self.preallocated_v4 {
            let header_len = reddb_file::WAL_FILE_HEADER_BYTES as u64;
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
        self.file.write_all(&reddb_file::encode_wal_file_header())?;
        self.file.flush()?;
        self.file.get_ref().sync_all()?;
        self.current_lsn = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        self.durable_lsn = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        self.has_unsynced_buffered_writes = false;
        self.open_sync_pending = false;
        self.last_synced_size = reddb_file::WAL_FILE_HEADER_BYTES as u64;
        self.prealloc_metadata_dirty = false;
        self.cursor_desynced = false;
        #[cfg(test)]
        {
            self.last_sync_method = Some(WalSyncMethod::All);
        }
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
        assert_eq!(writer.current_lsn(), 8);
        assert!(path.exists());
    }
    #[test]
    fn test_append_record() {
        let (_guard, path) = temp_wal("append");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        let record = WalRecord::Begin { tx_id: 42 };
        let lsn = writer.append(&record).expect("append() should succeed");
        assert_eq!(lsn, 8);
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
        let lsn1 = writer
            .append(&WalRecord::Begin { tx_id: 1 })
            .expect("append() should succeed");
        assert_eq!(lsn1, 8);
        let data = vec![1, 2, 3, 4, 5];
        let lsn2 = writer
            .append(&WalRecord::PageWrite {
                tx_id: 1,
                page_id: 100,
                data: data.clone(),
            })
            .expect("value is present");
        assert_eq!(lsn2, 8 + 29);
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
        assert!(path.exists());
    }
    #[test]
    fn test_truncate() {
        let (_guard, path) = temp_wal("truncate");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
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
        writer.truncate().expect("truncate() should succeed");
        assert_eq!(writer.current_lsn(), 8);
        let len = std::fs::metadata(&path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(len, 8);
    }
    #[test]
    fn test_reopen_existing() {
        let (_guard, path) = temp_wal("reopen");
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
        {
            let writer = WalWriter::open(&path).expect("open() should succeed");
            assert_eq!(writer.current_lsn(), lsn_after_write);
        }
    }
    #[test]
    fn test_checkpoint_record() {
        let (_guard, path) = temp_wal("checkpoint");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        let lsn = writer
            .append(&WalRecord::Checkpoint { lsn: 12345 })
            .expect("value is present");
        assert_eq!(lsn, 8);
        assert_eq!(writer.current_lsn(), 8 + 29);
    }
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
        assert_eq!(writer.durable_lsn(), writer.current_lsn());
    }
    #[test]
    fn bufwriter_coalesces_until_sync() {
        let (_guard, path) = temp_wal("bufwriter_coalesce");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        for tx in 0..100u64 {
            writer
                .append(&WalRecord::Begin { tx_id: tx })
                .expect("append() should succeed");
        }
        assert_eq!(writer.current_lsn(), 8 + 100 * 29);
        let on_disk = std::fs::metadata(&path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(on_disk, 8, "BufWriter leaked bytes to disk before sync");
    }
    #[test]
    fn sync_drains_bufwriter_before_fsync() {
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
        let (_guard, path) = temp_wal("truncate_drain");
        let mut writer = WalWriter::open(&path).expect("open() should succeed");
        for tx in 0..200u64 {
            writer
                .append(&WalRecord::Begin { tx_id: tx })
                .expect("append() should succeed");
        }
        assert_eq!(
            std::fs::metadata(&path)
                .expect("metadata() should succeed")
                .len(),
            8
        );
        writer.truncate().expect("truncate() should succeed");
        let on_disk = std::fs::metadata(&path)
            .expect("metadata() should succeed")
            .len();
        assert_eq!(on_disk, 8);
        assert_eq!(writer.current_lsn(), 8);
        assert_eq!(writer.durable_lsn(), 8);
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
        let (_guard, path) = temp_wal("reopen_synced_only");
        let synced_lsn;
        {
            let mut writer = WalWriter::open(&path).expect("open() should succeed");
            writer
                .append(&WalRecord::Begin { tx_id: 1 })
                .expect("append() should succeed");
            writer.sync().expect("sync() should succeed");
            synced_lsn = writer.current_lsn();
            for tx in 100..120u64 {
                writer
                    .append(&WalRecord::Begin { tx_id: tx })
                    .expect("append() should succeed");
            }
        }
        let writer = WalWriter::open(&path).expect("open() should succeed");
        assert!(writer.durable_lsn() >= synced_lsn);
    }
    fn allocated_bytes(path: &std::path::Path) -> u64 {
        use fs2::FileExt;
        let f = std::fs::File::open(path).expect("open() should succeed");
        f.allocated_size().expect("allocated_size() should succeed")
    }
    #[test]
    fn segment_boundary_rounds_strictly_up() {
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
        let (_guard, path) = temp_wal("prealloc_open");
        let writer = WalWriter::open(&path).expect("open() should succeed");
        if !writer.prealloc_supported {
            return;
        }
        assert_eq!(writer.preallocated_to, reddb_file::MAIN_WAL_SEGMENT_BYTES);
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
        let mut expected = Vec::new();
        {
            let mut writer = WalWriter::open_preallocated(&path).expect("open_preallocated");
            assert!(writer.preallocated_v4);
            assert_eq!(
                std::fs::metadata(&path).expect("meta").len(),
                reddb_file::PREALLOC_WAL_INITIAL_BYTES
            );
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
        for (length, commits) in [
            (whole.len() as u64, 4),
            (end, 4),
            (end - 1, 3),
            (starts[3] + 1, 3),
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
    #[test]
    fn test_append_bytes_to_os_cache_tracks_unsynced_frontier_and_syncs_cleanly() {
        for (tag, preallocated) in [("legacy", false), ("v4", true)] {
            let (_guard, path) = temp_wal(&format!("append_os_cache_{tag}"));
            let mut w = if preallocated {
                WalWriter::open_preallocated(&path).expect("open v4")
            } else {
                WalWriter::open(&path).expect("open legacy")
            };
            let r1 = WalRecord::Begin { tx_id: 201 };
            let r2 = WalRecord::Commit { tx_id: 201 };
            let r3 = WalRecord::Begin { tx_id: 202 };
            let mut wave1 = r1.encode();
            wave1.extend_from_slice(&r2.encode());
            let start1 = w
                .append_bytes_to_os_cache(&wave1)
                .expect("append_bytes_to_os_cache wave1");
            assert_eq!(start1, reddb_file::WAL_FILE_HEADER_BYTES as u64);
            assert_eq!(w.current_lsn(), start1 + wave1.len() as u64);
            assert_eq!(w.durable_lsn(), reddb_file::WAL_FILE_HEADER_BYTES as u64);
            assert!(w.has_unsynced_buffered_writes);
            let pre_sync: Vec<WalRecord> = crate::storage::wal::WalReader::open(&path)
                .expect("open pre-sync reader")
                .iter()
                .map(|item| item.expect("decode pre-sync").1)
                .collect();
            assert_eq!(pre_sync, vec![r1.clone(), r2.clone()]);
            let sync1 = w
                .drain_for_group_sync()
                .expect("drain_for_group_sync wave1");
            if !w.fs_profile.is_volatile {
                assert_ne!(
                    sync1.method,
                    WalSyncMethod::WriteThrough,
                    "unsynced OS page-cache writes must require explicit fdatasync/fsync"
                );
            }
            let wave2 = r3.encode();
            let _start2 = w
                .append_bytes_to_os_cache(&wave2)
                .expect("append_bytes_to_os_cache wave2");
            sync1.sync().expect("sync1 off-lock");
            w.mark_durable(&sync1);
            assert_eq!(w.durable_lsn(), start1 + wave1.len() as u64);
            assert!(
                w.has_unsynced_buffered_writes,
                "mark_durable for earlier frontier must preserve unsynced flag for newer wave2"
            );
            let sync2 = w
                .drain_for_group_sync()
                .expect("drain_for_group_sync wave2");
            if !w.fs_profile.is_volatile {
                assert_ne!(sync2.method, WalSyncMethod::WriteThrough);
            }
            sync2.sync().expect("sync2 off-lock");
            w.mark_durable(&sync2);
            assert_eq!(w.durable_lsn(), w.current_lsn());
            assert!(!w.has_unsynced_buffered_writes);
            drop(w);
            let post_sync: Vec<WalRecord> = crate::storage::wal::WalReader::open(&path)
                .expect("open post-sync reader")
                .iter()
                .map(|item| item.expect("decode post-sync").1)
                .collect();
            assert_eq!(post_sync, vec![r1, r2, r3]);
        }
    }
}
