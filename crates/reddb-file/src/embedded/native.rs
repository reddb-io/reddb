//! Native path opening, process locks, and append-tail caching.

use super::native_lock;
use super::*;
use crate::vfs::BorrowedStdFile as NativeFile;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(windows)]
mod windows;

/// Borrow a write-through handle (`FILE_FLAG_WRITE_THROUGH` on Windows,
/// `O_DSYNC` on Linux ext4/XFS where FUA write-through is safe) for strictly
/// non-extending overwrites into the preallocated embedded WAL ring. Each
/// `write_all` reaches non-volatile media via NVMe/SCSI FUA in ONE syscall
/// without an extra `fdatasync` / `FlushFileBuffers` barrier.
#[cfg(any(windows, target_os = "linux"))]
struct WriteThroughNativeFile<'a>(&'a mut File);

#[cfg(any(windows, target_os = "linux"))]
impl crate::vfs::VfsFile for WriteThroughNativeFile<'_> {
    fn try_clone(&self) -> std::io::Result<Self> {
        Err(std::io::ErrorKind::Unsupported.into())
    }
    fn file_len(&self) -> std::io::Result<u64> {
        self.0.metadata().map(|metadata| metadata.len())
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)?;
        self.0.sync_all()
    }
    fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        std::io::Write::write_all(self.0, bytes)
    }
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        std::io::Read::read(self.0, bytes)
    }
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        std::io::Seek::seek(self.0, position)
    }
    fn sync_all(&self) -> std::io::Result<()> {
        Ok(())
    }
    fn sync_data(&self) -> std::io::Result<()> {
        Ok(())
    }
    fn is_write_through(&self) -> bool {
        true
    }
}

#[derive(Default)]
struct EmbeddedPathState {
    tail: Option<CachedWalTail>,
    /// Root and WAL length of the last commit this process confirmed.
    confirmed: Option<(EmbeddedRdbSuperblock, u64)>,
    #[cfg(windows)]
    writer: std::sync::Weak<windows::Writer>,
    #[cfg(unix)]
    unix_writer: std::sync::Weak<unix_cache::Writer>,
}

struct CachedWalTail {
    // Published only after validating this generation's snapshot, or after
    // appending to an unchanged file with an already validated snapshot.
    stamp: FileMutationStamp,
    superblock: EmbeddedRdbSuperblock,
    next_sequence: u64,
    previous_frame_crc: u32,
    valid_bytes: u64,
}

// The superblock detects cooperating writers/checkpoints. File identity and
// mutation times also invalidate replacement or in-place edits. On platforms
// without this identity vocabulary, append keeps the validated full scan.
#[derive(Clone, PartialEq, Eq)]
struct FileMutationStamp {
    device: u64,
    inode: u64,
    len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

#[cfg(unix)]
mod unix_cache {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    pub(super) struct CachedUnixState {
        pub(super) file: File,
        pub(super) write_through: bool,
        pub(super) stamp: FileMutationStamp,
        pub(super) open: EmbeddedRdbOpen,
        pub(super) next_sequence: u64,
        pub(super) previous_frame_crc: u32,
        pub(super) valid_bytes: u64,
    }

    pub(super) struct Writer {
        identity: (u64, u64),
        use_write_through: bool,
        validated: Mutex<Option<CachedUnixState>>,
    }

    impl Writer {
        pub(super) fn new(fence: &File, path: &Path) -> Option<Arc<Self>> {
            let meta = fence.metadata().ok()?;
            #[cfg(target_os = "linux")]
            let use_write_through =
                crate::fs_probe::FsProfile::probe_path(path).fua_write_through_safe;
            #[cfg(not(target_os = "linux"))]
            let use_write_through = {
                let _ = path;
                false
            };
            Some(Arc::new(Self {
                identity: (meta.dev(), meta.ino()),
                use_write_through,
                validated: Mutex::new(None),
            }))
        }

        pub(super) fn open_fresh(&self, path: &Path) -> std::io::Result<(File, bool)> {
            #[cfg(target_os = "linux")]
            if self.use_write_through {
                use std::os::unix::fs::OpenOptionsExt;
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .custom_flags(libc::O_DSYNC)
                    .open(path)?;
                return Ok((file, true));
            }
            let file = OpenOptions::new().read(true).write(true).open(path)?;
            Ok((file, false))
        }

        pub(super) fn invalidate(&self) {
            self.validated
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take();
        }

        pub(super) fn check_identity(&self, file: &File) -> std::io::Result<()> {
            let meta = file.metadata()?;
            if (meta.dev(), meta.ino()) != self.identity {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "embedded writer path no longer names the fenced file",
                ));
            }
            Ok(())
        }

        pub(super) fn check_path_identity(&self, path: &Path) -> std::io::Result<()> {
            let meta = fs::metadata(path)?;
            if (meta.dev(), meta.ino()) != self.identity {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "embedded writer path no longer names the fenced file",
                ));
            }
            Ok(())
        }

        pub(super) fn take_cached(&self) -> Option<CachedUnixState> {
            self.validated
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take()
        }

        pub(super) fn remember(&self, state: CachedUnixState) {
            *self.validated.lock().unwrap_or_else(|p| p.into_inner()) = Some(state);
        }
    }
}

fn file_mutation_stamp(file: &File) -> std::io::Result<Option<FileMutationStamp>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = file.metadata()?;
        Ok(Some(FileMutationStamp {
            device: metadata.dev(),
            inode: metadata.ino(),
            len: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }))
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok(None)
    }
}

/// Process-lifetime writer fence for an embedded `.rdb`.
///
/// The per-operation lock on the data file only serializes individual appends
/// and checkpoints. A writer process keeps the whole store in memory and
/// checkpoints that image on close, so two processes writing the same file
/// would each publish their own image and the last one to close would
/// silently discard the other's commits. Holding this lock for the writer's
/// lifetime makes the second opener fail instead.
///
/// The sibling lock protects initial creation and interoperates with older
/// writers. A second lock on the data file itself fences hardlinks, symlinks,
/// and renamed aliases. It uses a range independent of publication locks.
pub struct EmbeddedRdbWriterLock {
    path: PathBuf,
    _file: File,
    _data_file: Option<File>,
    #[cfg(windows)]
    windows_writer: Option<Arc<windows::Writer>>,
    #[cfg(unix)]
    unix_writer: Option<Arc<unix_cache::Writer>>,
}

impl EmbeddedRdbWriterLock {
    /// Fence the physical file, creating a valid empty embedded artifact if
    /// missing. Writers must keep this guard until their final checkpoint.
    pub fn acquire(data_path: impl AsRef<Path>) -> RdbFileResult<Self> {
        let data_path = data_path.as_ref();
        let path = crate::layout::embedded_writer_lock_path(data_path);
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        loop {
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&path)?;
            if let Err(err) = native_lock::try_lock_sidecar(&file) {
                if err.kind() == std::io::ErrorKind::WouldBlock {
                    return Err(RdbFileError::InvalidOperation(format!(
                        "{} is already open for writing by another process; an embedded \
                         single-file store has exactly one writer process",
                        data_path.display()
                    )));
                }
                return Err(err.into());
            }
            // The previous owner unlinks the lock file on release. If that
            // happened between our open and our lock, we hold an orphaned
            // inode no later opener can see, so start over on the live path.
            if lock_file_is_live(&file, &path)? {
                let mut guard = Self {
                    path,
                    _file: file,
                    _data_file: None,
                    #[cfg(windows)]
                    windows_writer: None,
                    #[cfg(unix)]
                    unix_writer: None,
                };
                let (mut data_file, created) = match OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(data_path)
                {
                    Ok(file) => (file, true),
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                        let existing = OpenOptions::new().read(true).write(true).open(data_path);
                        #[cfg(windows)]
                        if existing.as_ref().is_err_and(|err| {
                            err.raw_os_error()
                                == Some(
                                    windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION as i32,
                                )
                        }) {
                            return Err(RdbFileError::InvalidOperation(format!(
                                "{} is already open for writing or denies shared write access",
                                data_path.display()
                            )));
                        }
                        (existing?, false)
                    }
                    Err(error) => return Err(error.into()),
                };
                // A newly created file needs a writable initializer. Fence its exact
                // file object through a read-only handle before initializing it so
                // future appends can reserve write access without a lock handoff.
                #[cfg(windows)]
                let read_fence = windows::read_fence(&data_file);
                #[cfg(windows)]
                let fence = read_fence.as_ref().unwrap_or(&data_file);
                #[cfg(not(windows))]
                let fence = &data_file;
                if let Err(error) = native_lock::try_lock_writer(fence) {
                    if error.kind() == std::io::ErrorKind::WouldBlock {
                        return Err(RdbFileError::InvalidOperation(format!(
                            "{} is already open for writing through this or another path; an embedded single-file store has exactly one writer process",
                            data_path.display()
                        )));
                    }
                    return Err(error.into());
                }
                if created {
                    create_file(
                        &mut NativeFile(&mut data_file),
                        data_path,
                        &[],
                        now_unix_ms(),
                    )?;
                }
                #[cfg(windows)]
                let data_file = read_fence.unwrap_or(data_file);
                #[cfg(windows)]
                if let Some(writer) = windows::Writer::new(&data_file) {
                    embedded_path_lock(data_path)
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .writer = Arc::downgrade(&writer);
                    guard.windows_writer = Some(writer);
                }
                #[cfg(unix)]
                if let Some(writer) = unix_cache::Writer::new(&data_file, data_path) {
                    embedded_path_lock(data_path)
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .unix_writer = Arc::downgrade(&writer);
                    guard.unix_writer = Some(writer);
                }
                // A new owner recovers the file again, and that decides which
                // commits it holds.
                embedded_path_lock(data_path)
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .confirmed = None;
                guard._data_file = Some(data_file);
                return Ok(guard);
            }
        }
    }
}

impl Drop for EmbeddedRdbWriterLock {
    fn drop(&mut self) {
        #[cfg(windows)]
        drop(self.windows_writer.take());
        #[cfg(unix)]
        if let Some(writer) = self.unix_writer.take() {
            writer.invalidate();
        }
        // Unlink while still holding the lock so a closed store is back to
        // one operator-visible artifact. Rust opens Windows files with delete
        // sharing, so the same ordering also closes the long-standing Windows
        // gap without releasing the writer fence before deletion. Unix
        // `acquire` re-checks the inode if it raced this unlink.
        let _ = fs::remove_file(&self.path);
    }
}

fn lock_file_is_live(file: &File, path: &Path) -> RdbFileResult<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let held = file.metadata()?;
        match fs::metadata(path) {
            Ok(current) => Ok(held.dev() == current.dev() && held.ino() == current.ino()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err.into()),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (file, path);
        Ok(true)
    }
}

impl EmbeddedRdbArtifact {
    pub fn create(path: impl AsRef<Path>) -> RdbFileResult<EmbeddedRdbOpen> {
        Self::create_with_snapshot(path, &[])
    }

    pub fn create_with_snapshot(
        path: impl AsRef<Path>,
        snapshot: &[u8],
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(path)?;
        create_file(&mut NativeFile(&mut file), path, snapshot, now_unix_ms())
    }

    pub fn open(path: impl AsRef<Path>) -> RdbFileResult<EmbeddedRdbOpen> {
        Self::open_inner(path, true)
    }

    /// Probe a format without waiting on a native pager's lifetime writer lock.
    pub fn try_open(path: impl AsRef<Path>) -> RdbFileResult<EmbeddedRdbOpen> {
        let path = path.as_ref();
        let mut file = File::open(path)?;
        native_lock::try_lock_shared(&file)?;
        Self::open_inner_with_file(&mut NativeFile(&mut file), path, true)
    }

    /// Open the selected snapshot and return the validated image.
    pub fn open_with_snapshot(
        path: impl AsRef<Path>,
    ) -> RdbFileResult<(EmbeddedRdbOpen, Option<Vec<u8>>)> {
        let path = path.as_ref();
        let mut file = File::open(path)?;
        native_lock::lock_shared(&file)?;
        Self::open_inner_with_snapshot(&mut NativeFile(&mut file), path)
    }

    /// Nonblocking format probe that also reads the validated snapshot.
    pub fn try_open_with_snapshot(
        path: impl AsRef<Path>,
    ) -> RdbFileResult<(EmbeddedRdbOpen, Option<Vec<u8>>)> {
        let path = path.as_ref();
        let mut file = File::open(path)?;
        native_lock::try_lock_shared(&file)?;
        Self::open_inner_with_snapshot(&mut NativeFile(&mut file), path)
    }

    fn open_inner(
        path: impl AsRef<Path>,
        validate_snapshot_refs: bool,
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        let path = path.as_ref();
        let mut file = File::open(path)?;
        // Readers wait for an in-flight publication. On Windows an unlocked
        // ReadFile races the writer's mandatory byte-range lock and fails 33.
        native_lock::lock_shared(&file)?;
        Self::open_inner_with_file(&mut NativeFile(&mut file), path, validate_snapshot_refs)
    }

    pub fn write_snapshot_with_wal_capacity(
        path: impl AsRef<Path>,
        snapshot: &[u8],
        min_wal_bytes: u64,
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        let path = path.as_ref();
        group_commit::wait_for_pending_appends(path)?;
        let path_lock = embedded_path_lock(path);
        let mut path_guard = path_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        path_guard.tail = None;
        #[cfg(windows)]
        let writer = path_guard.writer.upgrade();
        #[cfg(windows)]
        if let Some(writer) = &writer {
            writer.invalidate();
        }
        #[cfg(unix)]
        let unix_writer = path_guard.unix_writer.upgrade();
        #[cfg(unix)]
        if let Some(writer) = &unix_writer {
            writer.invalidate();
        }
        // One handle for the whole operation: it carries the exclusive lock,
        // and on Windows that lock would deny any *other* handle this module
        // opened to the same path (see `open_inner_with_file`).
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        #[cfg(windows)]
        if let Some(writer) = &writer {
            writer.check_identity(&file)?;
        }
        #[cfg(unix)]
        if let Some(writer) = &unix_writer {
            writer.check_identity(&file)?;
        }
        native_lock::lock_exclusive(&file)?;

        let result = checkpoint_file(&mut NativeFile(&mut file), path, snapshot, min_wal_bytes)?;
        native_lock::unlock(&file)?;
        Ok(result)
    }

    pub fn open_strict_manifest(path: impl AsRef<Path>) -> RdbFileResult<EmbeddedRdbOpen> {
        let path = path.as_ref();
        let file = File::open(path)?;
        native_lock::lock_shared(&file)?;
        Self::open_strict_manifest_file(file, path)
    }

    /// Nonblocking format probe without reading the snapshot payload twice.
    pub fn try_open_strict_manifest(path: impl AsRef<Path>) -> RdbFileResult<EmbeddedRdbOpen> {
        let path = path.as_ref();
        let file = File::open(path)?;
        native_lock::try_lock_shared(&file)?;
        Self::open_strict_manifest_file(file, path)
    }

    fn open_strict_manifest_file(mut file: File, path: &Path) -> RdbFileResult<EmbeddedRdbOpen> {
        let selected_superblock = [
            read_superblock_copy(&mut NativeFile(&mut file), 0)?,
            read_superblock_copy(&mut NativeFile(&mut file), 1)?,
        ]
        .into_iter()
        .flatten()
        .max_by_key(|superblock| superblock.generation)
        .ok_or_else(|| RdbFileError::InvalidOperation("no valid embedded superblock".into()))?;

        let mut manifest = read_manifest(&mut NativeFile(&mut file), selected_superblock)?;
        manifest.wal_recovery_boundary = selected_superblock.wal_recovery_boundary;
        // The superblock is the WAL authority: appends update it without
        // rewriting the manifest zone, so a stale manifest wal_live_bytes
        // would make the scan see an empty region and drop live records.
        manifest.wal_live_bytes = selected_superblock.wal_live_bytes;
        let mut open = EmbeddedRdbOpen {
            path: path.to_path_buf(),
            selected_superblock,
            manifest,
            ignored_wal_tail: None,
            wal_damaged_at: None,
        };
        sync_open_with_v3_wal(&mut NativeFile(&mut file), &mut open)?;
        Ok(open)
    }

    pub fn read_snapshot(open: &EmbeddedRdbOpen) -> RdbFileResult<Option<Vec<u8>>> {
        if open.manifest.snapshot_bytes == 0 {
            return Ok(None);
        }
        let mut file = File::open(&open.path)?;
        native_lock::lock_shared(&file)?;
        read_snapshot_file(&mut NativeFile(&mut file), open)
    }

    pub fn write_snapshot(
        path: impl AsRef<Path>,
        snapshot: &[u8],
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        Self::write_snapshot_with_wal_capacity(path, snapshot, 0)
    }

    /// Crash-safely rewrite and physically compact an embedded single-file `.rdb`
    /// (`VACUUM FULL`), shrinking expanded WAL regions and truncating dead tail bytes.
    pub fn compact_snapshot(
        path: impl AsRef<Path>,
        snapshot: &[u8],
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        let path = path.as_ref();
        group_commit::wait_for_pending_appends(path)?;
        let path_lock = embedded_path_lock(path);
        let mut path_guard = path_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        path_guard.tail = None;
        #[cfg(windows)]
        let writer = path_guard.writer.upgrade();
        #[cfg(windows)]
        if let Some(writer) = &writer {
            writer.invalidate();
        }
        #[cfg(unix)]
        let unix_writer = path_guard.unix_writer.upgrade();
        #[cfg(unix)]
        if let Some(writer) = &unix_writer {
            writer.invalidate();
        }
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        #[cfg(windows)]
        if let Some(writer) = &writer {
            writer.check_identity(&file)?;
        }
        #[cfg(unix)]
        if let Some(writer) = &unix_writer {
            writer.check_identity(&file)?;
        }
        native_lock::lock_exclusive(&file)?;

        let result = compact_snapshot_file(&mut NativeFile(&mut file), path, snapshot)?;
        native_lock::unlock(&file)?;
        Ok(result)
    }

    /// Mirror the active superblock's snapshot reference onto the inactive
    /// superblock copy (`wal_live_bytes = 0`) so both copies fence format
    /// upgrades even under V3 single-barrier WAL appends that no longer rewrite
    /// the alternate superblock on every commit.
    pub fn mirror_active_superblock(path: impl AsRef<Path>) -> RdbFileResult<EmbeddedRdbOpen> {
        let path = path.as_ref();
        group_commit::wait_for_pending_appends(path)?;
        let path_lock = embedded_path_lock(path);
        let mut path_guard = path_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        path_guard.tail = None;
        #[cfg(windows)]
        let writer = path_guard.writer.upgrade();
        #[cfg(windows)]
        if let Some(writer) = &writer {
            writer.invalidate();
        }
        #[cfg(unix)]
        let unix_writer = path_guard.unix_writer.upgrade();
        #[cfg(unix)]
        if let Some(writer) = &unix_writer {
            writer.invalidate();
        }
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        #[cfg(windows)]
        if let Some(writer) = &writer {
            writer.check_identity(&file)?;
        }
        #[cfg(unix)]
        if let Some(writer) = &unix_writer {
            writer.check_identity(&file)?;
        }
        native_lock::lock_exclusive(&file)?;
        let mut wrapped = NativeFile(&mut file);
        let open = Self::open_inner_with_file(&mut wrapped, path, false)?;
        let result = mirror_superblock_to_existing_snapshot(&mut wrapped, path, &open, None)?;
        native_lock::unlock(&file)?;
        Ok(result)
    }

    pub fn read_wal_payloads(open: &EmbeddedRdbOpen) -> RdbFileResult<Vec<Vec<u8>>> {
        Ok(scan_wal(open)?.payloads)
    }

    pub fn append_wal_payloads(
        path: impl AsRef<Path>,
        payloads: &[Vec<u8>],
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        let path = path.as_ref();
        if payloads.is_empty() {
            return Self::open(path);
        }

        let path_lock = embedded_path_lock(path);
        let mut path_guard = path_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Take before any fallible I/O: a failed append must leave no cached
        // state that could describe a partially published mutation.
        let cached_tail = path_guard.tail.take();
        // Single locked handle for the whole append — see
        // `write_snapshot_with_wal_capacity` and `open_inner_with_file`.
        #[cfg(windows)]
        let writer = path_guard.writer.upgrade();
        #[cfg(windows)]
        let protected = match &writer {
            Some(writer) => writer.open_append(path)?,
            None => None,
        };
        #[cfg(windows)]
        if let Some(windows::ProtectedAppend::Cached(mut state)) = protected {
            // Protected handle has continuously denied all other writers and
            // writable mappings since the previous validated commit; path
            // identity was already verified by `open_append`.
            native_lock::lock_exclusive(&state.file)?;
            let wal_scan = WalScan {
                next_sequence: state.next_sequence,
                previous_frame_crc: state.previous_frame_crc,
                valid_bytes: state.valid_bytes,
                payloads: Vec::new(),
                incomplete_tail: false,
                corrupt_tail_detected: false,
            };
            let open_clone = state.open.clone();
            let append_res = append_file(
                &mut WriteThroughNativeFile(&mut state.file),
                path,
                payloads,
                state.open,
                wal_scan,
                true,
                true,
            );
            let published = match append_res {
                Ok(published) => published,
                Err(RdbFileError::InvalidOperation(msg))
                    if msg.contains("embedded wal region full") =>
                {
                    // Capacity check runs before any disk I/O: restore the
                    // cached handle so overflow recovery does not go cold.
                    let _ = native_lock::unlock(&state.file);
                    if let Some(writer) = writer {
                        writer.remember(windows::CachedProtectedState {
                            file: state.file,
                            open: open_clone,
                            next_sequence: state.next_sequence,
                            previous_frame_crc: state.previous_frame_crc,
                            valid_bytes: state.valid_bytes,
                        });
                    }
                    return Err(RdbFileError::InvalidOperation(msg));
                }
                Err(err) => {
                    let _ = native_lock::unlock(&state.file);
                    return Err(err);
                }
            };
            native_lock::unlock(&state.file)?;
            path_guard.confirmed = Some(confirmed(&published.open));
            let out_open = published.open.clone();
            if let Some(writer) = writer {
                writer.remember(windows::CachedProtectedState {
                    file: state.file,
                    open: published.open,
                    next_sequence: published.next_sequence,
                    previous_frame_crc: published.previous_frame_crc,
                    valid_bytes: published.valid_bytes,
                });
            }
            return Ok(out_open);
        }
        #[cfg(windows)]
        let (retain, cached_file) = match protected {
            Some(windows::ProtectedAppend::Fresh(file)) => (true, Some(file)),
            Some(windows::ProtectedAppend::Cached(_)) => unreachable!(),
            None => (false, None),
        };
        #[cfg(not(windows))]
        let cached_file: Option<File> = None;
        #[cfg(unix)]
        let unix_writer = path_guard.unix_writer.upgrade();
        #[cfg(unix)]
        if let Some(writer) = &unix_writer {
            if let Some(mut state) = writer.take_cached() {
                // Verify the path still names the fenced inode, then acquire
                // the exclusive lock and re-verify the inode mutation stamp
                // under lock to close any external-write TOCTOU window.
                writer.check_path_identity(path)?;
                native_lock::lock_exclusive(&state.file)?;
                let unchanged = file_mutation_stamp(&state.file)? == Some(state.stamp.clone());
                if unchanged {
                    let wal_scan = WalScan {
                        next_sequence: state.next_sequence,
                        previous_frame_crc: state.previous_frame_crc,
                        valid_bytes: state.valid_bytes,
                        payloads: Vec::new(),
                        incomplete_tail: false,
                        corrupt_tail_detected: false,
                    };
                    let open_clone = state.open.clone();
                    #[cfg(target_os = "linux")]
                    let append_res = if state.write_through {
                        append_file(
                            &mut WriteThroughNativeFile(&mut state.file),
                            path,
                            payloads,
                            state.open,
                            wal_scan,
                            true,
                            true,
                        )
                    } else {
                        append_file(
                            &mut NativeFile(&mut state.file),
                            path,
                            payloads,
                            state.open,
                            wal_scan,
                            true,
                            true,
                        )
                    };
                    #[cfg(not(target_os = "linux"))]
                    let append_res = append_file(
                        &mut NativeFile(&mut state.file),
                        path,
                        payloads,
                        state.open,
                        wal_scan,
                        true,
                        true,
                    );
                    let published = match append_res {
                        Ok(published) => published,
                        Err(RdbFileError::InvalidOperation(msg))
                            if msg.contains("embedded wal region full") =>
                        {
                            let _ = native_lock::unlock(&state.file);
                            writer.remember(unix_cache::CachedUnixState {
                                file: state.file,
                                write_through: state.write_through,
                                stamp: state.stamp,
                                open: open_clone,
                                next_sequence: state.next_sequence,
                                previous_frame_crc: state.previous_frame_crc,
                                valid_bytes: state.valid_bytes,
                            });
                            return Err(RdbFileError::InvalidOperation(msg));
                        }
                        Err(err) => {
                            let _ = native_lock::unlock(&state.file);
                            return Err(err);
                        }
                    };
                    let next_stamp = file_mutation_stamp(&state.file)?;
                    native_lock::unlock(&state.file)?;
                    path_guard.confirmed = Some(confirmed(&published.open));
                    let out_open = published.open.clone();
                    if let Some(stamp) = next_stamp.filter(|_| {
                        published.open.selected_superblock.generation == published.generation
                    }) {
                        path_guard.tail = Some(CachedWalTail {
                            stamp: stamp.clone(),
                            superblock: published.open.selected_superblock,
                            next_sequence: published.next_sequence,
                            previous_frame_crc: published.previous_frame_crc,
                            valid_bytes: published.valid_bytes,
                        });
                        writer.remember(unix_cache::CachedUnixState {
                            file: state.file,
                            write_through: state.write_through,
                            stamp,
                            open: published.open,
                            next_sequence: published.next_sequence,
                            previous_frame_crc: published.previous_frame_crc,
                            valid_bytes: published.valid_bytes,
                        });
                    }
                    return Ok(out_open);
                }
                let _ = native_lock::unlock(&state.file);
            }
        }
        #[cfg(unix)]
        let (cached_file, unix_write_through) = match &unix_writer {
            Some(writer) => {
                let (f, wt) = writer.open_fresh(path)?;
                (Some(f), wt)
            }
            None => (cached_file, false),
        };
        let mut file = match cached_file {
            Some(file) => file,
            None => OpenOptions::new().read(true).write(true).open(path)?,
        };
        #[cfg(windows)]
        if let Some(writer) = &writer {
            writer.check_identity(&file)?;
        }
        #[cfg(unix)]
        if let Some(writer) = &unix_writer {
            writer.check_identity(&file)?;
        }
        native_lock::lock_exclusive(&file)?;

        let open = Self::open_inner_with_file(&mut NativeFile(&mut file), path, false)?;
        // This process confirmed a longer log on the same root. The damaged
        // frame is one of those commits, not one that was interrupted.
        if open.ignored_wal_tail.is_some()
            && path_guard.confirmed.is_some_and(|(root, live_bytes)| {
                root == open.selected_superblock && live_bytes > open.manifest.wal_live_bytes
            })
        {
            return Err(RdbFileError::ZoneUnrecoverable {
                zone: "wal",
                path: path.to_path_buf(),
            });
        }
        let stamp = file_mutation_stamp(&file)?;
        let cached_tail = cached_tail.filter(|tail| {
            stamp.as_ref() == Some(&tail.stamp)
                && tail.superblock == open.selected_superblock
                && tail.valid_bytes == open.manifest.wal_live_bytes
        });
        #[cfg(not(windows))]
        let snapshot_validated = cached_tail.is_some();
        #[cfg(windows)]
        let snapshot_validated = {
            windows::check_layout(&open)?;
            // Check the selected root before publishing any bytes. A rejected
            // append must not become visible if somebody later repairs the image.
            if read_valid_snapshot_reference(&mut NativeFile(&mut file), &open.manifest)?.is_none()
            {
                return Err(RdbFileError::ZoneUnrecoverable {
                    zone: "snapshot",
                    path: path.to_path_buf(),
                });
            }
            true
        };
        let wal_scan = match cached_tail {
            Some(tail) => WalScan {
                next_sequence: tail.next_sequence,
                previous_frame_crc: tail.previous_frame_crc,
                valid_bytes: tail.valid_bytes,
                payloads: Vec::new(),
                incomplete_tail: false,
                corrupt_tail_detected: false,
            },
            None => match wal_region_start_checked(&open)? {
                Some(wal_start) => {
                    scan_wal_with_file(&mut NativeFile(&mut file), &open, wal_start)?
                }
                None => WalScan {
                    next_sequence: 1,
                    ..WalScan::default()
                },
            },
        };
        #[cfg(windows)]
        let published = if retain {
            append_file(
                &mut WriteThroughNativeFile(&mut file),
                path,
                payloads,
                open,
                wal_scan,
                snapshot_validated,
                false,
            )?
        } else {
            append_file(
                &mut NativeFile(&mut file),
                path,
                payloads,
                open,
                wal_scan,
                snapshot_validated,
                false,
            )?
        };
        #[cfg(target_os = "linux")]
        let published = if unix_write_through {
            append_file(
                &mut WriteThroughNativeFile(&mut file),
                path,
                payloads,
                open,
                wal_scan,
                snapshot_validated,
                false,
            )?
        } else {
            append_file(
                &mut NativeFile(&mut file),
                path,
                payloads,
                open,
                wal_scan,
                snapshot_validated,
                false,
            )?
        };
        #[cfg(not(any(windows, target_os = "linux")))]
        let published = append_file(
            &mut NativeFile(&mut file),
            path,
            payloads,
            open,
            wal_scan,
            snapshot_validated,
            false,
        )?;
        let next_stamp = file_mutation_stamp(&file)?;
        native_lock::unlock(&file)?;
        path_guard.confirmed = Some(confirmed(&published.open));
        if let Some(stamp) = next_stamp
            .filter(|_| published.open.selected_superblock.generation == published.generation)
        {
            #[cfg(unix)]
            let cache_stamp = stamp.clone();
            path_guard.tail = Some(CachedWalTail {
                stamp,
                superblock: published.open.selected_superblock,
                next_sequence: published.next_sequence,
                previous_frame_crc: published.previous_frame_crc,
                valid_bytes: published.valid_bytes,
            });
            #[cfg(unix)]
            if let Some(writer) = &unix_writer {
                writer.remember(unix_cache::CachedUnixState {
                    file,
                    write_through: unix_write_through,
                    stamp: cache_stamp,
                    open: published.open.clone(),
                    next_sequence: published.next_sequence,
                    previous_frame_crc: published.previous_frame_crc,
                    valid_bytes: published.valid_bytes,
                });
                return Ok(published.open);
            }
        }
        #[cfg(windows)]
        if let Some(writer) = writer.filter(|_| retain) {
            writer.remember(windows::CachedProtectedState {
                file,
                open: published.open.clone(),
                next_sequence: published.next_sequence,
                previous_frame_crc: published.previous_frame_crc,
                valid_bytes: published.valid_bytes,
            });
        }
        Ok(published.open)
    }
    pub fn write_superblock_copy(
        file: &mut File,
        superblock: &EmbeddedRdbSuperblock,
    ) -> RdbFileResult<()> {
        super::write_superblock_copy(&mut NativeFile(file), superblock)
    }
}

fn confirmed(open: &EmbeddedRdbOpen) -> (EmbeddedRdbSuperblock, u64) {
    (open.selected_superblock, open.manifest.wal_live_bytes)
}

fn embedded_path_lock(path: &Path) -> Arc<Mutex<EmbeddedPathState>> {
    struct PathLockCache {
        by_canonical: HashMap<PathBuf, Arc<Mutex<EmbeddedPathState>>>,
        by_raw: HashMap<PathBuf, Arc<Mutex<EmbeddedPathState>>>,
    }
    static LOCKS: OnceLock<Mutex<PathLockCache>> = OnceLock::new();
    let cache = LOCKS.get_or_init(|| {
        Mutex::new(PathLockCache {
            by_canonical: HashMap::new(),
            by_raw: HashMap::new(),
        })
    });
    {
        let locks = cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(lock) = locks.by_raw.get(path) {
            return Arc::clone(lock);
        }
    }
    let key = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let mut locks = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let entry = locks
        .by_canonical
        .entry(key)
        .or_insert_with(|| Arc::new(Mutex::new(EmbeddedPathState::default())))
        .clone();
    if locks.by_raw.len() < 1024 {
        locks.by_raw.insert(path.to_path_buf(), Arc::clone(&entry));
    }
    entry
}

/// Scan the WAL, opening the file for reading. Callers already holding a
/// handle (the writer path) use [`scan_wal_with_file`] instead.
fn scan_wal(open: &EmbeddedRdbOpen) -> RdbFileResult<WalScan> {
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
        return Ok(WalScan {
            next_sequence: 1,
            ..WalScan::default()
        });
    }

    let mut file = File::open(&open.path)?;
    native_lock::lock_shared(&file)?;
    scan_wal_with_file(&mut NativeFile(&mut file), open, wal_start)
}

fn now_unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0)
}
