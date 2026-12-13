//! A Windows writer can reuse a checksum while its kernel handle continuously
//! denies other write opens (including pre-existing writable file mappings).
//! The proof belongs to the writer lifetime and one physical file, not a path.

use super::*;
use crate::vfs::windows_file_id;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use windows_sys::Win32::Foundation::{ERROR_SHARING_VIOLATION, GENERIC_READ, INVALID_HANDLE_VALUE};
use windows_sys::Win32::Storage::FileSystem::{
    ReOpenFile, FILE_FLAG_WRITE_THROUGH, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ,
    FILE_SHARE_WRITE,
};

pub(super) fn read_fence(file: &File) -> Option<File> {
    // SAFETY: ReOpenFile returns an independently owned synchronous handle
    // to the same object. Only the successful handle is transferred to File.
    let handle = unsafe {
        ReOpenFile(
            file.as_raw_handle(),
            GENERIC_READ,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            0,
        )
    };
    (handle != INVALID_HANDLE_VALUE).then(|| unsafe { File::from_raw_handle(handle) })
}

pub(super) struct CachedProtectedState {
    pub(super) file: File,
    pub(super) open: EmbeddedRdbOpen,
    pub(super) next_sequence: u64,
    pub(super) previous_frame_crc: u32,
    pub(super) valid_bytes: u64,
}

#[cfg_attr(
    target_pointer_width = "64",
    expect(
        clippy::large_enum_variant,
        reason = "Move the cached file state without a heap allocation on each Windows append"
    )
)]
pub(super) enum ProtectedAppend {
    Cached(CachedProtectedState),
    Fresh(File),
}

pub(super) struct Writer {
    identity: (u64, [u8; 16]),
    validated: Mutex<Option<CachedProtectedState>>,
}

impl Writer {
    pub(super) fn new(fence: &File) -> Option<Arc<Self>> {
        Some(Arc::new(Self {
            identity: windows_file_id(fence).ok()?,
            validated: Mutex::new(None),
        }))
    }

    pub(super) fn invalidate(&self) {
        self.validated
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
    }

    pub(super) fn open_append(&self, path: &Path) -> std::io::Result<Option<ProtectedAppend>> {
        // Take before every fallible operation; an error closes the protected
        // handle and cannot leave a proof for a partially published commit.
        let cached = self
            .validated
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(state) = cached {
            // This handle only identifies the path. Data I/O uses the protected handle.
            let named = OpenOptions::new()
                .access_mode(FILE_READ_ATTRIBUTES)
                .open(path)?;
            self.check_identity(&named)?;
            return Ok(Some(ProtectedAppend::Cached(state)));
        }
        // A writable handle or mapping already held by another caller makes
        // this reservation fail. The ordinary append then verifies the bytes.
        // Open with FILE_FLAG_WRITE_THROUGH so overwrites into the preallocated
        // circular WAL region and alternate superblock slot reach non-volatile
        // media via NVMe/SCSI FUA without a volume-wide FlushFileBuffers stall.
        let file = match OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_WRITE_THROUGH)
            .open(path)
        {
            Ok(file) => file,
            Err(err) if err.raw_os_error() == Some(ERROR_SHARING_VIOLATION as i32) => {
                return Ok(None)
            }
            Err(err) => return Err(err),
        };
        Ok(Some(ProtectedAppend::Fresh(file)))
    }

    pub(super) fn check_identity(&self, file: &File) -> std::io::Result<()> {
        if windows_file_id(file)? != self.identity {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "embedded writer path no longer names the fenced file",
            ));
        }
        Ok(())
    }

    pub(super) fn remember(&self, state: CachedProtectedState) {
        *self.validated.lock().unwrap_or_else(|p| p.into_inner()) = Some(state);
    }
}

pub(super) fn check_layout(open: &EmbeddedRdbOpen) -> RdbFileResult<()> {
    let m = &open.manifest;
    let invalid =
        || RdbFileError::InvalidOperation("overlapping or invalid embedded WAL region".into());
    let wal_end = m
        .wal_region_offset
        .checked_add(m.wal_region_bytes)
        .ok_or_else(invalid)?;
    if m.wal_region_offset < EMBEDDED_RDB_MANIFEST_ZONE_END {
        return Err(invalid());
    }
    if m.snapshot_bytes != 0 {
        let snap_end = m
            .snapshot_offset
            .checked_add(m.snapshot_bytes)
            .ok_or_else(invalid)?;
        if m.snapshot_offset < EMBEDDED_RDB_MANIFEST_ZONE_END
            || (m.snapshot_offset < wal_end && m.wal_region_offset < snap_end)
        {
            return Err(invalid());
        }
    }
    Ok(())
}
