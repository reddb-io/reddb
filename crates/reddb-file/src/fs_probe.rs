//! Filesystem detection and storage-behavior profiling (`R-11`).
//!
//! Probes the underlying filesystem (`fstatfs` on Linux/macOS,
//! `GetVolumeInformationByHandleW` + `FILE_STORAGE_INFO` on Windows) so the
//! WAL, pager, and runtime can adapt durability, preallocation, CoW flags,
//! group-commit coalescing, and operator warnings to the real storage medium
//! instead of assuming every mount behaves like local NVMe `ext4`/`NTFS`.

use std::fmt;
use std::path::Path;

/// Recognized host filesystem families.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FsKind {
    Ext4,
    Xfs,
    Btrfs,
    Zfs,
    Apfs,
    HfsPlus,
    Ntfs,
    ReFs,
    Fat32,
    ExFat,
    Nfs,
    Smb,
    Tmpfs,
    OverlayFs,
    Fuse,
    Unknown,
}

impl FsKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ext4 => "ext4",
            Self::Xfs => "xfs",
            Self::Btrfs => "btrfs",
            Self::Zfs => "zfs",
            Self::Apfs => "apfs",
            Self::HfsPlus => "hfs+",
            Self::Ntfs => "ntfs",
            Self::ReFs => "refs",
            Self::Fat32 => "fat32",
            Self::ExFat => "exfat",
            Self::Nfs => "nfs",
            Self::Smb => "smb",
            Self::Tmpfs => "tmpfs",
            Self::OverlayFs => "overlayfs",
            Self::Fuse => "fuse",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for FsKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Capabilities and operational recommendations derived from a probed
/// filesystem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FsProfile {
    pub kind: FsKind,
    /// Raw OS filesystem name when available (e.g. `"NTFS"`, `"ext4"`, `"apfs"`).
    pub fs_name: String,
    /// Physical/atomic sector size in bytes (defaults to `4096`).
    pub physical_sector_bytes: u32,
    /// False for network filesystems (`NFS`, `SMB`/`CIFS`).
    pub is_local: bool,
    /// True for copy-on-write filesystems (`Btrfs`, `ZFS`, `APFS`, `ReFS`).
    pub is_cow: bool,
    /// True for non-persistent RAM-backed filesystems (`tmpfs`, `ramfs`).
    pub is_volatile: bool,
    /// True when running inside a container union layer (`overlayfs`).
    pub is_overlay: bool,
    /// Whether opening preallocated V4 WAL files with OS write-through
    /// (`FILE_FLAG_WRITE_THROUGH` / `O_DSYNC`) is safe and beneficial.
    ///
    /// False on CoW filesystems (unless `FS_NOCOW_FL` was applied to a new
    /// Btrfs file), network mounts (where every frame becomes a synchronous
    /// network RPC), FAT32/exFAT, and `overlayfs`.
    pub fua_write_through_safe: bool,
    /// Whether `fallocate` / extent reservation is natively supported without
    /// slow synchronous zero-fills.
    pub supports_fallocate: bool,
    /// Whether POSIX directory `fsync` is supported and meaningful.
    pub supports_dir_sync: bool,
    /// Hard maximum single-file size enforced by the filesystem, if bounded
    /// below multi-terabyte scale (e.g. `4 GiB - 1` on `FAT32`).
    pub max_file_bytes: Option<u64>,
    /// Optional cap on V4 WAL preallocation bursts for slow/removable media
    /// (`FAT32` / `exFAT`).
    pub recommended_wal_prealloc_cap: Option<u64>,
    /// Suggested minimum group-commit coalescing window (ms) when the user left
    /// `window_ms = 0` (e.g. `2 ms` on `NFS`/`SMB` to amortize network RTT).
    pub recommended_group_commit_window_ms: Option<u64>,
}

/// Maximum file size on FAT32 volumes (`2^32 - 1` bytes = 4 GiB - 1).
pub const FAT32_MAX_FILE_BYTES: u64 = 0xFFFF_FFFF;

impl FsProfile {
    /// Deterministic constructor from a classified [`FsKind`], raw OS name, and
    /// physical sector size. Used both by OS probes and cross-platform tests.
    pub fn from_kind(kind: FsKind, fs_name: impl Into<String>, physical_sector_bytes: u32) -> Self {
        let sector = if physical_sector_bytes == 0 {
            4096
        } else {
            physical_sector_bytes
        };
        let is_local = !matches!(kind, FsKind::Nfs | FsKind::Smb);
        let is_cow = matches!(
            kind,
            FsKind::Btrfs | FsKind::Zfs | FsKind::Apfs | FsKind::ReFs
        );
        let is_volatile = matches!(kind, FsKind::Tmpfs);
        let is_overlay = matches!(kind, FsKind::OverlayFs);
        // Local journaling filesystems (ext4, xfs, ntfs) and unknown local
        // mounts benefit from preallocated write-through (NVMe FUA). CoW,
        // network, overlay, and FAT mounts intentionally avoid blind O_DSYNC
        // prealloc overwrites.
        let fua_write_through_safe = matches!(
            kind,
            FsKind::Ext4 | FsKind::Xfs | FsKind::Ntfs | FsKind::Unknown
        );
        let supports_fallocate = matches!(
            kind,
            FsKind::Ext4 | FsKind::Xfs | FsKind::Btrfs | FsKind::Ntfs | FsKind::Tmpfs
        );
        let supports_dir_sync = !matches!(
            kind,
            FsKind::Ntfs | FsKind::ReFs | FsKind::Fat32 | FsKind::ExFat | FsKind::Tmpfs
        );
        let max_file_bytes = match kind {
            FsKind::Fat32 => Some(FAT32_MAX_FILE_BYTES),
            _ => None,
        };
        let recommended_wal_prealloc_cap = match kind {
            FsKind::Fat32 | FsKind::ExFat => Some(crate::wal_header::PREALLOC_WAL_INITIAL_BYTES),
            _ => None,
        };
        let recommended_group_commit_window_ms = match kind {
            FsKind::Nfs | FsKind::Smb => Some(2),
            _ => None,
        };
        Self {
            kind,
            fs_name: fs_name.into(),
            physical_sector_bytes: sector,
            is_local,
            is_cow,
            is_volatile,
            is_overlay,
            fua_write_through_safe,
            supports_fallocate,
            supports_dir_sync,
            max_file_bytes,
            recommended_wal_prealloc_cap,
            recommended_group_commit_window_ms,
        }
    }

    /// Fallback profile when filesystem probing is unavailable (e.g. in-memory
    /// test VFS or WASI).
    pub fn unknown() -> Self {
        Self::from_kind(FsKind::Unknown, "unknown", 4096)
    }

    /// Classify a Windows or macOS filesystem name string (case-insensitive).
    pub fn from_fs_name(name: &str, physical_sector_bytes: u32, is_remote: bool) -> Self {
        let trimmed = name.trim();
        let lower = trimmed.to_ascii_lowercase();
        let kind = if is_remote {
            if lower.contains("nfs") {
                FsKind::Nfs
            } else {
                FsKind::Smb
            }
        } else if lower == "ntfs" {
            FsKind::Ntfs
        } else if lower == "refs" {
            FsKind::ReFs
        } else if lower == "fat32" || lower == "fat" || lower == "msdos" || lower == "vfat" {
            FsKind::Fat32
        } else if lower == "exfat" {
            FsKind::ExFat
        } else if lower == "apfs" {
            FsKind::Apfs
        } else if lower == "hfs" || lower == "hfs+" || lower == "hfsplus" {
            FsKind::HfsPlus
        } else if lower.starts_with("ext") {
            FsKind::Ext4
        } else if lower == "xfs" {
            FsKind::Xfs
        } else if lower == "btrfs" {
            FsKind::Btrfs
        } else if lower == "zfs" {
            FsKind::Zfs
        } else if lower == "nfs" || lower == "nfs4" {
            FsKind::Nfs
        } else if lower == "smbfs" || lower == "cifs" || lower == "smb" || lower == "smb2" {
            FsKind::Smb
        } else if lower == "tmpfs" || lower == "ramfs" {
            FsKind::Tmpfs
        } else if lower == "overlay" || lower == "overlayfs" {
            FsKind::OverlayFs
        } else if lower.starts_with("fuse") {
            FsKind::Fuse
        } else {
            FsKind::Unknown
        };
        Self::from_kind(kind, trimmed, physical_sector_bytes)
    }

    /// Classify a Linux `statfs.f_type` magic number.
    pub fn from_linux_magic(f_type: i64, block_size: u32) -> Self {
        // Magic constants from Linux `include/uapi/linux/magic.h`.
        const EXT4_SUPER_MAGIC: i64 = 0xEF53;
        const XFS_SUPER_MAGIC: i64 = 0x5846_5342;
        const BTRFS_SUPER_MAGIC: i64 = 0x9123_683E;
        const ZFS_SUPER_MAGIC: i64 = 0x2FC1_2FC1;
        const MSDOS_SUPER_MAGIC: i64 = 0x4D44;
        const EXFAT_SUPER_MAGIC: i64 = 0x2011_BAB0;
        const NFS_SUPER_MAGIC: i64 = 0x6969;
        const SMB_SUPER_MAGIC: i64 = 0x517B;
        const SMB2_MAGIC_NUMBER: i64 = 0xFE53_4D42;
        const CIFS_MAGIC_NUMBER: i64 = 0xFF53_4D42;
        const TMPFS_MAGIC: i64 = 0x0102_1994;
        const RAMFS_MAGIC: i64 = 0x8584_58F6;
        const OVERLAYFS_SUPER_MAGIC: i64 = 0x794C_7630;
        const FUSE_SUPER_MAGIC: i64 = 0x6573_5546;

        let kind = match f_type {
            EXT4_SUPER_MAGIC => FsKind::Ext4,
            XFS_SUPER_MAGIC => FsKind::Xfs,
            BTRFS_SUPER_MAGIC => FsKind::Btrfs,
            ZFS_SUPER_MAGIC => FsKind::Zfs,
            MSDOS_SUPER_MAGIC => FsKind::Fat32,
            EXFAT_SUPER_MAGIC => FsKind::ExFat,
            NFS_SUPER_MAGIC => FsKind::Nfs,
            SMB_SUPER_MAGIC | SMB2_MAGIC_NUMBER | CIFS_MAGIC_NUMBER => FsKind::Smb,
            TMPFS_MAGIC | RAMFS_MAGIC => FsKind::Tmpfs,
            OVERLAYFS_SUPER_MAGIC => FsKind::OverlayFs,
            FUSE_SUPER_MAGIC => FsKind::Fuse,
            _ => FsKind::Unknown,
        };
        Self::from_kind(kind, kind.as_str(), block_size)
    }

    /// Probe the filesystem hosting `path` (walking up to the nearest existing
    /// parent directory if `path` has not been created yet).
    pub fn probe_path(path: &Path) -> Self {
        let mut cursor = Some(path);
        while let Some(candidate) = cursor {
            if candidate.exists() {
                return probe_existing_path(candidate);
            }
            cursor = candidate.parent().filter(|p| !p.as_os_str().is_empty());
        }
        Self::unknown()
    }

    /// Probe the filesystem of an already-open [`std::fs::File`].
    pub fn probe_file(file: &std::fs::File) -> Self {
        probe_open_file(file)
    }

    /// Return actionable operational warnings for hazardous or suboptimal
    /// mount types (suitable for startup logs and `SHOW STORAGE` diagnostics).
    pub fn diagnostic_warnings(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        match self.kind {
            FsKind::OverlayFs => {
                out.push("database resides on overlayfs (container layer); mount a dedicated ext4/xfs volume to avoid copy-up stalls and inconsistent sync semantics");
            }
            FsKind::Fat32 => {
                out.push("database resides on FAT32 (4 GiB max file size, no POSIX dir-fsync); WAL preallocation capped at 256 KiB and O_DSYNC disabled");
            }
            FsKind::ExFat => {
                out.push("database resides on exFAT (removable/no POSIX dir-fsync); WAL preallocation capped at 256 KiB");
            }
            FsKind::Nfs | FsKind::Smb => {
                out.push("database resides on a network filesystem (NFS/SMB); disabling per-frame write-through FUA and widening group-commit coalescing (avoid multi-host writers on NFSv3)");
            }
            FsKind::Tmpfs => {
                out.push("database resides on volatile tmpfs/ramfs; data will NOT survive host reboot (skipping redundant fsync barriers)");
            }
            FsKind::Btrfs => {
                out.push("database resides on CoW Btrfs; attempting FS_NOCOW_FL on fresh V4 WAL files to prevent CoW write amplification");
            }
            FsKind::Zfs => {
                out.push("database resides on CoW ZFS; using standard sync_data barriers instead of preallocated O_DSYNC overwrites");
            }
            _ => {}
        }
        out
    }

    /// Concise single-line human/agent summary for boot logs.
    pub fn summary(&self) -> String {
        let mut flags = Vec::with_capacity(5);
        flags.push(if self.is_local { "local" } else { "network" });
        if self.is_cow {
            flags.push("cow");
        }
        if self.is_volatile {
            flags.push("volatile");
        }
        if self.is_overlay {
            flags.push("overlayfs");
        }
        format!(
            "{} ({}, sector={}B, fua={})",
            self.kind,
            flags.join(","),
            self.physical_sector_bytes,
            self.fua_write_through_safe
        )
    }
}

/// On Linux Btrfs, attempt to set `FS_NOCOW_FL` (`chattr +C`) on an empty
/// newly-created WAL file so fixed-VDL overwrites do not trigger CoW
/// fragmentation and write amplification. Returns `true` iff the flag was
/// applied.
pub fn try_disable_cow_on_file(file: &std::fs::File) -> bool {
    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "x86",
            target_arch = "arm",
            target_arch = "riscv64"
        )
    ))]
    {
        use std::os::unix::io::AsRawFd;
        // Linux generic ioctl encoding:
        // `FS_IOC_GETFLAGS` = _IOR('f', 1, long),
        // `FS_IOC_SETFLAGS` = _IOW('f', 2, long),
        // `FS_NOCOW_FL`     = 0x0080_0000.
        const LONG_BYTES: u32 = std::mem::size_of::<libc::c_long>() as u32;
        const FS_IOC_GETFLAGS: u32 = (2u32 << 30) | (LONG_BYTES << 16) | ((b'f' as u32) << 8) | 1;
        const FS_IOC_SETFLAGS: u32 = (1u32 << 30) | (LONG_BYTES << 16) | ((b'f' as u32) << 8) | 2;
        const FS_NOCOW_FL: libc::c_int = 0x0080_0000;
        let fd = file.as_raw_fd();
        let mut flags: libc::c_int = 0;
        // SAFETY: `fd` is a valid open file descriptor and `flags` is an
        // initialized `c_int` matching the kernel's expected `int *` argument.
        if unsafe { libc::ioctl(fd, FS_IOC_GETFLAGS as _, &mut flags) } != 0 {
            return false;
        }
        if (flags & FS_NOCOW_FL) != 0 {
            return true;
        }
        flags |= FS_NOCOW_FL;
        // SAFETY: same valid `fd` and initialized `flags` pointer.
        unsafe { libc::ioctl(fd, FS_IOC_SETFLAGS as _, &flags) == 0 }
    }
    #[cfg(not(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "x86",
            target_arch = "arm",
            target_arch = "riscv64"
        )
    )))]
    {
        let _ = file;
        false
    }
}

#[cfg(target_os = "linux")]
fn probe_existing_path(path: &Path) -> FsProfile {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let Ok(cpath) = CString::new(path.as_os_str().as_bytes()) else {
        return FsProfile::unknown();
    };
    let mut buf: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `cpath` is NUL-terminated and `buf` is valid writable memory.
    if unsafe { libc::statfs(cpath.as_ptr(), &mut buf) } != 0 {
        return FsProfile::unknown();
    }
    let bsize = u32::try_from(buf.f_bsize).unwrap_or(4096);
    #[allow(clippy::unnecessary_cast)]
    let f_type = buf.f_type as i64;
    FsProfile::from_linux_magic(f_type, bsize)
}

#[cfg(target_os = "linux")]
fn probe_open_file(file: &std::fs::File) -> FsProfile {
    use std::os::unix::io::AsRawFd;
    let mut buf: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `file` owns a live fd and `buf` is valid writable memory.
    if unsafe { libc::fstatfs(file.as_raw_fd(), &mut buf) } != 0 {
        return FsProfile::unknown();
    }
    let bsize = u32::try_from(buf.f_bsize).unwrap_or(4096);
    #[allow(clippy::unnecessary_cast)]
    let f_type = buf.f_type as i64;
    FsProfile::from_linux_magic(f_type, bsize)
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
fn probe_existing_path(path: &Path) -> FsProfile {
    use std::ffi::{CStr, CString};
    use std::os::unix::ffi::OsStrExt;
    let Ok(cpath) = CString::new(path.as_os_str().as_bytes()) else {
        return FsProfile::unknown();
    };
    let mut buf: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `cpath` is NUL-terminated and `buf` is valid writable memory.
    if unsafe { libc::statfs(cpath.as_ptr(), &mut buf) } != 0 {
        return FsProfile::unknown();
    }
    let name = unsafe { CStr::from_ptr(buf.f_fstypename.as_ptr()) }
        .to_string_lossy()
        .into_owned();
    let is_remote = (buf.f_flags & (libc::MNT_LOCAL as u32)) == 0;
    FsProfile::from_fs_name(&name, buf.f_bsize, is_remote)
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
fn probe_open_file(file: &std::fs::File) -> FsProfile {
    use std::ffi::CStr;
    use std::os::unix::io::AsRawFd;
    let mut buf: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `file` owns a live fd and `buf` is valid writable memory.
    if unsafe { libc::fstatfs(file.as_raw_fd(), &mut buf) } != 0 {
        return FsProfile::unknown();
    }
    let name = unsafe { CStr::from_ptr(buf.f_fstypename.as_ptr()) }
        .to_string_lossy()
        .into_owned();
    let is_remote = (buf.f_flags & (libc::MNT_LOCAL as u32)) == 0;
    FsProfile::from_fs_name(&name, buf.f_bsize, is_remote)
}

#[cfg(windows)]
fn probe_existing_path(path: &Path) -> FsProfile {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ,
        FILE_SHARE_WRITE,
    };
    let file = match std::fs::OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
    {
        Ok(f) => f,
        Err(_) => return FsProfile::unknown(),
    };
    let is_remote = is_windows_remote_path(path);
    probe_windows_handle(&file, is_remote)
}

#[cfg(windows)]
fn probe_open_file(file: &std::fs::File) -> FsProfile {
    probe_windows_handle(file, false)
}

#[cfg(windows)]
fn is_windows_remote_path(path: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDriveTypeW;
    const DRIVE_REMOTE: u32 = 4;
    let raw = path.as_os_str().to_string_lossy();
    if raw.starts_with(r"\\") && !raw.starts_with(r"\\?\") {
        return true;
    }
    if raw.starts_with(r"\\?\UNC\") {
        return true;
    }
    let canonical = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let Some(std::path::Component::Prefix(prefix)) = canonical.components().next() else {
        return false;
    };
    let mut root: Vec<u16> = prefix.as_os_str().encode_wide().collect();
    if !root.ends_with(&[b'\\' as u16]) {
        root.push(b'\\' as u16);
    }
    root.push(0);
    // SAFETY: `root` is a NUL-terminated UTF-16 drive root string.
    unsafe { GetDriveTypeW(root.as_ptr()) == DRIVE_REMOTE }
}

#[cfg(windows)]
fn probe_windows_handle(file: &std::fs::File, is_remote: bool) -> FsProfile {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        FileStorageInfo, GetFileInformationByHandleEx, GetVolumeInformationByHandleW,
        FILE_STORAGE_INFO,
    };
    let handle = file.as_raw_handle();
    let mut fs_name_buf = [0u16; 64];
    // SAFETY: `handle` is live; output buffer pointer and length are valid.
    let ok = unsafe {
        GetVolumeInformationByHandleW(
            handle,
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            fs_name_buf.as_mut_ptr(),
            fs_name_buf.len() as u32,
        )
    };
    let fs_name = if ok != 0 {
        let len = fs_name_buf
            .iter()
            .position(|&c| c == 0)
            .unwrap_or(fs_name_buf.len());
        String::from_utf16_lossy(&fs_name_buf[..len])
    } else {
        String::new()
    };

    let mut storage_info: FILE_STORAGE_INFO = unsafe { std::mem::zeroed() };
    // SAFETY: `handle` is live and `storage_info` matches `FileStorageInfo`.
    let storage_ok = unsafe {
        GetFileInformationByHandleEx(
            handle,
            FileStorageInfo,
            (&mut storage_info as *mut FILE_STORAGE_INFO).cast(),
            std::mem::size_of::<FILE_STORAGE_INFO>() as u32,
        )
    };
    let sector = if storage_ok != 0 && storage_info.PhysicalBytesPerSectorForAtomicity > 0 {
        storage_info.PhysicalBytesPerSectorForAtomicity
    } else if storage_ok != 0 && storage_info.LogicalBytesPerSector > 0 {
        storage_info.LogicalBytesPerSector
    } else {
        4096
    };

    if fs_name.is_empty() {
        let mut profile = FsProfile::unknown();
        profile.physical_sector_bytes = sector;
        if is_remote {
            profile = FsProfile::from_kind(FsKind::Smb, "remote", sector);
        }
        profile
    } else {
        FsProfile::from_fs_name(&fs_name, sector, is_remote)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "ios", windows)))]
fn probe_existing_path(_path: &Path) -> FsProfile {
    FsProfile::unknown()
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "ios", windows)))]
fn probe_open_file(_file: &std::fs::File) -> FsProfile {
    FsProfile::unknown()
}

/// Coarse storage performance tier derived from filesystem type, block device
/// topology, and boot-time `fdatasync` latency.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StorageTier {
    /// Local multi-queue NVMe or ultra-low-latency solid-state storage (<800 µs fsync).
    Nvme,
    /// Local SATA/cloud SSD storage (~0.8–3 ms fsync).
    Ssd,
    /// High-latency flash/SD/MMC, rotational HDD, or network-attached storage (>=3 ms fsync).
    SdOrNetwork,
    /// Volatile RAM-backed filesystem (`tmpfs`/`ramfs`) or in-memory store.
    Tmpfs,
}

impl StorageTier {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nvme => "nvme",
            Self::Ssd => "ssd",
            Self::SdOrNetwork => "sd_or_network",
            Self::Tmpfs => "tmpfs",
        }
    }
}

impl fmt::Display for StorageTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Hardware-level storage probe combining [`FsProfile`] with block-device queue
/// topology, available volume capacity, and a fast preallocated `fdatasync`
/// latency sample.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageHardwareProbe {
    pub fs: FsProfile,
    pub tier: StorageTier,
    /// Fastest preallocated 4 KiB `sync_data()` in microseconds (`0` for
    /// volatile / in-memory / read-only mounts where no probe ran).
    pub baseline_fsync_us: u64,
    /// Detected hardware I/O queue count (e.g. NVMe multi-queue count on Linux).
    /// Always `>= 1`.
    pub hw_queues: usize,
    /// Available free bytes on the target volume (`0` if undetectable).
    pub available_disk_bytes: u64,
}

impl StorageHardwareProbe {
    /// Zero-I/O probe used for `:memory:` runtimes and deterministic tests.
    pub fn in_memory() -> Self {
        Self {
            fs: FsProfile::from_kind(FsKind::Tmpfs, "memory", 4096),
            tier: StorageTier::Tmpfs,
            baseline_fsync_us: 0,
            hw_queues: 1,
            available_disk_bytes: 0,
        }
    }

    /// Deterministic storage-tier classifier used by both live probes and
    /// cross-platform unit tests.
    pub fn classify_tier(
        fs: &FsProfile,
        is_nvme: bool,
        is_rotational: Option<bool>,
        is_mmc_or_sd: bool,
        baseline_fsync_us: u64,
    ) -> StorageTier {
        if fs.is_volatile {
            return StorageTier::Tmpfs;
        }
        let quick = baseline_fsync_us > 0 && baseline_fsync_us < 800;
        // Virtual disks often call themselves rotational. A real one needs
        // several milliseconds for a write.
        let rotational = is_rotational == Some(true);
        if !fs.is_local || is_mmc_or_sd || (rotational && !quick) {
            return StorageTier::SdOrNetwork;
        }
        if is_nvme || (quick && !rotational) {
            return StorageTier::Nvme;
        }
        if baseline_fsync_us >= 3_000 {
            return StorageTier::SdOrNetwork;
        }
        StorageTier::Ssd
    }

    /// Probe filesystem, block-device queues, free space, and (optionally)
    /// fastest preallocated 4 KiB `sync_data()` for `path`.
    pub fn probe_path(path: &Path, run_fsync_probe: bool) -> Self {
        let fs = FsProfile::probe_path(path);
        let existing = nearest_existing_dir(path);
        let available_disk_bytes = existing
            .as_deref()
            .and_then(probe_available_disk_bytes)
            .unwrap_or(0);
        let blk = existing
            .as_deref()
            .map(probe_block_device_info)
            .unwrap_or_default();
        let baseline_fsync_us = if run_fsync_probe && !fs.is_volatile {
            existing
                .as_deref()
                .and_then(measure_prealloc_fsync_us)
                .unwrap_or(0)
        } else {
            0
        };
        let tier = Self::classify_tier(
            &fs,
            blk.is_nvme,
            blk.is_rotational,
            blk.is_mmc_or_sd,
            baseline_fsync_us,
        );
        Self {
            fs,
            tier,
            baseline_fsync_us,
            hw_queues: blk.hw_queues.max(1),
            available_disk_bytes,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct BlockDeviceInfo {
    is_nvme: bool,
    is_mmc_or_sd: bool,
    is_rotational: Option<bool>,
    hw_queues: usize,
}

fn nearest_existing_dir(path: &Path) -> Option<std::path::PathBuf> {
    let mut cursor = Some(path);
    while let Some(candidate) = cursor {
        if candidate.exists() {
            if candidate.is_dir() {
                return Some(candidate.to_path_buf());
            }
            return candidate.parent().map(Path::to_path_buf);
        }
        cursor = candidate.parent().filter(|p| !p.as_os_str().is_empty());
    }
    None
}

/// The fastest of a few writes, in microseconds. The server keeps the result
/// until its next start. Other work on the disk makes a write slower, never
/// faster, so one quick write is enough to show a fast disk (B-1023).
#[cfg(not(any(target_arch = "wasm32", target_os = "espidf")))]
fn fastest_write_us(mut write: impl FnMut(u64) -> Option<std::time::Duration>) -> Option<u64> {
    use std::time::Duration;

    let mut fastest = Duration::MAX;
    let mut total = Duration::ZERO;
    for number in 1..=8 {
        let took = write(number)?;
        fastest = fastest.min(took);
        total += took;
        // A slow disk must not hold up the start.
        if number >= 3 && total >= Duration::from_millis(100) {
            break;
        }
    }
    Some(u64::try_from(fastest.as_micros()).map_or(u64::MAX, |us| us.max(1)))
}

/// Measure the fastest preallocated 4 KiB `sync_data()` in microseconds.
/// Uses a temporary hidden file in `dir` that is always unlinked before return.
///
/// Results are cached per directory within the process (bounded to 64 entries;
/// disable via `REDDB_DISABLE_FSYNC_PROBE_CACHE=1`) so repeated embedded opens
/// in the same process pay zero temp-file creations and zero blocking
/// `sync_data()` probes.
#[cfg(not(any(target_arch = "wasm32", target_os = "espidf")))]
fn measure_prealloc_fsync_us(dir: &Path) -> Option<u64> {
    use std::collections::HashMap;
    use std::io::{Seek, SeekFrom, Write};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Mutex, OnceLock};
    use std::time::Instant;

    const MAX_CACHED_DIRS: usize = 64;

    static CACHE_DISABLED: OnceLock<bool> = OnceLock::new();
    let cache_enabled = !*CACHE_DISABLED.get_or_init(|| {
        std::env::var("REDDB_DISABLE_FSYNC_PROBE_CACHE")
            .ok()
            .is_some_and(|v| {
                matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "on" | "yes"
                )
            })
    });

    static FSYNC_CACHE: OnceLock<Mutex<HashMap<PathBuf, u64>>> = OnceLock::new();
    if cache_enabled {
        let cache = FSYNC_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
        if let Ok(guard) = cache.lock() {
            if let Some(&cached_us) = guard.get(dir) {
                return Some(cached_us);
            }
        }
    }

    static PROBE_SEQ: AtomicUsize = AtomicUsize::new(0);
    let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
    let probe_path = dir.join(format!(".reddb-hw-probe-{}-{seq}", std::process::id()));

    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let _cleanup = Cleanup(probe_path.clone());

    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&probe_path)
        .ok()?;

    // Preallocate 16 KiB once so the timed overwrites measure steady-state
    // preallocated WAL `sync_data()` rather than fresh inode block allocation.
    let page = [0xA5u8; 4096];
    for _ in 0..4 {
        file.write_all(&page).ok()?;
    }
    file.sync_data().ok()?;

    let fastest_us = fastest_write_us(|number| {
        file.seek(SeekFrom::Start(number % 4 * 4096)).ok()?;
        let started = Instant::now();
        file.write_all(&page).ok()?;
        file.sync_data().ok()?;
        Some(started.elapsed())
    })?;

    if cache_enabled {
        let cache = FSYNC_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
        if let Ok(mut guard) = cache.lock() {
            if guard.len() >= MAX_CACHED_DIRS && !guard.contains_key(dir) {
                guard.clear();
            }
            guard.insert(dir.to_path_buf(), fastest_us);
        }
    }
    Some(fastest_us)
}

#[cfg(any(target_arch = "wasm32", target_os = "espidf"))]
fn measure_prealloc_fsync_us(_dir: &Path) -> Option<u64> {
    None
}

#[cfg(target_os = "linux")]
#[allow(clippy::unnecessary_cast)]
fn probe_available_disk_bytes(dir: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let cpath = CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut buf: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `cpath` is NUL-terminated and `buf` is valid writable memory.
    if unsafe { libc::statvfs(cpath.as_ptr(), &mut buf) } != 0 {
        return None;
    }
    let frsize = if buf.f_frsize > 0 {
        buf.f_frsize as u64
    } else {
        buf.f_bsize as u64
    };
    Some((buf.f_bavail as u64).saturating_mul(frsize))
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
#[allow(clippy::unnecessary_cast)]
fn probe_available_disk_bytes(dir: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let cpath = CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut buf: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(cpath.as_ptr(), &mut buf) } != 0 {
        return None;
    }
    let frsize = if buf.f_frsize > 0 {
        buf.f_frsize as u64
    } else {
        buf.f_bsize as u64
    };
    Some((buf.f_bavail as u64).saturating_mul(frsize))
}

#[cfg(windows)]
fn probe_available_disk_bytes(dir: &Path) -> Option<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
    let mut wide: Vec<u16> = dir.as_os_str().encode_wide().collect();
    wide.push(0);
    let mut free_avail: u64 = 0;
    // SAFETY: `wide` is NUL-terminated UTF-16 and `free_avail` is valid writable memory.
    let ok = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut free_avail,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    (ok != 0).then_some(free_avail)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "ios", windows)))]
fn probe_available_disk_bytes(_dir: &Path) -> Option<u64> {
    None
}

/// Decode Linux `st_dev` (`dev_t`) into `(major, minor)` per Linux
/// `sysmacros.h` bit layout without depending on libc macro availability across
/// glibc/musl/32-bit targets.
#[cfg(any(target_os = "linux", test))]
fn linux_dev_major_minor(dev: u64) -> (u32, u32) {
    let major =
        (((dev & 0x0000_0000_000f_ff00) >> 8) | ((dev & 0xffff_f000_0000_0000) >> 32)) as u32;
    let minor = ((dev & 0x0000_0000_0000_00ff) | ((dev & 0x0000_0fff_fff0_0000) >> 12)) as u32;
    (major, minor)
}

#[cfg(target_os = "linux")]
fn probe_block_device_info(dir: &Path) -> BlockDeviceInfo {
    use std::os::linux::fs::MetadataExt;
    let Ok(meta) = std::fs::metadata(dir) else {
        return BlockDeviceInfo::default();
    };
    let (major, minor) = linux_dev_major_minor(meta.st_dev());
    let sys_dev = Path::new("/sys/dev/block").join(format!("{major}:{minor}"));
    let Ok(resolved) = std::fs::canonicalize(&sys_dev) else {
        return BlockDeviceInfo::default();
    };
    // Walk up if `resolved` points to a partition (e.g. `.../nvme0n1/nvme0n1p2`
    // or `.../mmcblk0/mmcblk0p2`) so we reach the parent disk directory holding `queue/`.
    let disk_dir = if resolved.join("queue").is_dir() {
        resolved
    } else if let Some(parent) = resolved.parent() {
        if parent.join("queue").is_dir() {
            parent.to_path_buf()
        } else {
            resolved
        }
    } else {
        resolved
    };
    let dev_name = disk_dir
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    let is_nvme = dev_name.starts_with("nvme");
    let is_mmc_or_sd = dev_name.starts_with("mmcblk");
    let is_rotational = std::fs::read_to_string(disk_dir.join("queue/rotational"))
        .ok()
        .and_then(|raw| raw.trim().parse::<u8>().ok())
        .map(|flag| flag != 0);
    let hw_queues = std::fs::read_dir(disk_dir.join("mq"))
        .ok()
        .map(|entries| entries.filter_map(Result::ok).count())
        .filter(|&count| count > 0)
        .unwrap_or(1);
    BlockDeviceInfo {
        is_nvme,
        is_mmc_or_sd,
        is_rotational,
        hw_queues,
    }
}

#[cfg(not(target_os = "linux"))]
fn probe_block_device_info(_dir: &Path) -> BlockDeviceInfo {
    BlockDeviceInfo::default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_busy_moment_does_not_make_a_disk_slow() {
        let tier = |times_us: &[u64]| {
            let mut writes = 0;
            let fastest = fastest_write_us(|_| {
                let took = times_us[writes % times_us.len()];
                writes += 1;
                Some(Duration::from_micros(took))
            })
            .expect("measured");
            let fs = FsProfile::from_kind(FsKind::Ext4, "ext4", 4096);
            let tier = StorageHardwareProbe::classify_tier(&fs, false, None, false, fastest);
            (tier, writes)
        };
        // Other work delays most of the writes.
        assert_eq!(
            tier(&[9_000, 7_000, 12_000, 400, 8_000]),
            (StorageTier::Nvme, 8)
        );
        assert_eq!(tier(&[9_000, 1_500, 12_000, 7_000]), (StorageTier::Ssd, 8));
        // Each write is slow. The start doesn't wait for all of them.
        assert_eq!(tier(&[6_000]), (StorageTier::SdOrNetwork, 8));
        assert_eq!(tier(&[60_000]), (StorageTier::SdOrNetwork, 3));
        assert_eq!(fastest_write_us(|_| None), None);
    }

    #[test]
    fn linux_magic_classification_sets_expected_capabilities() {
        let ext4 = FsProfile::from_linux_magic(0xEF53, 4096);
        assert_eq!(ext4.kind, FsKind::Ext4);
        assert!(ext4.is_local && ext4.fua_write_through_safe && !ext4.is_cow);
        assert!(ext4.diagnostic_warnings().is_empty());

        let xfs = FsProfile::from_linux_magic(0x5846_5342, 4096);
        assert_eq!(xfs.kind, FsKind::Xfs);
        assert!(xfs.fua_write_through_safe && xfs.supports_fallocate);

        let btrfs = FsProfile::from_linux_magic(0x9123_683E, 4096);
        assert_eq!(btrfs.kind, FsKind::Btrfs);
        assert!(btrfs.is_cow && !btrfs.fua_write_through_safe);
        assert!(!btrfs.diagnostic_warnings().is_empty());

        let zfs = FsProfile::from_linux_magic(0x2FC1_2FC1, 16384);
        assert_eq!(zfs.kind, FsKind::Zfs);
        assert!(zfs.is_cow && !zfs.fua_write_through_safe);
        assert_eq!(zfs.physical_sector_bytes, 16384);

        let fat32 = FsProfile::from_linux_magic(0x4D44, 4096);
        assert_eq!(fat32.kind, FsKind::Fat32);
        assert_eq!(fat32.max_file_bytes, Some(FAT32_MAX_FILE_BYTES));
        assert!(!fat32.fua_write_through_safe && !fat32.supports_dir_sync);
        assert_eq!(
            fat32.recommended_wal_prealloc_cap,
            Some(crate::wal_header::PREALLOC_WAL_INITIAL_BYTES)
        );

        let nfs = FsProfile::from_linux_magic(0x6969, 4096);
        assert_eq!(nfs.kind, FsKind::Nfs);
        assert!(!nfs.is_local && !nfs.fua_write_through_safe);
        assert_eq!(nfs.recommended_group_commit_window_ms, Some(2));

        let tmpfs = FsProfile::from_linux_magic(0x0102_1994, 4096);
        assert_eq!(tmpfs.kind, FsKind::Tmpfs);
        assert!(tmpfs.is_volatile && !tmpfs.supports_dir_sync);

        let overlay = FsProfile::from_linux_magic(0x794C_7630, 4096);
        assert_eq!(overlay.kind, FsKind::OverlayFs);
        assert!(overlay.is_overlay && !overlay.fua_write_through_safe);
        assert!(overlay.diagnostic_warnings()[0].contains("overlayfs"));
    }

    #[test]
    fn fs_name_classification_handles_windows_and_macos_mounts() {
        let ntfs = FsProfile::from_fs_name("NTFS", 4096, false);
        assert_eq!(ntfs.kind, FsKind::Ntfs);
        assert!(ntfs.fua_write_through_safe && ntfs.is_local && !ntfs.supports_dir_sync);

        let apfs = FsProfile::from_fs_name("apfs", 4096, false);
        assert_eq!(apfs.kind, FsKind::Apfs);
        assert!(apfs.is_cow && !apfs.fua_write_through_safe);

        let smb = FsProfile::from_fs_name("NTFS", 4096, true);
        assert_eq!(smb.kind, FsKind::Smb);
        assert!(!smb.is_local && !smb.fua_write_through_safe);
        assert_eq!(smb.recommended_group_commit_window_ms, Some(2));
    }

    #[test]
    fn probes_host_temp_directory_and_nonexistent_child() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("nested").join("data.rdb");
        let profile = FsProfile::probe_path(&missing);
        assert!(profile.physical_sector_bytes >= 512);
        #[cfg(windows)]
        assert_ne!(profile.kind, FsKind::Unknown);
        assert!(!profile.summary().is_empty());
    }

    #[test]
    fn storage_tier_classification_handles_nvme_ssd_sd_network_and_tmpfs() {
        let ext4 = FsProfile::from_linux_magic(0xEF53, 4096);
        let tmpfs = FsProfile::from_linux_magic(0x0102_1994, 4096);
        let nfs = FsProfile::from_linux_magic(0x6969, 4096);

        assert_eq!(
            StorageHardwareProbe::classify_tier(&tmpfs, false, None, false, 10),
            StorageTier::Tmpfs
        );
        assert_eq!(
            StorageHardwareProbe::classify_tier(&nfs, true, Some(false), false, 200),
            StorageTier::SdOrNetwork
        );
        assert_eq!(
            StorageHardwareProbe::classify_tier(&ext4, false, Some(false), true, 6_050),
            StorageTier::SdOrNetwork
        );
        assert_eq!(
            StorageHardwareProbe::classify_tier(&ext4, false, Some(true), false, 2_000),
            StorageTier::SdOrNetwork
        );
        assert_eq!(
            StorageHardwareProbe::classify_tier(&ext4, false, Some(true), false, 0),
            StorageTier::SdOrNetwork
        );
        assert_eq!(
            StorageHardwareProbe::classify_tier(&ext4, false, Some(true), false, 177),
            StorageTier::Ssd
        );
        assert_eq!(
            StorageHardwareProbe::classify_tier(&ext4, true, Some(false), false, 450),
            StorageTier::Nvme
        );
        assert_eq!(
            StorageHardwareProbe::classify_tier(&ext4, false, Some(false), false, 1_500),
            StorageTier::Ssd
        );
        assert_eq!(
            StorageHardwareProbe::classify_tier(&ext4, false, Some(false), false, 5_500),
            StorageTier::SdOrNetwork
        );
    }

    #[test]
    fn storage_hardware_probe_measures_temp_dir_and_leaves_no_probe_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let probe = StorageHardwareProbe::probe_path(&dir.path().join("db.rdb"), true);
        assert!(probe.hw_queues >= 1);
        assert!(probe.baseline_fsync_us > 0 || probe.tier == StorageTier::Tmpfs);
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .expect("read_dir")
            .filter_map(Result::ok)
            .collect();
        assert!(
            leftovers.is_empty(),
            "probe must clean up temp files, found: {leftovers:?}"
        );
        // Repeat probe on the exact same directory hits the process-local cache
        // and returns identical latency without creating a new temp file.
        let second = StorageHardwareProbe::probe_path(&dir.path().join("db.rdb"), true);
        assert_eq!(second.baseline_fsync_us, probe.baseline_fsync_us);
        assert_eq!(second.tier, probe.tier);
    }

    #[test]
    fn linux_dev_major_minor_decodes_standard_and_extended_devices() {
        // NVMe partition 259:2 -> (259 << 8) | 2
        assert_eq!(linux_dev_major_minor((259u64 << 8) | 2), (259, 2));
        // Raspberry Pi microSD mmcblk0p2 -> 179:2
        assert_eq!(linux_dev_major_minor((179u64 << 8) | 2), (179, 2));
        // Extended minor (> 255): major 259, minor 300 (0x12c -> low 0x2c, high 0x100 << 12)
        let ext = (259u64 << 8) | 0x2c | (0x100u64 << 12);
        assert_eq!(linux_dev_major_minor(ext), (259, 300));
    }
}
