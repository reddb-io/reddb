//! Pure-Rust, zero-dependency Linux `io_uring` WAL write+fsync accelerator.
//!
//! Uses direct `libc::syscall` (`SYS_io_uring_setup = 425`, `SYS_io_uring_enter = 426`)
//! and `libc::mmap` against Linux's frozen UAPI ring layout (`x86_64` and `aarch64`)
//! so `reddb-file` gains single-syscall linked `IORING_OP_WRITE | IOSQE_IO_LINK` +
//! `IORING_OP_FSYNC` durability without pulling in external crates or C toolchains.
//!
//! Safety and portability guarantees:
//! - On non-Linux targets (Windows, macOS, WASI, ESP32 `nano`), compiles to a
//!   zero-sized stub whose [`IoUringWalHandle::try_probe`] returns `None`.
//! - On Linux, probes both `io_uring_setup` and a no-op `io_uring_enter` at open
//!   time; any `ENOSYS`, `EPERM` (e.g. Docker default seccomp), or `ENOMEM`
//!   returns `None` so callers fall back silently to standard `pwrite` + `fdatasync`.
//! - Can be explicitly disabled with `REDDB_WAL_IO_URING=0|false|off`.

use std::io;

/// Durability barrier paired with an `io_uring` positional write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoUringSyncMode {
    /// No follow-up `IORING_OP_FSYNC` SQE (e.g. preallocated `O_DSYNC`
    /// write-through WAL or volatile `tmpfs`).
    None,
    /// Link `IORING_OP_WRITE | IOSQE_IO_LINK` with
    /// `IORING_OP_FSYNC(IORING_FSYNC_DATASYNC)` in one `io_uring_enter` syscall.
    DataSync,
    /// Link `IORING_OP_WRITE | IOSQE_IO_LINK` with `IORING_OP_FSYNC(0)` (full
    /// metadata + data `fsync`) in one `io_uring_enter` syscall.
    FullSync,
}

/// Outcome of a single [`IoUringWalHandle::write_and_sync`] call.
#[derive(Debug)]
pub enum IoUringWriteError {
    /// The kernel rejected the `io_uring` operation before mutating the file
    /// (e.g. `ENOSYS`, `EPERM`, or an older <5.6 kernel lacking `IORING_OP_WRITE`).
    /// Callers may disable `io_uring` and retry via standard `VfsFile` I/O.
    Unsupported(io::Error),
    /// A real I/O failure occurred during or after submission; callers must
    /// treat the WAL tail as uncertain and fence the writer.
    Io(io::Error),
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod linux_impl {
    use super::{IoUringSyncMode, IoUringWriteError};
    use std::io;
    use std::mem::size_of;
    use std::os::unix::io::RawFd;
    use std::ptr;
    use std::sync::atomic::{AtomicU32, Ordering};

    // Frozen Linux UAPI syscall numbers (identical on x86_64 and aarch64).
    const SYS_IO_URING_SETUP: libc::c_long = 425;
    const SYS_IO_URING_ENTER: libc::c_long = 426;

    // Ring mmap offsets (`include/uapi/linux/io_uring.h`).
    const IORING_OFF_SQ_RING: libc::off_t = 0;
    const IORING_OFF_CQ_RING: libc::off_t = 0x8000_0000;
    const IORING_OFF_SQES: libc::off_t = 0x1000_0000;

    // Features / enter / SQE / fsync flags.
    const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
    const IORING_ENTER_GETEVENTS: u32 = 1 << 0;
    const IOSQE_IO_LINK: u8 = 1 << 2;
    const IORING_FSYNC_DATASYNC: u32 = 1 << 0;

    // Opcodes (`enum io_uring_op`).
    const IORING_OP_NOP: u8 = 0;
    const IORING_OP_FSYNC: u8 = 3;
    const IORING_OP_WRITE: u8 = 23;

    // Tag bits in `user_data` to pair CQEs cleanly.
    const TAG_WRITE: u64 = 1;
    const TAG_FSYNC: u64 = 2;
    const TAG_NOP: u64 = 3;

    // Cap each single `IORING_OP_WRITE` SQE at 1 GiB (`len` is `u32`).
    const MAX_SQE_WRITE_LEN: usize = 1024 * 1024 * 1024;

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    pub(super) struct IoSqringOffsets {
        head: u32,
        tail: u32,
        ring_mask: u32,
        ring_entries: u32,
        flags: u32,
        dropped: u32,
        array: u32,
        resv1: u32,
        user_addr: u64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    pub(super) struct IoCqringOffsets {
        head: u32,
        tail: u32,
        ring_mask: u32,
        ring_entries: u32,
        overflow: u32,
        cqes: u32,
        flags: u32,
        resv1: u32,
        user_addr: u64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    pub(super) struct IoUringParams {
        sq_entries: u32,
        cq_entries: u32,
        flags: u32,
        sq_thread_cpu: u32,
        sq_thread_idle: u32,
        features: u32,
        wq_fd: u32,
        resv: [u32; 3],
        sq_off: IoSqringOffsets,
        cq_off: IoCqringOffsets,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    pub(super) struct IoUringSqe {
        opcode: u8,
        flags: u8,
        ioprio: u16,
        fd: i32,
        off: u64,
        addr: u64,
        len: u32,
        op_flags: u32,
        user_data: u64,
        buf_index: u16,
        personality: u16,
        splice_fd_in: i32,
        pad2: [u64; 2],
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    pub(super) struct IoUringCqe {
        user_data: u64,
        res: i32,
        flags: u32,
    }

    /// Exclusive per-`WalWriter` Linux `io_uring` ring handle.
    ///
    /// Owns the ring fd and its three `mmap` regions; all operations require
    /// `&mut self`, making `Send` (but not `Sync`) sound.
    pub struct IoUringWalHandle {
        ring_fd: RawFd,
        sq_ring_ptr: *mut u8,
        sq_ring_size: usize,
        cq_ring_ptr: *mut u8,
        cq_ring_size: usize,
        single_mmap: bool,
        sqes_ptr: *mut IoUringSqe,
        sqes_size: usize,
        sq_head_off: usize,
        sq_tail_off: usize,
        sq_mask: u32,
        sq_array_off: usize,
        cq_head_off: usize,
        cq_tail_off: usize,
        cq_mask: u32,
        cq_cqes_off: usize,
    }

    // SAFETY: `IoUringWalHandle` has unique ownership of the kernel ring fd
    // and its `mmap` regions and exposes only `&mut self` methods.
    unsafe impl Send for IoUringWalHandle {}

    impl Drop for IoUringWalHandle {
        fn drop(&mut self) {
            unsafe {
                if !self.sqes_ptr.is_null() && self.sqes_size > 0 {
                    libc::munmap(self.sqes_ptr.cast(), self.sqes_size);
                }
                if !self.single_mmap && !self.cq_ring_ptr.is_null() && self.cq_ring_size > 0 {
                    libc::munmap(self.cq_ring_ptr.cast(), self.cq_ring_size);
                }
                if !self.sq_ring_ptr.is_null() && self.sq_ring_size > 0 {
                    libc::munmap(self.sq_ring_ptr.cast(), self.sq_ring_size);
                }
                if self.ring_fd >= 0 {
                    libc::close(self.ring_fd);
                }
            }
        }
    }

    impl IoUringWalHandle {
        fn env_disabled() -> bool {
            matches!(
                std::env::var("REDDB_WAL_IO_URING")
                    .ok()
                    .as_deref()
                    .map(str::trim),
                Some("0") | Some("false") | Some("FALSE") | Some("off") | Some("OFF")
            )
        }

        /// Probe kernel support and initialize a compact 8-slot `io_uring`
        /// ring dedicated to WAL writes.
        ///
        /// Returns `None` cleanly if disabled via `REDDB_WAL_IO_URING=0` or if
        /// the kernel / container seccomp policy rejects `io_uring_setup` or
        /// `io_uring_enter`.
        pub fn try_probe() -> Option<Self> {
            if Self::env_disabled() {
                return None;
            }
            let mut params = IoUringParams::default();
            // SAFETY: `params` is a zero-initialized `IoUringParams` with exact
            // kernel UAPI layout; kernel fills ring sizes and offsets on success.
            let fd = unsafe {
                libc::syscall(
                    SYS_IO_URING_SETUP,
                    8u32 as libc::c_uint,
                    &mut params as *mut IoUringParams,
                )
            };
            if fd < 0 {
                return None;
            }
            let ring_fd = fd as RawFd;
            if params.sq_entries < 4 || params.cq_entries < 4 {
                unsafe {
                    libc::close(ring_fd);
                }
                return None;
            }

            let sq_ring_size = (params.sq_off.array as usize)
                .checked_add((params.sq_entries as usize).checked_mul(size_of::<u32>())?)?;
            let cq_ring_size = (params.cq_off.cqes as usize)
                .checked_add((params.cq_entries as usize).checked_mul(size_of::<IoUringCqe>())?)?;
            let single_mmap = (params.features & IORING_FEAT_SINGLE_MMAP) != 0;
            let map_sq_size = if single_mmap {
                sq_ring_size.max(cq_ring_size)
            } else {
                sq_ring_size
            };

            let sq_ring_raw = unsafe {
                libc::mmap(
                    ptr::null_mut(),
                    map_sq_size,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_POPULATE,
                    ring_fd,
                    IORING_OFF_SQ_RING,
                )
            };
            if sq_ring_raw == libc::MAP_FAILED {
                unsafe {
                    libc::close(ring_fd);
                }
                return None;
            }
            let sq_ring_ptr = sq_ring_raw.cast::<u8>();

            let cq_ring_ptr = if single_mmap {
                sq_ring_ptr
            } else {
                let raw = unsafe {
                    libc::mmap(
                        ptr::null_mut(),
                        cq_ring_size,
                        libc::PROT_READ | libc::PROT_WRITE,
                        libc::MAP_SHARED | libc::MAP_POPULATE,
                        ring_fd,
                        IORING_OFF_CQ_RING,
                    )
                };
                if raw == libc::MAP_FAILED {
                    unsafe {
                        libc::munmap(sq_ring_ptr.cast(), map_sq_size);
                        libc::close(ring_fd);
                    }
                    return None;
                }
                raw.cast::<u8>()
            };

            let sqes_size = (params.sq_entries as usize).checked_mul(size_of::<IoUringSqe>())?;
            let sqes_raw = unsafe {
                libc::mmap(
                    ptr::null_mut(),
                    sqes_size,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_POPULATE,
                    ring_fd,
                    IORING_OFF_SQES,
                )
            };
            if sqes_raw == libc::MAP_FAILED {
                unsafe {
                    if !single_mmap {
                        libc::munmap(cq_ring_ptr.cast(), cq_ring_size);
                    }
                    libc::munmap(sq_ring_ptr.cast(), map_sq_size);
                    libc::close(ring_fd);
                }
                return None;
            }

            // SAFETY: offsets returned by kernel lie within the mapped rings.
            let sq_mask = unsafe {
                ptr::read_volatile(
                    sq_ring_ptr
                        .add(params.sq_off.ring_mask as usize)
                        .cast::<u32>(),
                )
            };
            let cq_mask = unsafe {
                ptr::read_volatile(
                    cq_ring_ptr
                        .add(params.cq_off.ring_mask as usize)
                        .cast::<u32>(),
                )
            };

            let mut handle = Self {
                ring_fd,
                sq_ring_ptr,
                sq_ring_size: map_sq_size,
                cq_ring_ptr,
                cq_ring_size: if single_mmap { 0 } else { cq_ring_size },
                single_mmap,
                sqes_ptr: sqes_raw.cast::<IoUringSqe>(),
                sqes_size,
                sq_head_off: params.sq_off.head as usize,
                sq_tail_off: params.sq_off.tail as usize,
                sq_mask,
                sq_array_off: params.sq_off.array as usize,
                cq_head_off: params.cq_off.head as usize,
                cq_tail_off: params.cq_off.tail as usize,
                cq_mask,
                cq_cqes_off: params.cq_off.cqes as usize,
            };

            // Verify `io_uring_enter` itself is allowed by seccomp via a NOP.
            if handle.probe_nop().is_err() {
                return None;
            }
            Some(handle)
        }

        #[inline]
        fn sq_head(&self) -> &AtomicU32 {
            // SAFETY: valid 4-byte aligned offset inside kernel-mapped SQ ring.
            unsafe { AtomicU32::from_ptr(self.sq_ring_ptr.add(self.sq_head_off).cast()) }
        }

        #[inline]
        fn sq_tail(&self) -> &AtomicU32 {
            // SAFETY: valid 4-byte aligned offset inside kernel-mapped SQ ring.
            unsafe { AtomicU32::from_ptr(self.sq_ring_ptr.add(self.sq_tail_off).cast()) }
        }

        #[inline]
        fn cq_head(&self) -> &AtomicU32 {
            // SAFETY: valid 4-byte aligned offset inside kernel-mapped CQ ring.
            unsafe { AtomicU32::from_ptr(self.cq_ring_ptr.add(self.cq_head_off).cast()) }
        }

        #[inline]
        fn cq_tail(&self) -> &AtomicU32 {
            // SAFETY: valid 4-byte aligned offset inside kernel-mapped CQ ring.
            unsafe { AtomicU32::from_ptr(self.cq_ring_ptr.add(self.cq_tail_off).cast()) }
        }

        fn push_sqes(&mut self, sqes: &[IoUringSqe]) -> u32 {
            let mut tail = self.sq_tail().load(Ordering::Relaxed);
            let sq_array = unsafe { self.sq_ring_ptr.add(self.sq_array_off).cast::<u32>() };
            for sqe in sqes {
                let slot = (tail & self.sq_mask) as usize;
                unsafe {
                    ptr::write(self.sqes_ptr.add(slot), *sqe);
                    ptr::write(sq_array.add(slot), slot as u32);
                }
                tail = tail.wrapping_add(1);
            }
            // Publish SQEs before advancing SQ tail for kernel visibility.
            self.sq_tail().store(tail, Ordering::Release);
            sqes.len() as u32
        }

        fn pop_cqe(&mut self) -> Option<IoUringCqe> {
            let head = self.cq_head().load(Ordering::Relaxed);
            let tail = self.cq_tail().load(Ordering::Acquire);
            if head == tail {
                return None;
            }
            let slot = (head & self.cq_mask) as usize;
            let cqes_base = unsafe { self.cq_ring_ptr.add(self.cq_cqes_off).cast::<IoUringCqe>() };
            let cqe = unsafe { ptr::read(cqes_base.add(slot)) };
            self.cq_head()
                .store(head.wrapping_add(1), Ordering::Release);
            Some(cqe)
        }

        fn submit_and_collect(
            &mut self,
            sqes: &[IoUringSqe],
            out: &mut [IoUringCqe],
        ) -> io::Result<()> {
            debug_assert_eq!(sqes.len(), out.len());
            let total = self.push_sqes(sqes) as usize;
            let mut collected = 0usize;
            while collected < total {
                let pending_sq = self
                    .sq_tail()
                    .load(Ordering::Relaxed)
                    .wrapping_sub(self.sq_head().load(Ordering::Acquire));
                let need = (total - collected) as u32;
                // SAFETY: `ring_fd` is valid; null sigset with size 0 is standard UAPI.
                let rc = unsafe {
                    libc::syscall(
                        SYS_IO_URING_ENTER,
                        self.ring_fd as libc::c_uint,
                        pending_sq as libc::c_uint,
                        need as libc::c_uint,
                        IORING_ENTER_GETEVENTS as libc::c_uint,
                        ptr::null::<libc::c_void>(),
                        0usize,
                    )
                };
                if rc < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        while collected < total {
                            let Some(cqe) = self.pop_cqe() else {
                                break;
                            };
                            out[collected] = cqe;
                            collected += 1;
                        }
                        continue;
                    }
                    return Err(err);
                }
                while collected < total {
                    let Some(cqe) = self.pop_cqe() else {
                        break;
                    };
                    out[collected] = cqe;
                    collected += 1;
                }
            }
            Ok(())
        }

        fn probe_nop(&mut self) -> io::Result<()> {
            let nop = IoUringSqe {
                opcode: IORING_OP_NOP,
                user_data: TAG_NOP,
                ..Default::default()
            };
            let mut cqes = [IoUringCqe::default(); 1];
            self.submit_and_collect(&[nop], &mut cqes)?;
            if cqes[0].res < 0 {
                return Err(io::Error::from_raw_os_error(-cqes[0].res));
            }
            Ok(())
        }

        /// Write `data` at `offset` on `fd` and optionally issue a linked
        /// `IORING_OP_FSYNC` barrier in a single `io_uring_enter` syscall.
        pub fn write_and_sync(
            &mut self,
            fd: RawFd,
            mut offset: u64,
            data: &[u8],
            sync_mode: IoUringSyncMode,
        ) -> Result<(), IoUringWriteError> {
            let mut remaining = data;
            let mut any_bytes_written = false;

            while !remaining.is_empty() {
                let chunk_len = remaining.len().min(MAX_SQE_WRITE_LEN);
                let is_last_chunk = chunk_len == remaining.len();
                let link_fsync = is_last_chunk && !matches!(sync_mode, IoUringSyncMode::None);

                let write_sqe = IoUringSqe {
                    opcode: IORING_OP_WRITE,
                    flags: if link_fsync { IOSQE_IO_LINK } else { 0 },
                    fd,
                    off: offset,
                    addr: remaining.as_ptr() as u64,
                    len: chunk_len as u32,
                    user_data: TAG_WRITE,
                    ..Default::default()
                };

                if link_fsync {
                    let fsync_sqe = IoUringSqe {
                        opcode: IORING_OP_FSYNC,
                        fd,
                        op_flags: match sync_mode {
                            IoUringSyncMode::DataSync => IORING_FSYNC_DATASYNC,
                            IoUringSyncMode::FullSync | IoUringSyncMode::None => 0,
                        },
                        user_data: TAG_FSYNC,
                        ..Default::default()
                    };
                    let mut cqes = [IoUringCqe::default(); 2];
                    if let Err(err) = self.submit_and_collect(&[write_sqe, fsync_sqe], &mut cqes) {
                        return Err(classify_err(err, any_bytes_written));
                    }
                    let (write_res, fsync_res) = if cqes[0].user_data == TAG_WRITE {
                        (cqes[0].res, cqes[1].res)
                    } else {
                        (cqes[1].res, cqes[0].res)
                    };
                    if write_res < 0 {
                        let errno = -write_res;
                        if errno == libc::EINTR {
                            continue;
                        }
                        return Err(classify_err(
                            io::Error::from_raw_os_error(errno),
                            any_bytes_written,
                        ));
                    }
                    let written = write_res as usize;
                    if written == 0 {
                        return Err(IoUringWriteError::Io(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "io_uring WAL write returned 0 bytes",
                        )));
                    }
                    any_bytes_written = true;
                    offset = offset.saturating_add(written as u64);
                    remaining = &remaining[written..];
                    if !remaining.is_empty() {
                        // Short write cancels linked fsync (`-ECANCELED`); loop to finish tail + sync.
                        continue;
                    }
                    if fsync_res < 0 {
                        let errno = -fsync_res;
                        if errno == libc::EINTR {
                            // Data is written; execute standalone fsync SQE.
                            return self.submit_standalone_fsync(fd, sync_mode);
                        }
                        return Err(IoUringWriteError::Io(io::Error::from_raw_os_error(errno)));
                    }
                    return Ok(());
                } else {
                    let mut cqes = [IoUringCqe::default(); 1];
                    if let Err(err) = self.submit_and_collect(&[write_sqe], &mut cqes) {
                        return Err(classify_err(err, any_bytes_written));
                    }
                    let write_res = cqes[0].res;
                    if write_res < 0 {
                        let errno = -write_res;
                        if errno == libc::EINTR {
                            continue;
                        }
                        return Err(classify_err(
                            io::Error::from_raw_os_error(errno),
                            any_bytes_written,
                        ));
                    }
                    let written = write_res as usize;
                    if written == 0 {
                        return Err(IoUringWriteError::Io(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "io_uring WAL write returned 0 bytes",
                        )));
                    }
                    any_bytes_written = true;
                    offset = offset.saturating_add(written as u64);
                    remaining = &remaining[written..];
                }
            }

            Ok(())
        }

        fn submit_standalone_fsync(
            &mut self,
            fd: RawFd,
            sync_mode: IoUringSyncMode,
        ) -> Result<(), IoUringWriteError> {
            let fsync_sqe = IoUringSqe {
                opcode: IORING_OP_FSYNC,
                fd,
                op_flags: match sync_mode {
                    IoUringSyncMode::DataSync => IORING_FSYNC_DATASYNC,
                    IoUringSyncMode::FullSync | IoUringSyncMode::None => 0,
                },
                user_data: TAG_FSYNC,
                ..Default::default()
            };
            loop {
                let mut cqes = [IoUringCqe::default(); 1];
                if let Err(err) = self.submit_and_collect(&[fsync_sqe], &mut cqes) {
                    return Err(IoUringWriteError::Io(err));
                }
                if cqes[0].res < 0 {
                    let errno = -cqes[0].res;
                    if errno == libc::EINTR {
                        continue;
                    }
                    return Err(IoUringWriteError::Io(io::Error::from_raw_os_error(errno)));
                }
                return Ok(());
            }
        }
    }

    fn classify_err(err: io::Error, any_bytes_written: bool) -> IoUringWriteError {
        if !any_bytes_written
            && matches!(
                err.raw_os_error(),
                Some(libc::ENOSYS)
                    | Some(libc::EPERM)
                    | Some(libc::EINVAL)
                    | Some(libc::EOPNOTSUPP)
            )
        {
            IoUringWriteError::Unsupported(err)
        } else {
            IoUringWriteError::Io(err)
        }
    }

    #[cfg(test)]
    pub(super) fn abi_struct_sizes() -> (usize, usize, usize, usize, usize) {
        (
            size_of::<IoSqringOffsets>(),
            size_of::<IoCqringOffsets>(),
            size_of::<IoUringParams>(),
            size_of::<IoUringSqe>(),
            size_of::<IoUringCqe>(),
        )
    }
}

#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
mod stub_impl {
    use super::{IoUringSyncMode, IoUringWriteError};
    use std::io;

    /// Non-Linux / unsupported-arch stub so callers share one type without `#[cfg]` noise.
    pub struct IoUringWalHandle;

    impl IoUringWalHandle {
        /// Always returns `None` outside Linux `x86_64` / `aarch64`.
        pub fn try_probe() -> Option<Self> {
            None
        }

        /// Unreachable because [`Self::try_probe`] always returns `None` on this target.
        pub fn write_and_sync(
            &mut self,
            _fd: i32,
            _offset: u64,
            _data: &[u8],
            _sync_mode: IoUringSyncMode,
        ) -> Result<(), IoUringWriteError> {
            Err(IoUringWriteError::Unsupported(io::Error::new(
                io::ErrorKind::Unsupported,
                "io_uring is only available on Linux x86_64/aarch64",
            )))
        }
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub use linux_impl::IoUringWalHandle;
#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
pub use stub_impl::IoUringWalHandle;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_never_panics_and_respects_platform() {
        let probed = IoUringWalHandle::try_probe();
        #[cfg(not(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )))]
        assert!(probed.is_none());
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        {
            assert_eq!(linux_impl::abi_struct_sizes(), (40, 40, 120, 64, 16));
            // On Linux hosts where io_uring is allowed (not blocked by seccomp),
            // verify an end-to-end linked WRITE + FSYNC roundtrip against a temp file.
            if let Some(mut ring) = probed {
                use std::io::Read;
                use std::os::unix::io::AsRawFd;
                let path = std::env::temp_dir().join(format!(
                    "reddb_io_uring_wal_test_{}.tmp",
                    std::process::id()
                ));
                let _ = std::fs::remove_file(&path);
                let mut file = std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .read(true)
                    .write(true)
                    .open(&path)
                    .expect("open temp file");
                let payload = b"reddb-io-uring-linked-wal-frame-0123456789";
                ring.write_and_sync(file.as_raw_fd(), 0, payload, IoUringSyncMode::FullSync)
                    .expect("linked full sync");
                ring.write_and_sync(
                    file.as_raw_fd(),
                    payload.len() as u64,
                    b"-tail",
                    IoUringSyncMode::DataSync,
                )
                .expect("linked data sync");
                let mut read_back = Vec::new();
                file.read_to_end(&mut read_back).expect("read back");
                let _ = std::fs::remove_file(&path);
                assert_eq!(&read_back[..payload.len()], payload);
                assert_eq!(&read_back[payload.len()..], b"-tail");
            }
        }
    }
}
