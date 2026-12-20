//! Cold-scan page prefetch and coalesced batched read adapter (Wave 6A).
//!
//! Bridges `storage::engine::pager` to `reddb_file::read_stream`'s PG 19-style
//! split `readahead_distance` / `combine_distance` planner and zero-dependency
//! Linux `io_uring` / `preadv` / `posix_fadvise` / macOS `F_RDADVISE` executor.

use reddb_file::read_stream::{
    coalesce_page_runs, ContiguousRun, ReadStreamConfig, ReadStreamExecutor,
};

#[cfg(target_os = "linux")]
use std::os::unix::io::AsRawFd;

/// Errors raised by the prefetch path. Most are silent — a
/// failed prefetch is a perf miss, not a correctness bug, so
/// callers should log and continue.
#[derive(Debug)]
pub enum PrefetchError {
    /// Underlying OS prefetch syscall (`io_uring` / `posix_fadvise` / `F_RDADVISE`)
    /// returned an error.
    SyscallFailed(std::io::Error),
    /// Platform doesn't support read-ahead hints; the call
    /// becomes a no-op but we surface the unsupported state
    /// for diagnostics.
    Unsupported,
}

impl std::fmt::Display for PrefetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SyscallFailed(e) => write!(f, "prefetch syscall failed: {e}"),
            Self::Unsupported => write!(f, "prefetch unsupported on this platform"),
        }
    }
}

impl std::error::Error for PrefetchError {}

/// Tell the OS to start fetching the byte range
/// `[offset, offset + length)` of `file` into the page cache.
///
/// **Linux**: invokes `posix_fadvise(fd, off, len, POSIX_FADV_WILLNEED)`.
/// **macOS**: invokes `fcntl(fd, F_RDADVISE, &radvisory)`.
/// **Windows / WASI**: returns `Err(PrefetchError::Unsupported)`.
pub fn prefetch_range(file: &std::fs::File, offset: u64, length: u64) -> Result<(), PrefetchError> {
    if length == 0 {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    {
        let fd = file.as_raw_fd();
        let ret = unsafe {
            libc::posix_fadvise(
                fd,
                offset as libc::off_t,
                length as libc::off_t,
                libc::POSIX_FADV_WILLNEED,
            )
        };
        if ret == 0 {
            Ok(())
        } else {
            Err(PrefetchError::SyscallFailed(
                std::io::Error::from_raw_os_error(ret),
            ))
        }
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::io::AsRawFd;
        let radvisory = libc::radvisory {
            ra_offset: offset as libc::off_t,
            ra_count: length.min(i32::MAX as u64) as libc::c_int,
        };
        let ret = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_RDADVISE, &radvisory) };
        if ret == 0 {
            Ok(())
        } else {
            Err(PrefetchError::SyscallFailed(std::io::Error::last_os_error()))
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (file, offset, length);
        Err(PrefetchError::Unsupported)
    }
}

/// Prefetch a single page identified by `(file, page_id, page_size)`.
pub fn prefetch_page(
    file: &std::fs::File,
    page_id: u64,
    page_size: u32,
) -> Result<(), PrefetchError> {
    prefetch_range(file, page_id * page_size as u64, page_size as u64)
}

/// Coalesce `runs` and submit asynchronous kernel prefetch via `executor`
/// (`io_uring` `IORING_OP_FADVISE` batch -> `posix_fadvise` / `F_RDADVISE` fallback).
pub fn prefetch_runs_with_executor(
    executor: &mut ReadStreamExecutor,
    file: &std::fs::File,
    runs: &[ContiguousRun],
    page_size: usize,
) -> Result<(), PrefetchError> {
    executor
        .prefetch_runs(file, runs, page_size)
        .map_err(PrefetchError::SyscallFailed)
}

/// Coalesce `page_ids` according to `config.effective_combine_pages()` and read
/// every page in batched `io_uring` / `preadv` / positional-read runs, returning
/// raw page byte buffers in the exact input order of `page_ids`.
pub fn read_pages_coalesced_raw(
    executor: &mut ReadStreamExecutor,
    file: &std::fs::File,
    page_ids: &[u32],
    config: ReadStreamConfig,
) -> std::io::Result<Vec<Vec<u8>>> {
    if page_ids.is_empty() {
        return Ok(Vec::new());
    }
    let pages_u64: Vec<u64> = page_ids.iter().map(|&id| u64::from(id)).collect();
    let runs = coalesce_page_runs(&pages_u64, config.effective_combine_pages());
    let run_buffers = executor.read_runs(file, &runs, config.page_size)?;
    let mut out = Vec::with_capacity(page_ids.len());
    for (run, buf) in runs.iter().zip(run_buffers.iter()) {
        for idx in 0..run.page_count {
            let start = idx * config.page_size;
            let end = start + config.page_size;
            out.push(buf[start..end].to_vec());
        }
    }
    Ok(out)
}
