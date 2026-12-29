use reddb_file::read_stream::{
    coalesce_page_runs, ContiguousRun, ReadStreamConfig, ReadStreamExecutor,
};

#[cfg(target_os = "linux")]
use std::os::unix::io::AsRawFd;

#[derive(Debug)]
pub enum PrefetchError {
    SyscallFailed(std::io::Error),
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
