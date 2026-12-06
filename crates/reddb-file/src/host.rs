//! Host-scoped identity and temporary paths for embedded files and diagnostics.

#[cfg(not(target_os = "wasi"))]
pub use std::{env::temp_dir, process::id as instance_id};

#[cfg(target_os = "wasi")]
pub fn temp_dir() -> std::path::PathBuf {
    std::env::var_os("TMPDIR").map_or_else(|| "/tmp".into(), Into::into)
}

/// WASI has isolated instances and no process ID. Keep one identifier for
/// the lifetime of this instance, including across all of its database calls.
#[cfg(target_os = "wasi")]
pub fn instance_id() -> u32 {
    static ID: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *ID.get_or_init(|| {
        let mut bytes = [0; 4];
        getrandom::fill(&mut bytes).expect("WASI random_get must be available");
        u32::from_ne_bytes(bytes).max(1)
    })
}
