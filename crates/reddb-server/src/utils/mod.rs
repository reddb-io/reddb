pub(crate) mod cgroup_memory;
pub mod env_secret;
pub mod file_mode;
pub mod hex;
pub mod json;
pub mod time;

pub use env_secret::{conflicting_secret_env, env_with_file_fallback};
pub use hex::{to_hex, to_hex_prefix};
pub use time::{now_unix_millis, now_unix_nanos, now_unix_secs};

#[cfg(not(target_os = "wasi"))]
pub(crate) use std::{env::temp_dir, process::id as temp_namespace};

#[cfg(target_os = "wasi")]
pub(crate) fn temp_dir() -> std::path::PathBuf {
    std::env::var_os("TMPDIR").map_or_else(|| "/tmp".into(), Into::into)
}

#[cfg(target_os = "wasi")]
pub(crate) fn temp_namespace() -> crate::crypto::Uuid {
    static INSTANCE: std::sync::OnceLock<crate::crypto::Uuid> = std::sync::OnceLock::new();
    *INSTANCE.get_or_init(crate::crypto::Uuid::new_v4)
}
