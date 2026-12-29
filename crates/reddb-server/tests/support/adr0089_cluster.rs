#![allow(dead_code)]

use std::ffi::OsStr;
use std::fs;
use std::io;
use std::net::{Ipv4Addr, TcpListener};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub const LOOPBACK_HOST: &str = "127.0.0.1";

static TEMP_DIR_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodePorts {
    pub http: u16,
    pub grpc: u16,
    pub wire: u16,
}

/// Bind an ephemeral TCP listener on loopback and return the assigned port.
pub fn bind_free_port() -> io::Result<u16> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    Ok(listener.local_addr()?.port())
}

/// Reserve `count` pairwise-distinct ephemeral loopback TCP ports.
///
/// All listeners remain bound until the full batch is allocated so the OS
/// cannot assign the same port twice within one reservation call.
pub fn reserve_ports(count: usize) -> io::Result<Vec<u16>> {
    let mut listeners = Vec::with_capacity(count);
    let mut ports = Vec::with_capacity(count);
    for _ in 0..count {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let port = listener.local_addr()?.port();
        ports.push(port);
        listeners.push(listener);
    }
    drop(listeners);
    Ok(ports)
}

/// Reserve distinct `(http, grpc, wire)` port triples for `node_count` nodes.
pub fn reserve_node_ports(node_count: usize) -> io::Result<Vec<NodePorts>> {
    let total_port_count = node_count
        .checked_mul(3)
        .expect("invariant: node port count overflow");
    let ports = reserve_ports(total_port_count)?;
    let mut allocated = Vec::with_capacity(node_count);
    for triple in ports.chunks_exact(3) {
        allocated.push(NodePorts {
            http: triple[0],
            grpc: triple[1],
            wire: triple[2],
        });
    }
    Ok(allocated)
}

/// Auto-cleaning unique directory guard created under `std::env::temp_dir()`.
#[derive(Debug)]
pub struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    pub fn new(prefix: &str) -> io::Result<Self> {
        assert!(
            !prefix.is_empty(),
            "invariant: temp directory prefix must not be empty"
        );
        let base = std::env::temp_dir();
        let process_id = std::process::id();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("invariant: system clock must be after UNIX_EPOCH")
            .as_nanos();
        for _ in 0..64 {
            let sequence = TEMP_DIR_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let candidate = base.join(format!(
                "reddb-adr0089-{prefix}-{process_id}-{nanos}-{sequence}"
            ));
            match fs::create_dir(&candidate) {
                Ok(()) => return Ok(Self { path: candidate }),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("failed to create unique temp directory for prefix `{prefix}`"),
        ))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn child_dir(&self, name: &str) -> io::Result<PathBuf> {
        let path = self.path.join(name);
        fs::create_dir_all(&path)?;
        Ok(path)
    }
}

impl Deref for TempDirGuard {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<Path> for TempDirGuard {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<OsStr> for TempDirGuard {
    fn as_ref(&self) -> &OsStr {
        self.path.as_os_str()
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Resolve the `red` server executable for live ADR 0089 cluster tests.
///
/// Resolution order:
/// 1. Runtime `RED_BIN` override (fails explicitly if set to a missing path).
/// 2. Runtime `CARGO_BIN_EXE_red` override (fails explicitly if set to a missing path).
/// 3. Compile-time `option_env!("CARGO_BIN_EXE_red")` when built in the root crate.
/// 4. Sibling binary beside the running test executable under `target/<profile>/`.
/// 5. `CARGO_TARGET_DIR` or workspace `target/{debug,release}/red[.exe]`.
pub fn locate_red_binary() -> Result<PathBuf, String> {
    if let Some(explicit) = std::env::var_os("RED_BIN") {
        return require_binary_file(PathBuf::from(explicit), "RED_BIN");
    }
    if let Some(explicit) = std::env::var_os("CARGO_BIN_EXE_red") {
        return require_binary_file(PathBuf::from(explicit), "CARGO_BIN_EXE_red");
    }
    if let Some(compiled) = option_env!("CARGO_BIN_EXE_red") {
        let path = PathBuf::from(compiled);
        if path.is_file() {
            return Ok(path);
        }
    }

    let binary_name = format!("red{}", std::env::consts::EXE_SUFFIX);
    let mut candidates = Vec::new();
    if let Some(profile_dir) = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().and_then(Path::parent).map(Path::to_path_buf))
    {
        candidates.push(profile_dir.join(&binary_name));
    }
    if let Some(target_dir) = std::env::var_os("CARGO_TARGET_DIR") {
        let target_root = PathBuf::from(target_dir);
        candidates.push(target_root.join("debug").join(&binary_name));
        candidates.push(target_root.join("release").join(&binary_name));
    }
    if let Some(manifest_dir) = option_env!("CARGO_MANIFEST_DIR") {
        let manifest_path = Path::new(manifest_dir);
        if let Some(workspace_root) = manifest_path.parent().and_then(Path::parent) {
            candidates.push(
                workspace_root
                    .join("target")
                    .join("debug")
                    .join(&binary_name),
            );
            candidates.push(
                workspace_root
                    .join("target")
                    .join("release")
                    .join(&binary_name),
            );
        }
        candidates.push(
            manifest_path
                .join("target")
                .join("debug")
                .join(&binary_name),
        );
        candidates.push(
            manifest_path
                .join("target")
                .join("release")
                .join(&binary_name),
        );
    }

    for candidate in &candidates {
        if candidate.is_file() {
            return Ok(candidate.clone());
        }
    }

    let searched = candidates
        .iter()
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>()
        .join(", ");
    Err(format!(
        "unable to locate `red` binary (searched: {searched}); \
         run `cargo build --locked --bin red` or set RED_BIN"
    ))
}

/// Convenience wrapper over [`locate_red_binary`] for tests that require `red` to exist.
pub fn red_binary_path() -> PathBuf {
    locate_red_binary().expect("invariant: red binary must be built or provided via RED_BIN")
}

fn require_binary_file(path: PathBuf, env_var: &str) -> Result<PathBuf, String> {
    if path.is_file() {
        Ok(path)
    } else {
        Err(format!(
            "{env_var} points to missing binary `{}`",
            path.display()
        ))
    }
}
