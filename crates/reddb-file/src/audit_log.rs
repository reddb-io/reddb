//! Audit-log file lifecycle helpers.
//!
//! The server owns audit schema, emission policy, and fallback logging. This
//! module owns the rotated audit-log artifact lifecycle.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditLogRotation {
    pub plain_path: PathBuf,
    pub compressed_path: Option<PathBuf>,
    pub compression_error: Option<String>,
}

pub fn rotate_audit_log(active: &Path, timestamp_nanos: u128) -> io::Result<AuditLogRotation> {
    let plain = crate::layout::audit_log_rotated_plain_path(active, timestamp_nanos);
    fs::rename(active, &plain)?;
    let raw = fs::read(&plain)?;
    let compressed = match zstd::bulk::compress(&raw, 3) {
        Ok(compressed) => compressed,
        Err(err) => {
            return Ok(AuditLogRotation {
                plain_path: plain,
                compressed_path: None,
                compression_error: Some(err.to_string()),
            });
        }
    };

    let zst = crate::layout::audit_log_rotated_compressed_path(active, timestamp_nanos);
    {
        let mut out = fs::File::create(&zst)?;
        out.write_all(&compressed)?;
        out.sync_data()?;
    }
    let _ = fs::remove_file(&plain);
    Ok(AuditLogRotation {
        plain_path: plain,
        compressed_path: Some(zst),
        compression_error: None,
    })
}

/// Remove the oldest rotated archives of `active` so at most `keep` remain.
/// Returns how many were removed. Archives are ordered by the rotation
/// timestamp in their name, not by file time.
pub fn prune_audit_log_archives(active: &Path, keep: usize) -> io::Result<usize> {
    let Some(dir) = active.parent().filter(|dir| !dir.as_os_str().is_empty()) else {
        return Ok(0);
    };
    let mut archives = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(stamp) = crate::layout::parse_audit_log_rotated_timestamp(active, name) {
            archives.push((stamp, entry.path()));
        }
    }
    archives.sort();
    let excess = archives.len().saturating_sub(keep);
    for (_, path) in &archives[..excess] {
        fs::remove_file(path)?;
    }
    Ok(excess)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotate_audit_log_compresses_and_removes_plaintext() {
        let dir = std::env::temp_dir();
        let active = dir.join(format!(
            "reddb-audit-rotate-{}-{}.log",
            std::process::id(),
            42
        ));
        let _ = fs::remove_file(&active);
        let _ = fs::remove_file(crate::layout::audit_log_rotated_plain_path(&active, 7));
        let _ = fs::remove_file(crate::layout::audit_log_rotated_compressed_path(&active, 7));

        fs::write(&active, b"{\"event\":1}\n").expect("write active");
        let rotated = rotate_audit_log(&active, 7).expect("rotate");
        assert!(!active.exists());
        assert!(!rotated.plain_path.exists());
        let compressed = rotated.compressed_path.expect("compressed path");
        let bytes = fs::read(&compressed).expect("read compressed");
        let plain = zstd::bulk::decompress(&bytes, 1024).expect("decompress");
        assert_eq!(plain, b"{\"event\":1}\n");

        let _ = fs::remove_file(compressed);
    }

    #[test]
    fn prune_audit_log_archives_keeps_the_newest() {
        let dir = tempfile::tempdir().expect("fixture");
        let active = dir.path().join("audit.log");
        fs::write(&active, b"live\n").expect("active");
        for stamp in [30u128, 4, 200, 1000] {
            fs::write(
                crate::layout::audit_log_rotated_compressed_path(&active, stamp),
                b"z",
            )
            .expect("archive");
        }
        // A rotation whose compression failed leaves a plaintext archive.
        fs::write(
            crate::layout::audit_log_rotated_plain_path(&active, 7),
            b"p",
        )
        .expect("plain");
        fs::write(dir.path().join("audit.log.notes"), b"other").expect("unrelated");

        assert_eq!(prune_audit_log_archives(&active, 2).expect("prune"), 3);
        let mut left: Vec<_> = fs::read_dir(dir.path())
            .expect("list")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .into_string()
                    .expect("utf8")
            })
            .collect();
        left.sort();
        assert_eq!(
            left,
            [
                "audit.log",
                "audit.log.1000.zst",
                "audit.log.200.zst",
                "audit.log.notes"
            ]
        );
    }
}
