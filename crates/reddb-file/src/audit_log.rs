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

/// What [`prune_audit_log_archives`] removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditArchivePrune {
    pub removed: Vec<PathBuf>,
    /// `prev_hash` of the oldest kept archive's first event: the hash of the
    /// last removed event, so the remaining chain stays anchored.
    pub last_removed_hash: Option<String>,
}

/// Remove the oldest rotated archives of `active` so at most `keep` remain.
/// Archives are ordered by the rotation timestamp in their name, not by file
/// time. Returns `None` when nothing was removed.
pub fn prune_audit_log_archives(
    active: &Path,
    keep: usize,
) -> io::Result<Option<AuditArchivePrune>> {
    let Some(dir) = active.parent().filter(|dir| !dir.as_os_str().is_empty()) else {
        return Ok(None);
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
    if excess == 0 {
        return Ok(None);
    }
    let mut removed = Vec::with_capacity(excess);
    for (_, path) in archives.drain(..excess) {
        fs::remove_file(&path)?;
        removed.push(path);
    }
    let last_removed_hash = match archives.first() {
        Some((_, oldest_kept)) => first_event_prev_hash(oldest_kept)?,
        None => None,
    };
    Ok(Some(AuditArchivePrune {
        removed,
        last_removed_hash,
    }))
}

fn first_event_prev_hash(archive: &Path) -> io::Result<Option<String>> {
    use std::io::BufRead;
    let file = fs::File::open(archive)?;
    let compressed = archive
        .extension()
        .is_some_and(|ext| ext == crate::layout::AUDIT_LOG_ROTATED_COMPRESSED_EXTENSION);
    let reader: Box<dyn io::Read> = if compressed {
        Box::new(zstd::stream::read::Decoder::new(file)?)
    } else {
        Box::new(file)
    };
    let mut line = String::new();
    io::BufReader::new(reader).read_line(&mut line)?;
    Ok(serde_json::from_str::<serde_json::Value>(line.trim_end())
        .ok()
        .and_then(|event| event.get("prev_hash")?.as_str().map(str::to_owned)))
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
        for stamp in [30u128, 4, 1000] {
            fs::write(
                crate::layout::audit_log_rotated_compressed_path(&active, stamp),
                b"z",
            )
            .expect("archive");
        }
        let anchored = format!(
            "{{\"action\":\"a\",\"prev_hash\":\"{}\"}}\n",
            "ab".repeat(32)
        );
        fs::write(
            crate::layout::audit_log_rotated_compressed_path(&active, 200),
            zstd::bulk::compress(anchored.as_bytes(), 3).expect("compress"),
        )
        .expect("anchored archive");
        // A rotation whose compression failed leaves a plaintext archive.
        fs::write(
            crate::layout::audit_log_rotated_plain_path(&active, 7),
            b"p",
        )
        .expect("plain");
        fs::write(dir.path().join("audit.log.notes"), b"other").expect("unrelated");

        let pruned = prune_audit_log_archives(&active, 2)
            .expect("prune")
            .expect("removed archives");
        assert_eq!(pruned.removed.len(), 3);
        assert_eq!(pruned.last_removed_hash, Some("ab".repeat(32)));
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
        assert_eq!(prune_audit_log_archives(&active, 2).expect("noop"), None);
    }
}
