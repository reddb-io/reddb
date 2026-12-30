use reddb_file::{EmbeddedRdbArtifact, EmbeddedRdbWriterLock};
use std::path::Path;
use std::process::Command;

fn child(path: &Path, mode: &str) -> std::process::Output {
    Command::new(std::env::current_exe().expect(""))
        .args([
            "--exact",
            "identity_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("REDDB_IDENTITY_CHILD_PATH", path)
        .env("REDDB_IDENTITY_CHILD_MODE", mode)
        .output()
        .expect("")
}

#[test]
fn identity_child() {
    let Some(path) = std::env::var_os("REDDB_IDENTITY_CHILD_PATH") else {
        return;
    };
    if std::env::var("REDDB_IDENTITY_CHILD_MODE").expect("") == "reject" {
        assert!(EmbeddedRdbWriterLock::acquire(&path).is_err());
    } else {
        let _writer = EmbeddedRdbWriterLock::acquire(&path).expect("");
        EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"committed".to_vec()]).expect("");
        std::process::exit(91);
    }
}

#[test]
fn hardlink_writer_is_refused_in_process_and_across_processes() {
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("original.rdb");
    let alias_dir = dir.path().join("elsewhere");
    std::fs::create_dir(&alias_dir).expect("");
    let alias = alias_dir.join("alias.rdb");
    let writer = EmbeddedRdbWriterLock::acquire(&path).expect("");
    std::fs::hard_link(&path, &alias).expect("");
    for _ in 0..3 {
        EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"wal".to_vec()]).expect("");
        let opened = EmbeddedRdbArtifact::open(&alias).expect("");
        assert!(!EmbeddedRdbArtifact::read_wal_payloads(&opened)
            .expect("")
            .is_empty());
        let error = EmbeddedRdbWriterLock::acquire(&alias).err().expect("");
        assert!(error.to_string().contains("already open for writing"));
    }
    let result = child(&alias, "reject");
    assert!(result.status.success());
    EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-durable snapshot").expect("");
    drop(writer);
    let second = EmbeddedRdbWriterLock::acquire(&alias).expect("");
    let (opened, snapshot) = EmbeddedRdbArtifact::open_with_snapshot(&alias).expect("");
    assert_eq!(
        snapshot.as_deref(),
        Some(b"RDST-durable snapshot".as_slice())
    );
    assert!(EmbeddedRdbArtifact::read_wal_payloads(&opened)
        .expect("")
        .is_empty());
    drop(second);
}

#[test]
fn process_death_releases_identity_fence_without_losing_wal() {
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("crash.rdb");
    let result = child(&path, "crash");
    assert_eq!(result.status.code(), Some(91));
    let _writer = EmbeddedRdbWriterLock::acquire(&path).expect("");
    let opened = EmbeddedRdbArtifact::open(&path).expect("");
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&opened).expect(""),
        vec![b"committed".to_vec()]
    );
}

#[test]
fn rename_does_not_change_the_writer_identity() {
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("original.rdb");
    let alias = dir.path().join("renamed.rdb");
    let writer = EmbeddedRdbWriterLock::acquire(&path).expect("");
    std::fs::rename(&path, &alias).expect("");
    assert!(EmbeddedRdbWriterLock::acquire(&alias).is_err());
    std::fs::rename(&alias, &path).expect("");
    drop(writer);
    EmbeddedRdbWriterLock::acquire(&path).expect("");
}

#[cfg(unix)]
#[test]
fn symlink_cannot_bypass_writer_identity() {
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("original.rdb");
    let alias = dir.path().join("symlink.rdb");
    let _writer = EmbeddedRdbWriterLock::acquire(&path).expect("");
    std::os::unix::fs::symlink(&path, &alias).expect("");
    assert!(EmbeddedRdbWriterLock::acquire(&alias).is_err());
}
