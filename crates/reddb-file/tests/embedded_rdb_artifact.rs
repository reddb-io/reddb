use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use reddb_file::{
    EmbeddedRdbArtifact, EMBEDDED_RDB_MANIFEST_0_OFFSET, EMBEDDED_RDB_MANIFEST_1_OFFSET,
    EMBEDDED_RDB_MANIFEST_ZONE_END, EMBEDDED_RDB_SUPERBLOCK_0_OFFSET,
    EMBEDDED_RDB_SUPERBLOCK_1_OFFSET,
};

/// Auto-cleaning temp dir: the returned [`tempfile::TempDir`] guard removes the
/// directory and all `.rdb` artifacts under it on drop, including on panic. The
/// caller keeps the binding alive and reads paths via `dir.path()`.
fn temp_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("reddb-test-embedded-rdb-{label}-"))
        .tempdir()
        .expect("temp dir")
}

#[test]
fn embedded_combined_open_supports_empty_snapshot() {
    let directory = temp_dir("combined-empty");
    let path = directory.path().join("data.rdb");
    let expected = EmbeddedRdbArtifact::create(&path).expect("create empty database");
    let (open, snapshot) = EmbeddedRdbArtifact::open_with_snapshot(&path).expect("open");
    assert_eq!(
        open.selected_superblock.generation,
        expected.selected_superblock.generation
    );
    assert_eq!(snapshot, None);
}

#[test]
fn nonblocking_format_probes_reject_active_writer_and_reopen_after_release() {
    let directory = temp_dir("nonblocking-probe");
    let path = directory.path().join("data.rdb");
    EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-committed snapshot").expect("create");
    let writer = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("writer");
    fs2::FileExt::try_lock_exclusive(&writer).expect("writer lock");
    assert!(EmbeddedRdbArtifact::try_open(&path).is_err());
    assert!(EmbeddedRdbArtifact::try_open_with_snapshot(&path).is_err());
    assert!(EmbeddedRdbArtifact::try_open_strict_manifest(&path).is_err());
    drop(writer);
    EmbeddedRdbArtifact::try_open(&path).expect("unlocked probe");
    EmbeddedRdbArtifact::try_open_strict_manifest(&path).expect("unlocked manifest");
    let (_, snapshot) =
        EmbeddedRdbArtifact::try_open_with_snapshot(&path).expect("unlocked snapshot");
    assert_eq!(
        snapshot.as_deref(),
        Some(b"RDST-committed snapshot".as_slice())
    );
}

// Count actual bytes read by this thread, independently of disk/page-cache
// latency. A warm append should read roots, not the whole immutable snapshot.
#[cfg(target_os = "linux")]
#[test]
fn warm_append_reads_bounded_metadata_for_large_snapshot() {
    fn bytes_read() -> u64 {
        fs::read_to_string("/proc/thread-self/io")
            .expect("thread I/O counters")
            .lines()
            .find_map(|line| line.strip_prefix("rchar: "))
            .expect("rchar counter")
            .trim()
            .parse()
            .expect("numeric rchar")
    }
    let dir = temp_dir("append-snapshot-read-budget");
    let path = dir.path().join("data.rdb");
    let mut snapshot = vec![0x42; 4 * 1024 * 1024];
    snapshot[..4].copy_from_slice(b"RDST");
    EmbeddedRdbArtifact::create_with_snapshot(&path, &snapshot).expect("create snapshot");
    EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"first".to_vec()])
        .expect("validate snapshot and populate cache");
    let before = bytes_read();
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"second".to_vec()])
        .expect("warm append");
    let read_bytes = bytes_read() - before;
    assert!(
        read_bytes < 128 * 1024,
        "warm append read {read_bytes} bytes"
    );
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&open).expect("checked snapshot read"),
        Some(snapshot)
    );
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&open).expect("read WAL"),
        [b"first".to_vec(), b"second".to_vec()]
    );
}

#[test]
fn append_revalidates_snapshot_after_external_corruption() {
    let dir = temp_dir("append-snapshot-corruption");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-original").expect("create");
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"first".to_vec()])
        .expect("populate cache");
    rot_bit(&path, open.manifest.snapshot_offset + 5);
    let error = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"second".to_vec()])
        .expect_err("changed file must trigger snapshot checksum validation");
    assert!(error.to_string().contains("snapshot zone"), "{error}");
    assert!(EmbeddedRdbArtifact::read_snapshot(&open).is_err());
    assert!(EmbeddedRdbArtifact::open(&path).is_err());
    assert!(EmbeddedRdbArtifact::open_with_snapshot(&path).is_err());
    rot_bit(&path, open.manifest.snapshot_offset + 5);
    let repaired = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"repaired".to_vec()])
        .expect("failed append must invalidate cache");
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&repaired).expect("read repaired snapshot"),
        Some(b"RDST-original".to_vec())
    );
}

#[test]
fn append_revalidates_replacement_snapshot_with_identical_roots() {
    let dir = temp_dir("append-replacement-snapshot");
    let path = dir.path().join("data.rdb");
    let replacement = dir.path().join("replacement.rdb");
    EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-original").expect("create");
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"first".to_vec()])
        .expect("populate cache");
    fs::copy(&path, &replacement).expect("copy identical roots");
    rot_bit(&replacement, open.manifest.snapshot_offset + 5);
    fs::rename(&replacement, &path).expect("replace inode");
    let error = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"second".to_vec()])
        .expect_err("new inode must trigger snapshot checksum validation");
    assert!(error.to_string().contains("snapshot zone"), "{error}");
}

#[test]
fn warm_append_crash_preserves_snapshot_and_published_wal() {
    const TEST_NAME: &str = "warm_append_crash_preserves_snapshot_and_published_wal";
    if std::env::var("REDDB_EMBEDDED_RDB_CRASH_CHILD_OP").as_deref() == Ok("warm-wal") {
        let path = PathBuf::from(
            std::env::var_os("REDDB_EMBEDDED_RDB_CRASH_CHILD_PATH").expect("child path"),
        );
        let point = std::env::var_os("REDDB_EMBEDDED_RDB_CRASH_AT").expect("crash point");
        // Only this isolated child changes its environment. Populate the cache
        // first so the crash interrupts an append that reuses validation.
        std::env::set_var("REDDB_EMBEDDED_RDB_CRASH_AT", "disarmed");
        let _writer = reddb_file::EmbeddedRdbWriterLock::acquire(&path).expect("writer fence");
        EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"warm".to_vec()])
            .expect("warm child cache");
        std::env::set_var("REDDB_EMBEDDED_RDB_CRASH_AT", point);
        EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"crash".to_vec()])
            .expect("crash append");
        panic!("crash injection did not exit");
    }
    let dir = temp_dir("warm-append-crash");
    for point in ["wal_after_frame_write", "wal_after_frame_sync"] {
        let path = dir.path().join(format!("{point}.rdb"));
        EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-original").expect("create");
        run_crash_child(TEST_NAME, &path, "warm-wal", point);
        let open = EmbeddedRdbArtifact::open(&path).expect("recover");
        assert_eq!(
            EmbeddedRdbArtifact::read_snapshot(&open).expect("snapshot"),
            Some(b"RDST-original".to_vec())
        );
        let recovered = EmbeddedRdbArtifact::read_wal_payloads(&open).expect("WAL");
        assert!(
            recovered == [b"warm".to_vec()] || recovered == [b"warm".to_vec(), b"crash".to_vec()],
            "unexpected recovered WAL at {point}: {recovered:?}"
        );
        if point == "wal_after_frame_sync" {
            assert_eq!(recovered, [b"warm".to_vec(), b"crash".to_vec()]);
        }
        let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"after".to_vec()])
            .expect("append after recovery");
        let mut expected = recovered;
        expected.push(b"after".to_vec());
        assert_eq!(
            EmbeddedRdbArtifact::read_wal_payloads(&open).expect("WAL"),
            expected
        );
    }
}

#[test]
fn append_tail_survives_external_writer_checkpoint_and_replacement() {
    const CHILD_PATH: &str = "REDDB_APPEND_TAIL_CHILD_PATH";
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        EmbeddedRdbArtifact::append_wal_payloads(path, &[b"external".to_vec()])
            .expect("external append");
        return;
    }
    let dir = temp_dir("append-tail");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create");
    EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"first".to_vec()]).expect("append");
    let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "append_tail_survives_external_writer_checkpoint_and_replacement",
        ])
        .env(CHILD_PATH, &path)
        .output()
        .expect("external writer");
    assert!(child.status.success(), "{child:?}");
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"last".to_vec()])
        .expect("append after external writer");
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&open).expect("read"),
        [b"first".to_vec(), b"external".to_vec(), b"last".to_vec()]
    );

    EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-snapshot").expect("checkpoint");
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"after checkpoint".to_vec()])
        .expect("append after checkpoint");
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&open).expect("read"),
        [b"after checkpoint".to_vec()]
    );

    // Replacing the pathname must discard the previous inode's tail.
    let replacement = dir.path().join("replacement.rdb");
    EmbeddedRdbArtifact::create(&replacement).expect("create replacement");
    EmbeddedRdbArtifact::append_wal_payloads(&replacement, &[b"replacement".to_vec()])
        .expect("replacement append");
    std::fs::rename(&replacement, &path).expect("replace file");
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"final".to_vec()])
        .expect("append after replacement");
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&open).expect("read"),
        [b"replacement".to_vec(), b"final".to_vec()]
    );
}

#[test]
fn append_refuses_an_externally_corrupted_published_tail() {
    let dir = temp_dir("append-corrupt-tail");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create");
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"durable".to_vec()])
        .expect("append and populate tail");
    let offset = open.manifest.wal_recovery_boundary - 1;
    rot_bit(&path, offset);
    let error = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"unreachable".to_vec()])
        .expect_err("never acknowledge a write beyond corrupt published WAL");
    assert!(error.to_string().contains("wal zone"), "{error}");
    // Repair our injected fault. The failed append must leave no cached tail
    // or published frame, so a fresh scan can safely extend the original.
    rot_bit(&path, offset);
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"after repair".to_vec()])
        .expect("append after repair");
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&open).expect("read"),
        [b"durable".to_vec(), b"after repair".to_vec()]
    );
}

#[test]
fn a_new_writer_can_commit_over_a_damaged_last_commit() {
    let dir = temp_dir("new-writer-damaged-tail");
    let path = dir.path().join("data.rdb");
    let writer = reddb_file::EmbeddedRdbWriterLock::acquire(&path).expect("first writer");
    EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"kept".to_vec()]).expect("append");
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"damaged".to_vec()])
        .expect("append last");
    drop(writer);
    rot_bit(&path, open.manifest.wal_recovery_boundary - 1);

    let _writer = reddb_file::EmbeddedRdbWriterLock::acquire(&path).expect("second writer");
    let open = EmbeddedRdbArtifact::open(&path).expect("recover");
    assert!(open.ignored_wal_tail.is_some());
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"next".to_vec()])
        .expect("commit after recovery");
    assert_eq!(open.ignored_wal_tail, None);
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&open).expect("read"),
        [b"kept".to_vec(), b"next".to_vec()]
    );
}

#[test]
fn append_invalidates_replacement_with_identical_superblocks() {
    let dir = temp_dir("append-same-headers");
    let path = dir.path().join("data.rdb");
    let replacement = dir.path().join("replacement.rdb");
    let donor = dir.path().join("donor.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create");
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"original".to_vec()])
        .expect("populate original tail");
    std::fs::copy(&path, &replacement).expect("copy original headers");
    EmbeddedRdbArtifact::create(&donor).expect("create donor");
    let donor_open = EmbeddedRdbArtifact::append_wal_payloads(&donor, &[b"replaced".to_vec()])
        .expect("encode different same-length tail");
    assert_eq!(
        open.manifest.wal_live_bytes,
        donor_open.manifest.wal_live_bytes
    );
    let mut frame = vec![0; usize::try_from(open.manifest.wal_live_bytes).expect("frame length")];
    let mut file = std::fs::File::open(&donor).expect("read donor");
    file.seek(SeekFrom::Start(donor_open.manifest.wal_region_offset))
        .expect("seek");
    file.read_exact(&mut frame).expect("read donor frame");
    let mut file = OpenOptions::new()
        .write(true)
        .open(&replacement)
        .expect("open replacement");
    file.seek(SeekFrom::Start(open.manifest.wal_region_offset))
        .expect("seek");
    file.write_all(&frame).expect("replace WAL only");
    file.sync_all().expect("sync");
    drop(file);
    assert_eq!(
        EmbeddedRdbArtifact::open(&replacement)
            .expect("open replacement")
            .selected_superblock,
        open.selected_superblock
    );
    std::fs::rename(&replacement, &path).expect("replace pathname");
    let open = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"last".to_vec()])
        .expect("extend new CRC chain");
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&open).expect("read"),
        [b"replaced".to_vec(), b"last".to_vec()]
    );
}

fn artifact_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    names.sort();
    names
}

fn run_crash_child(test_name: &str, path: &Path, op: &str, point: &str) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg(test_name)
        .arg("--nocapture")
        .env("REDDB_EMBEDDED_RDB_CRASH_CHILD_PATH", path)
        .env("REDDB_EMBEDDED_RDB_CRASH_CHILD_OP", op)
        .env("REDDB_EMBEDDED_RDB_CRASH_AT", point)
        .output()
        .expect("run crash child");
    assert_eq!(
        output.status.code(),
        Some(173),
        "child did not crash at {point}\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn create_open_embedded_rdb_uses_one_required_artifact() {
    let dir = temp_dir("create_open");
    let path = dir.path().join("data.rdb");

    let created = EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");
    assert_eq!(created.selected_superblock.copy_index, 1);
    assert_eq!(created.selected_superblock.generation, 2);
    assert_eq!(
        created.selected_superblock.manifest_offset,
        EMBEDDED_RDB_MANIFEST_0_OFFSET
    );
    assert_eq!(
        created.manifest.wal_recovery_boundary,
        created.manifest.wal_region_offset
    );

    let reopened = EmbeddedRdbArtifact::open(&path).expect("open embedded rdb");
    assert_eq!(reopened.selected_superblock.copy_index, 1);
    assert_eq!(reopened.selected_superblock.generation, 2);
    assert_eq!(reopened.manifest.checksum, created.manifest.checksum);
    assert_eq!(artifact_names(dir.path()), vec!["data.rdb"]);
}

#[test]
fn open_falls_back_to_older_superblock_when_newer_copy_is_invalid() {
    let dir = temp_dir("superblock_fallback");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("operation should succeed");
    file.seek(SeekFrom::Start(EMBEDDED_RDB_SUPERBLOCK_1_OFFSET + 64))
        .expect("operation should succeed");
    file.write_all(&[0xA5]).unwrap();
    file.sync_all().unwrap();

    let reopened = EmbeddedRdbArtifact::open(&path).expect("open falls back");
    assert_eq!(reopened.selected_superblock.copy_index, 0);
    assert_eq!(reopened.selected_superblock.generation, 1);
}

/// Flip one bit at `offset`, leaving every other byte of the file alone.
fn rot_bit(path: &Path, offset: u64) {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("operation should succeed");
    file.seek(SeekFrom::Start(offset))
        .expect("seek() should succeed");
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    file.seek(SeekFrom::Start(offset))
        .expect("seek() should succeed");
    file.write_all(&[byte[0] ^ 0x01]).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn manifest_bit_rot_fails_the_open_didactically_instead_of_falling_back() {
    let dir = temp_dir("manifest_checksum");
    let path = dir.path().join("data.rdb");
    let created = EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");
    assert_eq!(
        created.selected_superblock.manifest_offset,
        EMBEDDED_RDB_MANIFEST_0_OFFSET
    );

    rot_bit(&path, EMBEDDED_RDB_MANIFEST_0_OFFSET + 20);

    let err =
        EmbeddedRdbArtifact::open_strict_manifest(&path).expect_err("manifest corruption fails");
    let msg = err.to_string();
    assert!(msg.contains("manifest checksum mismatch"), "{msg}");

    // ADR 0074 §2: manifest corruption fails the open with a didactic error
    // naming the zone. Silently re-deriving the manifest from the superblock
    // would resurrect a root the checksum can no longer vouch for.
    let err = EmbeddedRdbArtifact::open(&path).expect_err("open must not paper over bit rot");
    let msg = err.to_string();
    assert!(msg.contains("manifest zone"), "{msg}");
    assert!(msg.contains("salvage"), "{msg}");
}

#[test]
fn a_checkpoint_publishes_the_manifest_into_the_inactive_slot() {
    let dir = temp_dir("manifest_pingpong");
    let path = dir.path().join("data.rdb");
    let created = EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-v1").expect("create");
    assert_eq!(
        created.selected_superblock.manifest_offset,
        EMBEDDED_RDB_MANIFEST_0_OFFSET
    );

    let checkpointed = EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-v2").expect("checkpoint");
    assert_eq!(
        checkpointed.selected_superblock.manifest_offset, EMBEDDED_RDB_MANIFEST_1_OFFSET,
        "a checkpoint must not overwrite the manifest the live superblock roots through"
    );

    // Slot 0 still holds the pre-checkpoint manifest, byte for byte: that is
    // what makes the update atomic from a reader's point of view.
    let mut file = OpenOptions::new()
        .read(true)
        .open(&path)
        .expect("open() should succeed");
    let mut slot0 = vec![0u8; 32];
    file.seek(SeekFrom::Start(EMBEDDED_RDB_MANIFEST_0_OFFSET))
        .expect("operation should succeed");
    file.read_exact(&mut slot0)
        .expect("read_exact() should succeed");
    assert_eq!(&slot0[0..8], b"RDBMNFS1");

    let next = EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-v3").expect("second checkpoint");
    assert_eq!(
        next.selected_superblock.manifest_offset, EMBEDDED_RDB_MANIFEST_0_OFFSET,
        "consecutive checkpoints alternate manifest slots"
    );
}

#[test]
fn a_superblock_naming_a_manifest_outside_the_zone_is_refused() {
    let dir = temp_dir("manifest_misdirected");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");

    // Point both superblocks' manifest_offset at the WAL region. A pointer
    // outside the zone is a misdirected or forged write; never chase it.
    for copy_offset in [
        EMBEDDED_RDB_SUPERBLOCK_0_OFFSET,
        EMBEDDED_RDB_SUPERBLOCK_1_OFFSET,
    ] {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("operation should succeed");
        // manifest_offset sits at magic(8) + version(4) + copy_index(1) +
        // generation(8) + format_version(4) = 25 bytes into the slot.
        file.seek(SeekFrom::Start(copy_offset + 25))
            .expect("operation should succeed");
        file.write_all(&EMBEDDED_RDB_MANIFEST_ZONE_END.to_le_bytes())
            .expect("operation should succeed");
        file.sync_all().expect("sync_all() should succeed");
    }

    // The superblock CRC now fails too, so this lands as a rootless store —
    // either way the pointer is never followed.
    let err = EmbeddedRdbArtifact::open(&path).expect_err("a forged pointer must not be chased");
    let msg = err.to_string();
    assert!(msg.contains("zone of"), "{msg}");
}

#[test]
fn embedded_wal_frames_are_versioned_ordered_and_chained() {
    let dir = temp_dir("wal_chain");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");

    EmbeddedRdbArtifact::append_wal_payloads(
        &path,
        &[b"first".to_vec(), b"second".to_vec(), b"third".to_vec()],
    )
    .expect("append wal frames");

    let artifact = EmbeddedRdbArtifact::open(&path).expect("open embedded artifact");
    let payloads = EmbeddedRdbArtifact::read_wal_payloads(&artifact).expect("read wal payloads");
    assert_eq!(
        payloads,
        vec![b"first".to_vec(), b"second".to_vec(), b"third".to_vec()]
    );

    let first_frame_len =
        EmbeddedRdbArtifact::wal_payloads_encoded_len(&[b"first".to_vec()]).unwrap();
    // V3 header layout: magic(8) + version(2) + header_len(2) + base_gen(8) + seq(8) + len(4) + payload_crc(4) = 36
    let second_previous_crc_offset = artifact.manifest.wal_region_offset + first_frame_len + 36;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("operation should succeed");
    file.seek(SeekFrom::Start(second_previous_crc_offset))
        .expect("operation should succeed");
    file.write_all(&[0xFF]).unwrap();
    file.sync_all().unwrap();

    let artifact = EmbeddedRdbArtifact::open(&path).expect("open corrupted artifact");
    let payloads =
        EmbeddedRdbArtifact::read_wal_payloads(&artifact).expect("read valid wal prefix");
    assert_eq!(payloads, vec![b"first".to_vec()]);
}

#[test]
fn embedded_wal_recovery_ignores_corrupt_or_truncated_tail_frame() {
    let dir = temp_dir("wal_tail");
    let corrupt_path = dir.path().join("corrupt.rdb");
    EmbeddedRdbArtifact::create(&corrupt_path).expect("create corrupt artifact");
    EmbeddedRdbArtifact::append_wal_payloads(
        &corrupt_path,
        &[b"durable".to_vec(), b"tail".to_vec()],
    )
    .expect("append wal frames");

    let artifact = EmbeddedRdbArtifact::open(&corrupt_path).expect("open artifact");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&corrupt_path)
        .expect("operation should succeed");
    file.seek(SeekFrom::Start(artifact.manifest.wal_recovery_boundary - 1))
        .expect("operation should succeed");
    file.write_all(&[0x00]).unwrap();
    file.sync_all().unwrap();

    let artifact = EmbeddedRdbArtifact::open(&corrupt_path).expect("open corrupt tail");
    let payloads =
        EmbeddedRdbArtifact::read_wal_payloads(&artifact).expect("read valid wal prefix");
    assert_eq!(payloads, vec![b"durable".to_vec()]);

    let truncated_path = dir.path().join("truncated.rdb");
    EmbeddedRdbArtifact::create(&truncated_path).expect("create truncated artifact");
    EmbeddedRdbArtifact::append_wal_payloads(
        &truncated_path,
        &[b"durable".to_vec(), b"tail".to_vec()],
    )
    .expect("append wal frames");
    let artifact = EmbeddedRdbArtifact::open(&truncated_path).expect("open artifact");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&truncated_path)
        .expect("operation should succeed");
    file.set_len(artifact.manifest.wal_recovery_boundary - 2)
        .expect("operation should succeed");
    file.sync_all().unwrap();

    let artifact = EmbeddedRdbArtifact::open(&truncated_path).expect("open truncated tail");
    let payloads =
        EmbeddedRdbArtifact::read_wal_payloads(&artifact).expect("read valid wal prefix");
    assert_eq!(payloads, vec![b"durable".to_vec()]);
}

#[test]
fn embedded_wal_checkpoint_fence_allows_wrap_after_quiescing_region() {
    let dir = temp_dir("wal_wrap_after_checkpoint");
    let path = dir.path().join("data.rdb");
    let created = EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");

    let empty_frame_len = EmbeddedRdbArtifact::wal_payloads_encoded_len(&[Vec::new()]).unwrap();
    let prefill_payload_len = created.manifest.wal_region_bytes - empty_frame_len - 8;
    let prefill = vec![0xA5; prefill_payload_len as usize];
    EmbeddedRdbArtifact::append_wal_payloads(&path, &[prefill]).expect("append prefill frame");

    let pre_checkpoint = EmbeddedRdbArtifact::open(&path).expect("open before checkpoint");
    assert_eq!(
        pre_checkpoint.manifest.wal_recovery_boundary,
        pre_checkpoint.manifest.wal_region_offset + pre_checkpoint.manifest.wal_region_bytes - 8
    );

    let checkpointed =
        EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-checkpoint").expect("checkpoint");
    assert_eq!(
        checkpointed.manifest.wal_recovery_boundary, pre_checkpoint.manifest.wal_recovery_boundary,
        "checkpointing proves the old frames reclaimable but keeps the append fence at the tail"
    );
    assert_eq!(checkpointed.manifest.wal_live_bytes, 0);

    let wrapped = b"after-wrap".to_vec();
    EmbeddedRdbArtifact::append_wal_payloads(&path, std::slice::from_ref(&wrapped))
        .expect("append wrapped frame");

    let artifact = EmbeddedRdbArtifact::open(&path).expect("open after wrapped append");
    assert!(
        artifact.manifest.wal_recovery_boundary < artifact.manifest.wal_region_offset + 64,
        "the append boundary should wrap to the start of the region"
    );
    assert_eq!(
        artifact.manifest.wal_live_bytes,
        EmbeddedRdbArtifact::wal_payloads_encoded_len(std::slice::from_ref(&wrapped)).unwrap()
    );
    let payloads = EmbeddedRdbArtifact::read_wal_payloads(&artifact).expect("read wrapped wal");
    assert_eq!(payloads, vec![wrapped]);
}

#[test]
fn embedded_wal_crash_injection_preserves_last_published_prefix() {
    const TEST_NAME: &str = "embedded_wal_crash_injection_preserves_last_published_prefix";
    if std::env::var("REDDB_EMBEDDED_RDB_CRASH_CHILD_OP")
        .ok()
        .as_deref()
        == Some("wal")
    {
        let path = PathBuf::from(std::env::var("REDDB_EMBEDDED_RDB_CRASH_CHILD_PATH").unwrap());
        EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"crash".to_vec()])
            .expect("child appends crash frame");
        std::process::exit(0);
    }

    let dir = temp_dir("wal_crash_inject");
    for point in ["wal_after_frame_write", "wal_after_frame_sync"] {
        let path = dir.path().join(format!("{point}.rdb"));
        EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");
        EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"base".to_vec()])
            .expect("append base frame");

        run_crash_child(TEST_NAME, &path, "wal", point);

        let artifact = EmbeddedRdbArtifact::open(&path).expect("open after wal crash");
        let payloads =
            EmbeddedRdbArtifact::read_wal_payloads(&artifact).expect("read valid wal prefix");
        assert!(
            payloads == vec![b"base".to_vec()]
                || payloads == vec![b"base".to_vec(), b"crash".to_vec()],
            "unexpected payloads after {point}: {payloads:?}"
        );

        EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"after".to_vec()])
            .expect("append after crash");
        let artifact = EmbeddedRdbArtifact::open(&path).expect("open after follow-up append");
        let payloads =
            EmbeddedRdbArtifact::read_wal_payloads(&artifact).expect("read follow-up wal");
        assert_eq!(payloads.last(), Some(&b"after".to_vec()));
        assert!(
            payloads.starts_with(&[b"base".to_vec()]),
            "base frame lost after {point}: {payloads:?}"
        );
    }
}

#[test]
fn embedded_wal_serializes_concurrent_appenders() {
    let dir = temp_dir("wal_concurrent");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");

    let mut handles = Vec::new();
    for writer in 0..8u8 {
        let path = path.clone();
        handles.push(std::thread::spawn(move || {
            for seq in 0..25u8 {
                EmbeddedRdbArtifact::append_wal_payloads(&path, &[vec![writer, seq]])
                    .expect("append wal payload");
            }
        }));
    }
    for handle in handles {
        handle.join().expect("writer thread");
    }

    let artifact = EmbeddedRdbArtifact::open(&path).expect("open embedded artifact");
    let payloads = EmbeddedRdbArtifact::read_wal_payloads(&artifact).expect("read wal payloads");
    assert_eq!(payloads.len(), 200);
    let mut seen = payloads;
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 200);
}

#[test]
fn embedded_snapshot_checkpoint_is_copy_on_write_until_superblock_publish() {
    let dir = temp_dir("snapshot_cow");
    let path = dir.path().join("data.rdb");
    let v1 = b"RDST-v1";
    let v2 = b"RDST-v2-new-checkpoint";
    let created = EmbeddedRdbArtifact::create_with_snapshot(&path, v1).expect("create snapshot");
    let old_offset = created.manifest.snapshot_offset;

    let checkpointed = EmbeddedRdbArtifact::write_snapshot(&path, v2).expect("write checkpoint");
    assert_ne!(checkpointed.manifest.snapshot_offset, old_offset);
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&checkpointed)
            .expect("read new snapshot")
            .unwrap(),
        v2
    );

    let newer_copy_offset = if checkpointed.selected_superblock.copy_index == 0 {
        EMBEDDED_RDB_SUPERBLOCK_0_OFFSET
    } else {
        EMBEDDED_RDB_SUPERBLOCK_1_OFFSET
    };
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("operation should succeed");
    file.seek(SeekFrom::Start(newer_copy_offset + 64)).unwrap();
    file.write_all(&[0xA5]).unwrap();
    file.sync_all().unwrap();

    let recovered = EmbeddedRdbArtifact::open(&path).expect("fallback to prior superblock");
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&recovered)
            .expect("read old snapshot")
            .unwrap(),
        v1
    );
}

#[test]
fn embedded_open_skips_newer_superblock_when_snapshot_checksum_fails() {
    let dir = temp_dir("snapshot_checksum_fallback");
    let path = dir.path().join("data.rdb");
    let v1 = b"RDST-good";
    let v2 = b"RDST-bad-checkpoint";
    EmbeddedRdbArtifact::create_with_snapshot(&path, v1).expect("create snapshot");
    let checkpointed = EmbeddedRdbArtifact::write_snapshot(&path, v2).expect("write checkpoint");

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("operation should succeed");
    file.seek(SeekFrom::Start(checkpointed.manifest.snapshot_offset + 5))
        .expect("operation should succeed");
    file.write_all(&[0xFF]).unwrap();
    file.sync_all().unwrap();

    let recovered = EmbeddedRdbArtifact::open(&path).expect("fallback to prior snapshot");
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&recovered)
            .expect("read prior snapshot")
            .unwrap(),
        v1
    );
    let (combined, snapshot) =
        EmbeddedRdbArtifact::open_with_snapshot(&path).expect("combined open falls back");
    assert_eq!(
        combined.selected_superblock.generation,
        recovered.selected_superblock.generation
    );
    assert_eq!(snapshot.as_deref(), Some(v1.as_slice()));
}

#[test]
fn embedded_snapshot_crash_injection_preserves_published_snapshot() {
    const TEST_NAME: &str = "embedded_snapshot_crash_injection_preserves_published_snapshot";
    if std::env::var("REDDB_EMBEDDED_RDB_CRASH_CHILD_OP")
        .ok()
        .as_deref()
        == Some("snapshot")
    {
        let path = PathBuf::from(std::env::var("REDDB_EMBEDDED_RDB_CRASH_CHILD_PATH").unwrap());
        EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-crash-checkpoint")
            .expect("child writes crash snapshot");
        std::process::exit(0);
    }

    let dir = temp_dir("snapshot_crash_inject");
    for point in [
        "snapshot_after_image_write",
        "snapshot_after_image_sync",
        "snapshot_after_manifest_write",
        "snapshot_after_manifest_sync",
        "snapshot_after_superblock_write",
    ] {
        let path = dir.path().join(format!("{point}.rdb"));
        EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-base")
            .expect("create base snapshot");

        run_crash_child(TEST_NAME, &path, "snapshot", point);

        let artifact = EmbeddedRdbArtifact::open(&path).expect("open after snapshot crash");
        let snapshot = EmbeddedRdbArtifact::read_snapshot(&artifact)
            .expect("read snapshot")
            .expect("operation should succeed");
        assert!(
            snapshot == b"RDST-base".to_vec() || snapshot == b"RDST-crash-checkpoint".to_vec(),
            "unexpected snapshot after {point}: {snapshot:?}"
        );

        EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-after-crash").expect("write after crash");
        let artifact = EmbeddedRdbArtifact::open(&path).expect("open after follow-up checkpoint");
        assert_eq!(
            EmbeddedRdbArtifact::read_snapshot(&artifact)
                .expect("read follow-up snapshot")
                .unwrap(),
            b"RDST-after-crash".to_vec()
        );
    }
}

#[test]
fn embedded_wal_growth_crash_preserves_acknowledged_prefix() {
    const TEST_NAME: &str = "embedded_wal_growth_crash_preserves_acknowledged_prefix";
    const IMAGE: &[u8] = b"RDST-base plus acknowledged write";
    let operation = std::env::var("REDDB_EMBEDDED_RDB_CRASH_CHILD_OP").ok();
    if matches!(operation.as_deref(), Some("grow" | "grown_append")) {
        let path = PathBuf::from(
            std::env::var("REDDB_EMBEDDED_RDB_CRASH_CHILD_PATH").expect("child path"),
        );
        if operation.as_deref() == Some("grow") {
            EmbeddedRdbArtifact::write_snapshot_with_wal_capacity(&path, IMAGE, 1024 * 1024)
                .expect("child grows at checkpoint fence");
        } else {
            EmbeddedRdbArtifact::append_wal_payloads(&path, &[vec![0x72; 128 * 1024]])
                .expect("child appends across the previous snapshot location");
        }
        panic!("crash injection did not fire");
    }
    let directory = temp_dir("growth_crash");
    for (operation, points) in [
        (
            "grow",
            &[
                "snapshot_after_image_write",
                "snapshot_after_image_sync",
                "snapshot_after_manifest_write",
                "snapshot_after_manifest_sync",
                "snapshot_after_superblock_write",
            ][..],
        ),
        (
            "grown_append",
            &["wal_after_frame_write", "wal_after_frame_sync"][..],
        ),
    ] {
        for point in points {
            let path = directory.path().join(format!("{operation}-{point}.rdb"));
            EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-base").expect("base");
            EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"acknowledged".to_vec()])
                .expect("acknowledged before growth");
            if operation == "grown_append" {
                EmbeddedRdbArtifact::write_snapshot_with_wal_capacity(&path, IMAGE, 1024 * 1024)
                    .expect("grown checkpoint includes acknowledged prefix");
            }
            run_crash_child(TEST_NAME, &path, operation, point);
            let open = EmbeddedRdbArtifact::open(&path).expect("recover after crash");
            let snapshot = EmbeddedRdbArtifact::read_snapshot(&open)
                .expect("snapshot")
                .expect("published image");
            let wal = EmbeddedRdbArtifact::read_wal_payloads(&open).expect("complete WAL frames");
            if snapshot == b"RDST-base" {
                assert_eq!(operation, "grow");
                assert_eq!(wal, vec![b"acknowledged".to_vec()], "{point}");
            } else {
                assert_eq!(snapshot, IMAGE, "{point}");
                assert_eq!(open.manifest.wal_region_bytes, 1024 * 1024);
                assert!(
                    wal.is_empty()
                        || (operation == "grown_append" && wal == vec![vec![0x72; 128 * 1024]]),
                    "partial appended operation at {point}"
                );
            }
            EmbeddedRdbArtifact::write_snapshot_with_wal_capacity(&path, IMAGE, 1024 * 1024)
                .expect("retry checkpoint after crash");
            let appended =
                EmbeddedRdbArtifact::append_wal_payloads(&path, &[vec![0x73; 128 * 1024]])
                    .expect("append into enlarged reservation after recovery");
            assert_eq!(
                EmbeddedRdbArtifact::read_snapshot(&appended).expect("snapshot"),
                Some(IMAGE.to_vec())
            );
            assert_eq!(
                EmbeddedRdbArtifact::read_wal_payloads(&appended).expect("WAL"),
                vec![vec![0x73; 128 * 1024]]
            );
        }
    }
}

/// Issues #2265 / #2266 — the writer path must use one handle, not several.
///
/// `fs2` maps onto `LockFileEx` on Windows, whose byte-range locks are
/// mandatory and scoped to the handle that took them. The writer used to lock
/// the `.rdb` and then open two more handles to it, so every subsequent open
/// was denied with `ERROR_LOCK_VIOLATION` and *all* embedded writes failed —
/// reported, misleadingly, as `superblock zone ... failed validation` on a
/// perfectly intact file.
///
/// The fix threads the locked handle through the read and write helpers
/// instead of adding a lock sidecar, which would have broken the single-file
/// store the embedded format exists to provide. This test pins the property
/// portably: a write must succeed and leave exactly one file behind.
#[test]
fn embedded_writes_use_a_single_handle_and_leave_one_file() {
    let dir = temp_dir("writer_single_handle");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");

    EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"first".to_vec()]).expect("append");
    EmbeddedRdbArtifact::write_snapshot_with_wal_capacity(&path, b"RDST-snapshot", 64 * 1024)
        .expect("checkpoint");
    EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"second".to_vec()]).expect("append again");

    assert_eq!(
        artifact_names(dir.path()),
        vec!["data.rdb"],
        "the embedded store is a single file: the writer lock must not add a sidecar"
    );

    let artifact = EmbeddedRdbArtifact::open(&path).expect("open");
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&artifact).expect("read wal"),
        vec![b"second".to_vec()],
        "the checkpoint truncated the WAL and the later append survived"
    );
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&artifact).expect("read snapshot"),
        Some(b"RDST-snapshot".to_vec())
    );
}

/// Issues #2265 / #2266 — an unreadable superblock is an I/O error, not a
/// corruption verdict.
///
/// `read_superblock_copy` discarded read failures with `.ok()?`, so a byte
/// range the process simply could not read looked identical to a zone that had
/// failed validation. Operators were told their intact database was damaged
/// and pointed at `red salvage`. Truncating the file so the superblock cannot
/// be read reproduces the "cannot read" half portably.
#[test]
fn unreadable_superblock_bytes_report_io_not_corruption() {
    let dir = temp_dir("superblock_unreadable");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");

    // Truncate mid-superblock: the bytes are not *invalid*, they are absent.
    let file = OpenOptions::new().write(true).open(&path).expect("open");
    file.set_len(16).expect("truncate");
    drop(file);

    let err = EmbeddedRdbArtifact::open(&path).expect_err("a truncated read must fail the open");
    let msg = err.to_string();
    assert!(
        msg.contains("io error"),
        "expected an I/O error rather than a corruption verdict, got: {msg}"
    );
    assert!(
        !msg.contains("failed validation"),
        "an unreadable zone must not be reported as a failed-validation corruption: {msg}"
    );
}

/// The recovery guidance must name commands that exist. `red scrub` was never
/// a subcommand, so the message sent operators looking for a tool the binary
/// does not ship (issue #2265, observation 4).
#[test]
fn zone_failure_guidance_names_real_commands() {
    let dir = temp_dir("zone_guidance");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create embedded rdb");

    // Corrupt both superblock copies so the zone genuinely fails validation.
    let mut file = OpenOptions::new().write(true).open(&path).expect("open");
    for offset in [
        EMBEDDED_RDB_SUPERBLOCK_0_OFFSET,
        EMBEDDED_RDB_SUPERBLOCK_1_OFFSET,
    ] {
        file.seek(SeekFrom::Start(offset)).expect("seek");
        file.write_all(&[0xAA; 64]).expect("scribble");
    }
    file.sync_all().expect("sync");
    drop(file);

    let msg = EmbeddedRdbArtifact::open(&path)
        .expect_err("a corrupted superblock zone must fail the open")
        .to_string();
    assert!(msg.contains("failed validation"), "{msg}");
    assert!(
        msg.contains("`SCRUB` statement") && msg.contains("red salvage"),
        "guidance must be invocable as written: {msg}"
    );
    assert!(
        !msg.contains("Run scrub "),
        "`scrub` is a SQL statement, not a bare command: {msg}"
    );
}

/// Issues #2265 / #2266 — the writer path must hold exactly one handle to the
/// data file while its exclusive lock is held.
///
/// The behaviour this guards is Windows-only and cannot be reproduced here:
/// `fs2` maps onto `LockFileEx`, whose byte-range locks are mandatory and
/// scoped to the handle that took them, so a second `File::open` of a locked
/// path is denied with `ERROR_LOCK_VIOLATION`. POSIX `flock` is advisory, so
/// on Linux the buggy code passes every runtime test — which is exactly why
/// this shipped. The invariant is therefore asserted structurally, in the
/// style of the layout-authority tests: inside a locked region the module
/// opens the data path once and threads that handle through.
#[test]
fn writer_paths_open_the_data_file_exactly_once_under_the_lock() {
    let source = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/embedded/native.rs"),
    )
    .expect("read native embedded opening/locking");
    let source = source.split("#[cfg(test)]").next().unwrap_or(&source);

    for function in [
        "pub fn write_snapshot_with_wal_capacity(",
        "pub fn append_wal_payloads(",
    ] {
        let start = source
            .find(function)
            .unwrap_or_else(|| panic!("{function} must exist"));
        // Up to the next `pub fn` at the same indentation.
        let body = &source[start..];
        let end = body[1..]
            .find("\n    pub fn ")
            .map(|offset| offset + 1)
            .or_else(|| body.find("\n}\n"))
            .unwrap_or(body.len());
        let body = &body[..end];

        let opens = body.matches("open(path)?").count();
        assert_eq!(
            opens, 1,
            "{function} opens the data path {opens} times; while its exclusive lock is held \
             every extra handle is denied on Windows (ERROR_LOCK_VIOLATION), which failed \
             every embedded write there. Thread the locked handle through instead."
        );
        assert!(
            !body.contains("File::open("),
            "{function} must not take a second read handle to the locked file"
        );
        assert!(
            body.contains("checkpoint_file(")
                || (body.contains("open_inner_with_file(") && body.contains("scan_wal_with_file(")),
            "{function} must read through the locked handle"
        );
    }
    let shared =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/embedded.rs"))
            .expect("read shared publication algorithms");
    assert!(!shared.contains("File::open("));
    assert!(!shared.contains("OpenOptions::"));
}

fn rdst_image(fill: u8, len: usize) -> Vec<u8> {
    let mut image = b"RDST".to_vec();
    image.resize(len, fill);
    image
}

/// Every checkpoint used to place its image past the end of the file and never
/// reuse the space, so a store grew by a full image on every open/close cycle
/// (a 34 MB dataset reached 7.4 GB). Space no superblock copy names must be
/// reused, while the image the fallback copy names must survive.
#[test]
fn repeated_checkpoints_reuse_space_instead_of_growing_the_file() {
    let dir = temp_dir("checkpoint_reuse");
    let path = dir.path().join("data.rdb");
    const IMAGE: usize = 256 * 1024;
    let created =
        EmbeddedRdbArtifact::create_with_snapshot(&path, &rdst_image(0, IMAGE)).expect("create");
    let base = created.manifest.wal_region_offset + created.manifest.wal_region_bytes;

    for round in 1..=40u8 {
        let open = EmbeddedRdbArtifact::write_snapshot(&path, &rdst_image(round, IMAGE))
            .expect("checkpoint");
        assert_eq!(
            EmbeddedRdbArtifact::read_snapshot(&open)
                .expect("read")
                .unwrap(),
            rdst_image(round, IMAGE)
        );
        if round % 3 == 0 {
            EmbeddedRdbArtifact::append_wal_payloads(&path, &[vec![round]]).expect("append");
        }
        let len = fs::metadata(&path).expect("metadata").len();
        assert!(
            len <= base + 3 * IMAGE as u64 + 3 * 4096,
            "round {round}: file is {len} bytes, more than three images past the WAL region"
        );
    }

    let reopened = EmbeddedRdbArtifact::open(&path).expect("reopen");
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&reopened)
            .expect("read")
            .unwrap(),
        rdst_image(40, IMAGE)
    );
}

#[test]
fn a_reused_checkpoint_slot_keeps_the_fallback_image_intact() {
    let dir = temp_dir("checkpoint_reuse_fallback");
    let path = dir.path().join("data.rdb");
    const IMAGE: usize = 64 * 1024;
    EmbeddedRdbArtifact::create_with_snapshot(&path, &rdst_image(1, IMAGE)).expect("create");
    EmbeddedRdbArtifact::write_snapshot(&path, &rdst_image(2, IMAGE)).expect("checkpoint 2");
    let latest =
        EmbeddedRdbArtifact::write_snapshot(&path, &rdst_image(3, IMAGE)).expect("checkpoint 3");

    // Tear the newest superblock: open must fall back to image 2, which the
    // third checkpoint was not allowed to overwrite.
    let newer_copy_offset = if latest.selected_superblock.copy_index == 0 {
        EMBEDDED_RDB_SUPERBLOCK_0_OFFSET
    } else {
        EMBEDDED_RDB_SUPERBLOCK_1_OFFSET
    };
    rot_bit(&path, newer_copy_offset + 64);
    let recovered = EmbeddedRdbArtifact::open(&path).expect("fallback");
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&recovered)
            .expect("read")
            .unwrap(),
        rdst_image(2, IMAGE)
    );
}

#[test]
fn a_second_writer_lock_on_the_same_store_is_refused_until_released() {
    let dir = temp_dir("writer_lock");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create");

    let first = reddb_file::EmbeddedRdbWriterLock::acquire(&path).expect("first writer");
    let err = match reddb_file::EmbeddedRdbWriterLock::acquire(&path) {
        Ok(_) => panic!("a second writer must not acquire a held store"),
        Err(err) => err.to_string(),
    };
    assert!(err.contains("already open for writing"), "{err}");

    drop(first);
    assert_eq!(
        artifact_names(dir.path()),
        vec!["data.rdb"],
        "a closed store is one operator-visible artifact"
    );
    let _second = reddb_file::EmbeddedRdbWriterLock::acquire(&path).expect("reacquire");
}

/// Closing a store checkpointed the same unchanged image two or three times,
/// each a full write plus fsyncs. An identical image over an empty WAL is
/// already durable and must not be republished; any real change still is.
#[test]
fn checkpointing_an_unchanged_image_over_an_empty_wal_writes_nothing() {
    let dir = temp_dir("checkpoint_unchanged");
    let path = dir.path().join("data.rdb");
    let image = rdst_image(7, 64 * 1024);
    EmbeddedRdbArtifact::create(&path).expect("create");
    let published = EmbeddedRdbArtifact::write_snapshot(&path, &image).expect("checkpoint");
    let bytes_before = fs::read(&path).expect("read artifact");

    let again = EmbeddedRdbArtifact::write_snapshot(&path, &image).expect("same checkpoint");
    assert_eq!(
        again.selected_superblock.generation,
        published.selected_superblock.generation
    );
    assert_eq!(fs::read(&path).expect("read artifact"), bytes_before);

    // Same length and a different byte: must publish.
    let mut changed = image.clone();
    changed[1024] ^= 0xFF;
    let republished = EmbeddedRdbArtifact::write_snapshot(&path, &changed).expect("changed");
    assert!(republished.selected_superblock.generation > published.selected_superblock.generation);
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&republished)
            .expect("read")
            .unwrap(),
        changed
    );

    // Live WAL frames must be folded even when the image bytes are unchanged.
    EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"pending".to_vec()]).expect("append");
    let folded = EmbeddedRdbArtifact::write_snapshot(&path, &changed).expect("fold wal");
    assert_eq!(folded.manifest.wal_live_bytes, 0);
    assert!(EmbeddedRdbArtifact::read_wal_payloads(&folded)
        .expect("read wal")
        .is_empty());
}

#[test]
fn readers_wait_for_an_exclusive_publication_on_another_handle() {
    use fs2::FileExt;
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("read-publication.rdb");
    EmbeddedRdbArtifact::create(&path).expect("artifact");
    let writer = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("writer");
    writer.lock_exclusive().expect("publication lock");
    let (sent, received) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        sent.send(EmbeddedRdbArtifact::open(path))
            .expect("send result")
    });
    let early = received.recv_timeout(std::time::Duration::from_millis(100));
    FileExt::unlock(&writer).expect("unlock");
    thread.join().expect("reader completes after unlock");
    assert!(
        matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
        "read must wait for publication: {early:?}"
    );
    received
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("reader result")
        .expect("coherent artifact");
}

#[cfg(windows)]
#[test]
fn windows_writer_validates_under_an_uninterrupted_share_reservation() {
    let dir = temp_dir("win-guarded-snapshot");
    let path = dir.path().join("db.rdb");
    let alias = dir.path().join("alias.rdb");
    let initial =
        EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-original").expect("create");
    fs::hard_link(&path, &alias).expect("hardlink");
    let writer = reddb_file::EmbeddedRdbWriterLock::acquire(&path).expect("writer");
    let append = || EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"commit".to_vec()]);
    let write = || OpenOptions::new().write(true).open(&alias);
    let offset = initial.manifest.snapshot_offset + 5;

    // A pre-existing raw writer prevents the reservation. Each append must
    // check the bytes, even if the size and selected superblock are unchanged.
    let external = write().expect("external write handle");
    let first = append().expect("full validation");
    rot_bit(&alias, offset);
    assert!(append()
        .expect_err("corrupt cold append")
        .to_string()
        .contains("snapshot zone"));
    assert_eq!(
        EmbeddedRdbArtifact::open_strict_manifest(&path).expect("root"),
        first
    );
    rot_bit(&alias, offset);
    drop(external);
    let warm = append().expect("establish protected validation");
    assert_eq!(
        write().expect_err("protected file").raw_os_error(),
        Some(32)
    );
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&warm)
            .expect("WAL")
            .len(),
        2
    );

    // A capacity rejection happens before any write, so the same handle
    // must still exclude other writers and the published root must be intact.
    let too_large = vec![0; warm.manifest.wal_region_bytes as usize + 1];
    EmbeddedRdbArtifact::append_wal_payloads(&path, &[too_large]).expect_err("WAL full");
    assert_eq!(
        write().expect_err("still protected").raw_os_error(),
        Some(32)
    );
    assert_eq!(
        EmbeddedRdbArtifact::open_strict_manifest(&path).expect("root"),
        warm
    );
    drop(writer);
    rot_bit(&alias, offset);
    let writer = reddb_file::EmbeddedRdbWriterLock::acquire(&path).expect("reacquire writer");
    assert!(append().is_err());
    assert_eq!(
        EmbeddedRdbArtifact::open_strict_manifest(&path).expect("root"),
        warm
    );
    rot_bit(&alias, offset);
    append().expect("establish new proof");
    EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-checkpoint").expect("checkpoint");
    let after = append().expect("post-checkpoint revalidation");
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&after)
            .expect("snapshot")
            .as_deref(),
        Some(&b"RDST-checkpoint"[..])
    );
    assert_eq!(
        write()
            .expect_err("reservation re-established")
            .raw_os_error(),
        Some(32)
    );
    drop(writer);
    rot_bit(&path, after.manifest.snapshot_offset + 5);
    EmbeddedRdbArtifact::open(&path).expect_err("reopen still checks snapshot");
}

#[cfg(windows)]
#[test]
fn windows_writer_rejects_a_replaced_path_with_identical_roots() {
    let dir = temp_dir("win-replaced-proof");
    let path = dir.path().join("db.rdb");
    let replacement = dir.path().join("other.rdb");
    EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-image").expect("create");
    let _writer = reddb_file::EmbeddedRdbWriterLock::acquire(&path).expect("writer");
    let warm = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"ack".to_vec()]).expect("warm");
    fs::copy(&path, &replacement).expect("same roots");
    fs::rename(&replacement, &path).expect("replace");
    EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"wrong".to_vec()])
        .expect_err("different file");
    EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-wrong").expect_err("different file");
    assert_eq!(
        EmbeddedRdbArtifact::open(&path).expect("unmodified replacement"),
        warm
    );
}

#[cfg(windows)]
#[test]
fn writable_mapped_view_prevents_snapshot_reuse_after_its_handles_close() {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Memory::{
        CreateFileMappingW, MapViewOfFile, UnmapViewOfFile, FILE_MAP_WRITE, PAGE_READWRITE,
    };
    let dir = temp_dir("win-mapped-snapshot");
    let path = dir.path().join("db.rdb");
    let open = EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-mapped").expect("create");
    let _guard = reddb_file::EmbeddedRdbWriterLock::acquire(&path).expect("writer");
    let source = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("map source");
    // SAFETY: source is an open read/write file. Zero size maps its current length.
    let mapping = unsafe {
        CreateFileMappingW(
            source.as_raw_handle(),
            std::ptr::null(),
            PAGE_READWRITE,
            0,
            0,
            std::ptr::null(),
        )
    };
    assert!(!mapping.is_null());
    // SAFETY: the mapping is writable and stays live while constructing the view.
    let view = unsafe { MapViewOfFile(mapping, FILE_MAP_WRITE, 0, 0, 0) };
    assert!(!view.Value.is_null());
    // SAFETY: the view holds a section reference independently of these handles.
    unsafe {
        CloseHandle(mapping);
    }
    drop(source);
    let first =
        EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"first".to_vec()]).expect("cold append");
    // SAFETY: the snapshot has ten bytes, the whole file is mapped and no
    // append runs during this single-threaded corruption injection.
    unsafe {
        *view
            .Value
            .cast::<u8>()
            .add(open.manifest.snapshot_offset as usize + 5) ^= 1;
    }
    let result = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"bad".to_vec()]);
    // SAFETY: this is the same still-live view; it is never accessed again.
    unsafe {
        UnmapViewOfFile(view);
    }
    assert!(result
        .expect_err("mapping must prevent reuse")
        .to_string()
        .contains("snapshot zone"));
    assert_eq!(
        EmbeddedRdbArtifact::open_strict_manifest(&path).expect("unchanged root"),
        first
    );
}
