use super::*;
use std::io::{self, Read, Seek, Write};

struct CountingFile {
    file: std::fs::File,
    bytes_read: u64,
    discard_superblock: bool,
}

impl VfsFile for CountingFile {
    fn try_clone(&self) -> io::Result<Self> {
        Err(io::ErrorKind::Unsupported.into())
    }
    fn file_len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.discard_superblock && bytes.starts_with(SUPERBLOCK_MAGIC) {
            return Ok(());
        }
        self.file.write_all(bytes)
    }
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let count = self.file.read(bytes)?;
        self.bytes_read += count as u64;
        Ok(count)
    }
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.file.seek(pos)
    }
    fn sync_all(&self) -> io::Result<()> {
        self.file.sync_all()
    }
}

#[test]
fn opening_embedded_snapshot_reads_its_bytes_once() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("snapshot.rdb");
    let mut snapshot = vec![42u8; 8 * 1024 * 1024];
    snapshot[..4].copy_from_slice(b"RDST");
    EmbeddedRdbArtifact::create_with_snapshot(&path, &snapshot).unwrap();
    let mut file = CountingFile {
        file: std::fs::File::open(&path).unwrap(),
        bytes_read: 0,
        discard_superblock: false,
    };
    let (_, loaded) = EmbeddedRdbArtifact::open_inner_with_snapshot(&mut file, &path).unwrap();
    assert_eq!(loaded.as_deref(), Some(snapshot.as_slice()));
    eprintln!(
        "embedded startup: snapshot_bytes={} read_bytes={}",
        snapshot.len(),
        file.bytes_read
    );
    assert!(
        file.bytes_read <= snapshot.len() as u64 + 128 * 1024,
        "embedded open read {} bytes for a {}-byte snapshot",
        file.bytes_read,
        snapshot.len()
    );
}

#[test]
fn unchanged_checkpoint_validates_the_published_image_once() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("snapshot.rdb");
    let mut snapshot = vec![42; 8 * 1024 * 1024];
    snapshot[..4].copy_from_slice(b"RDST");
    let before = EmbeddedRdbArtifact::create_with_snapshot(&path, &snapshot).unwrap();
    let mut file = CountingFile {
        file: std::fs::File::open(&path).unwrap(),
        bytes_read: 0,
        discard_superblock: false,
    };
    let after = checkpoint_file(&mut file, &path, &snapshot, 0).unwrap();
    assert_eq!(after.selected_superblock, before.selected_superblock);
    assert!(
        file.bytes_read <= snapshot.len() as u64 + 128 * 1024,
        "read {} bytes for a {}-byte checkpoint",
        file.bytes_read,
        snapshot.len()
    );
}

#[test]
fn v3_single_barrier_append_never_rewrites_superblock_and_fences_checkpoints() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("single-barrier.rdb");
    let created = EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-intact").expect("create");
    let initial_sb_bytes = std::fs::read(&path).expect("read initial")[..8192].to_vec();

    // Multiple V3 appends must leave both superblock copies completely untouched
    // on disk (zero 4 KiB superblock rewrites, 1 sync barrier per append).
    let mut open = created;
    for i in 0..8u8 {
        let mut file = CountingFile {
            file: std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .expect("open"),
            bytes_read: 0,
            discard_superblock: true,
        };
        let scan =
            scan_wal_with_file_mode(&mut file, &open, open.manifest.wal_region_offset, false)
                .expect("scan");
        let published = append_file(&mut file, &path, &[vec![i; 64]], open, scan, true, true)
            .expect("v3 single-barrier append succeeds without superblock write");
        open = published.open;
    }

    let after_sb_bytes = std::fs::read(&path).expect("read after")[..8192].to_vec();
    assert_eq!(
        after_sb_bytes, initial_sb_bytes,
        "V3 single-barrier WAL appends must not overwrite superblock bytes"
    );

    let reopened = EmbeddedRdbArtifact::open(&path).expect("reopen");
    let recovered = EmbeddedRdbArtifact::read_wal_payloads(&reopened).expect("read wal");
    assert_eq!(recovered.len(), 8);
    assert_eq!(recovered[0], vec![0u8; 64]);
    assert_eq!(recovered[7], vec![7u8; 64]);

    // Checkpoint advances generation; stale V3 frames from prior generation in
    // the circular WAL ring must never be replayed.
    let checkpointed =
        EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-gen2").expect("checkpoint");
    assert!(checkpointed.selected_superblock.generation > reopened.selected_superblock.generation);
    assert!(EmbeddedRdbArtifact::read_wal_payloads(&checkpointed)
        .expect("post-checkpoint wal")
        .is_empty());
}

#[test]
fn v2_legacy_embedded_wal_recovers_and_upgrades_to_v3_seamlessly() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("legacy-v2.rdb");
    let created = EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-v2").expect("create");

    // Hand-craft a V2 36-byte header WAL frame and publish it in the alternate
    // superblock copy (matching pre-Wave-5B V2 files on disk).
    let payload = b"legacy-v2-record";
    let mut v2_frame = Vec::with_capacity(WAL_FRAME_V2_HEADER_BYTES + payload.len());
    v2_frame.extend_from_slice(WAL_FRAME_MAGIC);
    v2_frame.extend_from_slice(&WAL_FRAME_VERSION_V2.to_le_bytes());
    v2_frame.extend_from_slice(&(WAL_FRAME_V2_HEADER_BYTES as u16).to_le_bytes());
    v2_frame.extend_from_slice(&1u64.to_le_bytes());
    v2_frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    v2_frame.extend_from_slice(&crc32(payload).to_le_bytes());
    v2_frame.extend_from_slice(&0u32.to_le_bytes());
    let header_crc = crc32(&v2_frame);
    v2_frame.extend_from_slice(&header_crc.to_le_bytes());
    v2_frame.extend_from_slice(payload);

    let mut raw = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("open");
    raw.seek(SeekFrom::Start(created.manifest.wal_region_offset))
        .expect("seek wal");
    raw.write_all(&v2_frame).expect("write v2 frame");
    let next_sb = EmbeddedRdbSuperblock {
        copy_index: 0,
        generation: created.selected_superblock.generation + 1,
        wal_live_bytes: v2_frame.len() as u64,
        wal_recovery_boundary: created.manifest.wal_region_offset + v2_frame.len() as u64,
        checksum: 0,
        ..created.selected_superblock
    };
    EmbeddedRdbArtifact::write_superblock_copy(&mut raw, &next_sb).expect("write v2 sb");
    raw.sync_all().expect("sync");
    drop(raw);

    let opened = EmbeddedRdbArtifact::open(&path).expect("open v2 file");
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&opened).expect("read v2 wal"),
        vec![payload.to_vec()]
    );

    // Appending a V3 single-barrier frame on top of the V2 prefix chains cleanly.
    let upgraded = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"v3-followup".to_vec()])
        .expect("append v3 on v2");
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&upgraded).expect("read v2+v3 wal"),
        vec![payload.to_vec(), b"v3-followup".to_vec()]
    );
}

#[test]
fn append_wal_frame_combined_crc_matches_full_frame_crc() {
    for (base_gen, seq, prev_crc, payload) in [
        (2u64, 1u64, 0u32, Vec::new()),
        (2, 2, 0x1234_5678, vec![0xAB]),
        (
            3,
            3,
            0xDEAD_BEEF,
            b"embedded single-pass crc combine".to_vec(),
        ),
        (4, 4, 0xCAFE_BABE, vec![0x5A; 4096]),
        (
            5,
            5,
            0xFFFF_FFFF,
            (0..131_072).map(|i| (i % 251) as u8).collect(),
        ),
    ] {
        let mut frame = Vec::new();
        let combined_crc = append_wal_frame(&mut frame, base_gen, seq, prev_crc, |out| {
            out.extend_from_slice(&payload);
            let mut hash = crc32fast::Hasher::new();
            hash.update(&payload);
            Ok(hash)
        })
        .expect("append_wal_frame");
        assert_eq!(
            combined_crc,
            crc32(&frame),
            "combined frame CRC mismatch for payload len {}",
            payload.len()
        );
    }
}
