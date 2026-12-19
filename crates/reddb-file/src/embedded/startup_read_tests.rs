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
fn validated_append_refuses_to_acknowledge_a_lost_root_write() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("lost-root.rdb");
    let open = EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-intact").expect("create");
    let mut file = CountingFile {
        file: std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("open"),
        bytes_read: 0,
        discard_superblock: true,
    };
    let scan = WalScan {
        next_sequence: 1,
        ..WalScan::default()
    };
    let attempt = append_file(
        &mut file,
        &path,
        &[b"lost".to_vec()],
        open,
        scan,
        true,
        false,
    );
    assert!(matches!(attempt, Err(RdbFileError::InvalidOperation(_))));
    let recovered = EmbeddedRdbArtifact::open(&path).expect("old root");
    assert!(EmbeddedRdbArtifact::read_wal_payloads(&recovered)
        .expect("wal")
        .is_empty());
}

#[test]
fn encode_wal_frame_combined_crc_matches_full_frame_crc() {
    for (seq, prev_crc, payload) in [
        (1u64, 0u32, Vec::new()),
        (2, 0x1234_5678, vec![0xAB]),
        (3, 0xDEAD_BEEF, b"embedded single-pass crc combine".to_vec()),
        (4, 0xCAFE_BABE, vec![0x5A; 4096]),
        (
            5,
            0xFFFF_FFFF,
            (0..131_072).map(|i| (i % 251) as u8).collect(),
        ),
    ] {
        let (frame, combined_crc) =
            encode_wal_frame(seq, prev_crc, &payload).expect("encode_wal_frame");
        assert_eq!(
            combined_crc,
            crc32(&frame),
            "combined frame CRC mismatch for payload len {}",
            payload.len()
        );
    }
}
