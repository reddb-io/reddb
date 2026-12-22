use std::cell::RefCell;
use std::io::{self, SeekFrom};
use std::rc::Rc;

use reddb_file::{
    decode_store_wal_tx_batch_slices, encode_store_wal_action_frame, encode_store_wal_tx_batch,
    EmbeddedRdbArtifact, EmbeddedRdbFile, OpenMode, StdVfs, StoreWalActionFrame, Vfs, VfsFile,
};

#[test]
fn portable_and_native_share_snapshots_and_wal_in_both_directions() {
    let directory = tempfile::tempdir().expect("test directory");
    let path = directory.path().join("portable.rdb");
    let file = std::fs::File::create(&path).expect("empty file");
    drop(file);
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("file");
    let mut portable = EmbeddedRdbFile::create(file, &path, b"RDSTfirst", 123).expect("create");
    portable
        .append_wal_payloads(&[
            b"first transaction".to_vec(),
            b"second transaction".to_vec(),
        ])
        .expect("append");
    drop(portable);

    let native = EmbeddedRdbArtifact::open(&path).expect("native open");
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&native).expect("snapshot"),
        Some(b"RDSTfirst".to_vec())
    );
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&native).expect("WAL"),
        vec![
            b"first transaction".to_vec(),
            b"second transaction".to_vec()
        ]
    );
    EmbeddedRdbArtifact::write_snapshot(&path, b"RDSTcheckpoint").expect("native checkpoint");
    EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"native transaction".to_vec()])
        .expect("native append");

    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("file");
    let mut portable = EmbeddedRdbFile::open(file, &path).expect("portable reopen");
    assert_eq!(
        portable.read_snapshot().expect("snapshot"),
        Some(b"RDSTcheckpoint".to_vec())
    );
    assert_eq!(
        portable.read_wal_payloads().expect("WAL"),
        vec![b"native transaction".to_vec()]
    );
    portable
        .write_snapshot(b"RDSTportable checkpoint", 128 * 1024)
        .expect("portable checkpoint");
    drop(portable);
    let native = EmbeddedRdbArtifact::open(&path).expect("native reopen");
    assert_eq!(native.manifest.wal_region_bytes, 128 * 1024);
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&native).expect("snapshot"),
        Some(b"RDSTportable checkpoint".to_vec())
    );
    assert!(EmbeddedRdbArtifact::read_wal_payloads(&native)
        .expect("WAL")
        .is_empty());
}

#[derive(Default)]
struct Image {
    bytes: Vec<u8>,
    durable: Vec<u8>,
    operations: usize,
    fail_at: Option<usize>,
}

impl Image {
    fn operation(&mut self) -> io::Result<()> {
        self.operations += 1;
        if self.fail_at == Some(self.operations) {
            return Err(io::Error::other("injected I/O failure"));
        }
        Ok(())
    }

    fn crash(&mut self) {
        self.bytes = self.durable.clone();
        self.fail_at = None;
    }
}

struct MemoryFile {
    image: Rc<RefCell<Image>>,
    position: u64,
}

impl MemoryFile {
    fn new(image: &Rc<RefCell<Image>>) -> Self {
        Self {
            image: Rc::clone(image),
            position: 0,
        }
    }
}

impl VfsFile for MemoryFile {
    fn try_clone(&self) -> io::Result<Self> {
        Err(io::ErrorKind::Unsupported.into())
    }
    fn file_len(&self) -> io::Result<u64> {
        Ok(self.image.borrow().bytes.len() as u64)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut image = self.image.borrow_mut();
        image.operation()?;
        image
            .bytes
            .resize(usize::try_from(len).expect("test file size"), 0);
        Ok(())
    }
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut image = self.image.borrow_mut();
        image.operation()?;
        let start = usize::try_from(self.position).expect("test offset");
        let end = start + bytes.len();
        if end > image.bytes.len() {
            image.bytes.resize(end, 0);
        }
        image.bytes[start..end].copy_from_slice(bytes);
        self.position = end as u64;
        Ok(())
    }
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let image = self.image.borrow();
        let start = usize::try_from(self.position).expect("test offset");
        // Exercise the default read_exact loop rather than full reads only.
        let count = bytes
            .len()
            .min(37)
            .min(image.bytes.len().saturating_sub(start));
        if count > 0 {
            bytes[..count].copy_from_slice(&image.bytes[start..start + count]);
        }
        self.position += count as u64;
        Ok(count)
    }
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.position = match position {
            SeekFrom::Start(offset) => offset,
            SeekFrom::Current(offset) => self
                .position
                .checked_add_signed(offset)
                .ok_or(io::ErrorKind::InvalidInput)?,
            SeekFrom::End(offset) => self
                .file_len()?
                .checked_add_signed(offset)
                .ok_or(io::ErrorKind::InvalidInput)?,
        };
        Ok(self.position)
    }
    fn sync_all(&self) -> io::Result<()> {
        let mut image = self.image.borrow_mut();
        image.operation()?;
        image.durable = image.bytes.clone();
        Ok(())
    }
}

fn seeded_file() -> (Rc<RefCell<Image>>, EmbeddedRdbFile<MemoryFile>) {
    let image = Rc::new(RefCell::new(Image::default()));
    let mut file = EmbeddedRdbFile::create(MemoryFile::new(&image), "memory.rdb", b"RDSTbase", 1)
        .expect("create");
    file.append_wal_payloads(&[b"acknowledged".to_vec()])
        .expect("seed append");
    image.borrow_mut().operations = 0;
    (image, file)
}

#[test]
fn append_failure_at_each_write_or_barrier_preserves_acknowledged_data() {
    let (successful, mut file) = seeded_file();
    file.append_wal_payloads(&[b"pending A".to_vec(), b"pending B".to_vec()])
        .expect("append");
    let operations = successful.borrow().operations;
    assert!(operations >= 2);

    for failure in 1..=operations {
        let (image, mut file) = seeded_file();
        image.borrow_mut().fail_at = Some(failure);
        assert!(file
            .append_wal_payloads(&[b"pending A".to_vec(), b"pending B".to_vec()])
            .is_err());
        assert!(file
            .append_wal_payloads(&[b"unsafe retry".to_vec()])
            .is_err());
        drop(file);
        image.borrow_mut().crash();
        let mut recovered =
            EmbeddedRdbFile::open(MemoryFile::new(&image), "memory.rdb").expect("recover");
        assert_eq!(
            recovered.read_snapshot().expect("snapshot"),
            Some(b"RDSTbase".to_vec())
        );
        assert_eq!(
            recovered.read_wal_payloads().expect("WAL"),
            vec![b"acknowledged".to_vec()],
            "failure {failure}"
        );
    }
}

#[test]
fn checkpoint_failure_at_each_write_or_barrier_preserves_previous_root_and_wal() {
    let (successful, mut file) = seeded_file();
    file.write_snapshot(b"RDSTnew image", 0)
        .expect("checkpoint");
    let operations = successful.borrow().operations;
    assert!(operations >= 6);

    for failure in 1..=operations {
        let (image, mut file) = seeded_file();
        image.borrow_mut().fail_at = Some(failure);
        assert!(file.write_snapshot(b"RDSTnew image", 0).is_err());
        assert!(file.read_snapshot().is_err());
        drop(file);
        image.borrow_mut().crash();
        let mut recovered =
            EmbeddedRdbFile::open(MemoryFile::new(&image), "memory.rdb").expect("recover");
        assert_eq!(
            recovered.read_snapshot().expect("snapshot"),
            Some(b"RDSTbase".to_vec()),
            "failure {failure}"
        );
        assert_eq!(
            recovered.read_wal_payloads().expect("WAL"),
            vec![b"acknowledged".to_vec()]
        );
    }
}

#[test]
fn creating_over_an_existing_file_does_not_destroy_it() {
    let (image, file) = seeded_file();
    drop(file);
    let before = image.borrow().bytes.clone();
    assert!(EmbeddedRdbFile::create(MemoryFile::new(&image), "memory.rdb", &[], 0).is_err());
    assert_eq!(image.borrow().bytes, before);
}

#[test]
fn invalid_checkpoint_input_does_not_publish_or_invalidate_the_handle() {
    let (image, mut file) = seeded_file();
    let before = image.borrow().bytes.clone();
    for invalid in [b"SQL instead of a native snapshot".as_slice(), b"RDS"] {
        assert!(file.write_snapshot(invalid, 0).is_err());
        assert_eq!(image.borrow().bytes, before);
        assert_eq!(
            file.read_wal_payloads().expect("unchanged WAL"),
            vec![b"acknowledged".to_vec()]
        );
    }
}

const PAGE: usize = 4096;
const FRAME_HEADER: usize = 44;

/// Neighbouring pages differ, so a page that never reached the disk shows.
fn value(len: usize) -> Vec<u8> {
    (0..len as u64)
        .map(|index| (index.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 56) as u8)
        .collect()
}

/// A closed file holding `commits`, each one confirmed on its own.
fn file_with(commits: &[Vec<u8>]) -> Vec<u8> {
    let image = Rc::new(RefCell::new(Image::default()));
    let mut file = EmbeddedRdbFile::create(MemoryFile::new(&image), "memory.rdb", b"RDSTbase", 1)
        .expect("create");
    for commit in commits {
        file.append_wal_payloads(std::slice::from_ref(commit))
            .expect("confirmed commit");
    }
    drop(file);
    let bytes = image.borrow().durable.clone();
    bytes
}

fn open_bytes(bytes: Vec<u8>) -> Result<EmbeddedRdbFile<MemoryFile>, reddb_file::RdbFileError> {
    let image = Rc::new(RefCell::new(Image {
        bytes,
        ..Image::default()
    }));
    EmbeddedRdbFile::open(MemoryFile::new(&image), "memory.rdb")
}

fn wal_offset(bytes: &[u8]) -> usize {
    let state = open_bytes(bytes.to_vec())
        .expect("intact file")
        .state()
        .expect("state");
    usize::try_from(state.manifest.wal_region_offset).expect("offset")
}

#[test]
fn every_set_of_pages_left_by_an_interrupted_commit_recovers() {
    let directory = tempfile::tempdir().expect("directory");
    let after = b"after recovery".to_vec();
    // The later cases split the header of the interrupted frame between two
    // pages: after its generation, and after its sequence number.
    for confirmed_len in [12, PAGE - 20 - FRAME_HEADER, PAGE - 30 - FRAME_HEADER] {
        let confirmed = value(confirmed_len);
        let interrupted = value(3 * PAGE + 100);
        let old = file_with(std::slice::from_ref(&confirmed));
        let new = file_with(&[confirmed.clone(), interrupted.clone()]);
        assert_eq!(old.len(), new.len(), "the WAL region is preallocated");
        let end = wal_offset(&old) + FRAME_HEADER + confirmed_len;
        let pages: Vec<usize> = (0..new.len())
            .step_by(PAGE)
            .filter(|&at| {
                old[at..(at + PAGE).min(old.len())] != new[at..(at + PAGE).min(new.len())]
            })
            .collect();
        assert!(pages.len() >= 4, "{pages:?}");

        for written in 0..1_u32 << pages.len() {
            let mut bytes = old.clone();
            for (bit, &at) in pages.iter().enumerate() {
                if written & (1 << bit) != 0 {
                    let page = at..(at + PAGE).min(new.len());
                    bytes[page.clone()].copy_from_slice(&new[page]);
                }
            }
            let context = format!("confirmed {confirmed_len}, pages {written:b}");
            let complete = bytes == new;
            // Magic, version, lengths, generation and sequence: 28 bytes.
            let recognizable = bytes[end..end + 28] == new[end..end + 28];
            let mut expected = vec![confirmed.clone()];
            if complete {
                expected.push(interrupted.clone());
            }

            let image = Rc::new(RefCell::new(Image {
                bytes: bytes.clone(),
                ..Image::default()
            }));
            let mut portable = EmbeddedRdbFile::open(MemoryFile::new(&image), "memory.rdb")
                .unwrap_or_else(|error| panic!("{context}: {error}"));
            let ignored = portable.state().expect("state").ignored_wal_tail;
            assert_eq!(ignored.is_some(), recognizable && !complete, "{context}");
            if let Some(tail) = ignored {
                assert_eq!(
                    (tail.file_offset, tail.sequence),
                    (end as u64, 2),
                    "{context}"
                );
            }
            assert_eq!(
                portable.read_wal_payloads().expect("WAL"),
                expected,
                "{context}"
            );

            let path = directory
                .path()
                .join(format!("{confirmed_len}-{written}.rdb"));
            std::fs::write(&path, &bytes).expect("native copy");
            let native = EmbeddedRdbArtifact::open(&path).expect("native open");
            assert_eq!(native.ignored_wal_tail, ignored, "{context}");
            let appended =
                EmbeddedRdbArtifact::append_wal_payloads(&path, std::slice::from_ref(&after))
                    .unwrap_or_else(|error| panic!("native append, {context}: {error}"));
            assert_eq!(appended.ignored_wal_tail, None, "{context}");

            expected.push(after.clone());
            portable
                .append_wal_payloads(std::slice::from_ref(&after))
                .expect("portable append");
            drop(portable);
            let mut portable = EmbeddedRdbFile::open(MemoryFile::new(&image), "memory.rdb")
                .expect("portable reopen");
            assert_eq!(portable.state().expect("state").ignored_wal_tail, None);
            assert_eq!(
                portable.read_wal_payloads().expect("WAL"),
                expected,
                "{context}"
            );
            let native = EmbeddedRdbArtifact::open(&path).expect("native reopen");
            assert_eq!(native.ignored_wal_tail, None, "{context}");
            assert_eq!(
                EmbeddedRdbArtifact::read_wal_payloads(&native).expect("WAL"),
                expected,
                "{context}"
            );
        }
    }
}

#[test]
fn damage_before_a_complete_commit_is_refused_without_changing_the_file() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("native.rdb");
    let commits = [value(500), value(700), value(900)];
    let intact = file_with(&commits);
    let first = wal_offset(&intact);
    let second = first + FRAME_HEADER + commits[0].len();
    for (name, at) in [
        ("payload of the first commit", first + FRAME_HEADER + 10),
        ("payload length of the first commit", first + 28),
        ("payload of the second commit", second + FRAME_HEADER + 10),
        ("header checksum of the second commit", second + 40),
    ] {
        let mut bytes = intact.clone();
        bytes[at] ^= 0xFF;
        let error = open_bytes(bytes.clone())
            .err()
            .unwrap_or_else(|| panic!("{name}: opened over damaged commits"))
            .to_string();
        assert!(
            error.contains("wal zone of memory.rdb failed validation"),
            "{error}"
        );
        assert!(
            error.contains("red salvage --source \"memory.rdb\" --destination recovered.rdb"),
            "{error}"
        );

        std::fs::write(&path, &bytes).expect("native copy");
        assert!(
            EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"new".to_vec()]).is_err(),
            "{name}: an append would destroy the commits after the damage"
        );
        assert_eq!(std::fs::read(&path).expect("native copy"), bytes, "{name}");
    }
}

#[test]
fn damage_in_the_last_commit_is_reported_and_keeps_every_earlier_commit() {
    let commits = [value(500), value(700)];
    let mut bytes = file_with(&commits);
    let last = wal_offset(&bytes) + FRAME_HEADER + commits[0].len();
    bytes[last + FRAME_HEADER + 10] ^= 0xFF;
    let mut file = open_bytes(bytes).expect("open");
    assert_eq!(
        file.read_wal_payloads().expect("WAL"),
        vec![commits[0].clone()]
    );
    let tail = file
        .state()
        .expect("state")
        .ignored_wal_tail
        .expect("the ignored commit is reported");
    assert_eq!((tail.file_offset, tail.sequence), (last as u64, 2));
    let message = tail.to_string();
    assert!(
        message.contains(&format!(
            "the last commit (sequence 2) is damaged at file offset {last} and was dropped"
        )),
        "{message}"
    );
}

#[test]
fn damage_inside_the_published_log_length_is_refused() {
    // Files written before the single-barrier WAL name the length of the log in
    // the superblock, so even their last commit is known to be confirmed.
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("published.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create");
    let commits = [value(500), value(700)];
    let state = EmbeddedRdbArtifact::append_wal_payloads(&path, &commits).expect("commits");
    let mut superblock = state.selected_superblock;
    superblock.wal_live_bytes = state.manifest.wal_live_bytes;
    superblock.wal_recovery_boundary = state.manifest.wal_recovery_boundary;
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("file");
    EmbeddedRdbArtifact::write_superblock_copy(&mut file, &superblock).expect("superblock");
    drop(file);
    let intact = std::fs::read(&path).expect("bytes");
    let open = EmbeddedRdbArtifact::open(&path).expect("open");
    open.check_wal().expect("intact log");
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&open).expect("WAL"),
        commits
    );

    let first = usize::try_from(state.manifest.wal_region_offset).expect("offset");
    let second = first + FRAME_HEADER + commits[0].len();
    for frame in [first, second] {
        // Even with its first bytes gone, the frame is known to be missing.
        for at in [frame, frame + FRAME_HEADER + 10] {
            let mut bytes = intact.clone();
            bytes[at] ^= 0xFF;
            std::fs::write(&path, &bytes).expect("damage");
            let open = EmbeddedRdbArtifact::open(&path).expect("open");
            assert_eq!(open.wal_damaged_at, Some(frame as u64));
            assert_eq!(open.ignored_wal_tail, None);
            assert!(open.check_wal().is_err());
            assert!(open_bytes(bytes).is_err());
        }
    }
}

#[test]
fn damage_in_a_commit_this_handle_confirmed_is_refused() {
    let (image, mut file) = seeded_file();
    let end = file.state().expect("state").manifest.wal_recovery_boundary;
    image.borrow_mut().bytes[usize::try_from(end).expect("offset") - 1] ^= 0xFF;
    let error = file
        .append_wal_payloads(&[b"next".to_vec()])
        .expect_err("the damaged commit was confirmed");
    assert!(error.to_string().contains("wal zone"), "{error}");
}

#[test]
fn an_append_never_overwrites_a_commit_this_process_confirmed() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("confirmed.rdb");
    EmbeddedRdbArtifact::create(&path).expect("create");
    let commits = [value(500), value(700), value(900)];
    let mut starts = Vec::new();
    for commit in &commits {
        let state = EmbeddedRdbArtifact::append_wal_payloads(&path, std::slice::from_ref(commit))
            .expect("confirmed commit");
        let end = usize::try_from(state.manifest.wal_recovery_boundary).expect("offset");
        starts.push(end - commit.len() - FRAME_HEADER);
    }
    let intact = std::fs::read(&path).expect("bytes");
    for frame in starts {
        // Without its first bytes a frame looks like the unused end of the log.
        for at in [frame, frame + 12, frame + 20, frame + FRAME_HEADER + 10] {
            let mut bytes = intact.clone();
            bytes[at] ^= 0xFF;
            std::fs::write(&path, &bytes).expect("damage");
            let error = EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"next".to_vec()])
                .expect_err("the append would replace a confirmed commit");
            assert!(error.to_string().contains("wal zone"), "{error}");
            assert_eq!(std::fs::read(&path).expect("bytes"), bytes);
        }
    }
    std::fs::write(&path, &intact).expect("repair");
    EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"next".to_vec()]).expect("intact log");
}

#[test]
fn a_damaged_page_full_of_small_commits_is_refused() {
    let commits = vec![vec![7u8]; 300];
    let intact = file_with(&commits);
    let second = wal_offset(&intact) + FRAME_HEADER + 1;
    // The damage starts after the sequence number, in the length, or in the
    // payload, and reaches over many complete headers.
    for at in [28, 40, FRAME_HEADER] {
        let mut bytes = intact.clone();
        bytes[second + at..second + at + PAGE].fill(0);
        let error = open_bytes(bytes)
            .err()
            .unwrap_or_else(|| panic!("{at}: opened over damaged commits"));
        assert!(error.to_string().contains("wal zone"), "{error}");
    }
}

#[test]
fn a_stored_value_that_looks_like_a_later_commit_does_not_lock_the_file() {
    // The value holds a complete frame with the same generation and a higher
    // sequence number, such as a copy of another database would.
    let other = file_with(&[value(8), value(8), value(8), value(8)]);
    let frame = FRAME_HEADER + 8;
    let fourth = wal_offset(&other) + 3 * frame;
    let mut stored = other[fourth..fourth + frame].to_vec();
    stored.extend_from_slice(&value(2 * PAGE));

    let mut bytes = file_with(&[b"confirmed".to_vec(), stored.clone()]);
    let start = wal_offset(&bytes) + FRAME_HEADER + b"confirmed".len();
    let missing = start + FRAME_HEADER + stored.len() - 100;
    bytes[missing..missing + 100].fill(0);
    let mut file = open_bytes(bytes).expect("open");
    assert_eq!(
        file.read_wal_payloads().expect("WAL"),
        vec![b"confirmed".to_vec()]
    );
    assert!(file.state().expect("state").ignored_wal_tail.is_some());
}

#[test]
fn an_older_value_that_looks_like_a_later_commit_does_not_lock_the_file() {
    // The value is stored before a checkpoint, so its bytes are still in the
    // log region when a later commit is interrupted. It holds complete frames
    // of the generation that follows, with sequence numbers that no commit in
    // this region can have.
    let image = Rc::new(RefCell::new(Image::default()));
    let mut file = EmbeddedRdbFile::create(MemoryFile::new(&image), "memory.rdb", b"RDSTbase", 1)
        .expect("create");
    let checkpointed = |file: &mut EmbeddedRdbFile<MemoryFile>| {
        file.write_snapshot(b"RDSTcheckpoint", 64 * 1024)
            .expect("checkpoint")
            .selected_superblock
            .generation
    };
    let generation = checkpointed(&mut file);
    let mut stored = value(PAGE);
    for later in 1..20 {
        for sequence in [2_000, u64::MAX] {
            stored.extend_from_slice(&frame(generation + later, sequence, b"planted"));
        }
    }
    file.append_wal_payloads(&[stored]).expect("stored value");
    let current = checkpointed(&mut file);
    assert!((generation + 1..generation + 20).contains(&current));
    file.append_wal_payloads(&[b"confirmed".to_vec()])
        .expect("confirmed commit");
    let interrupted = file
        .append_wal_payloads(&[value(2 * PAGE)])
        .expect("last commit");
    drop(file);
    let end = usize::try_from(interrupted.manifest.wal_recovery_boundary).expect("offset");
    let start = end - 2 * PAGE - FRAME_HEADER;
    let bytes = image.borrow().durable.clone();
    let planted = frame(current, 2_000, b"planted");
    assert!(
        bytes.windows(planted.len()).any(|window| window == planted),
        "the planted frame must still be in the log region"
    );

    // Either the payload or the end of the header never reached the disk.
    for missing in [start + PAGE..end, start + 28..end] {
        let mut bytes = bytes.clone();
        bytes[missing].fill(0);
        let mut file = open_bytes(bytes).expect("open");
        assert_eq!(
            file.read_wal_payloads().expect("WAL"),
            vec![b"confirmed".to_vec()]
        );
        assert!(file.state().expect("state").ignored_wal_tail.is_some());
    }
}

/// A complete frame that follows a commit with checksum 0.
fn frame(generation: u64, sequence: u64, payload: &[u8]) -> Vec<u8> {
    let mut bytes = b"RDBEWAL1".to_vec();
    bytes.extend_from_slice(&3u16.to_le_bytes());
    bytes.extend_from_slice(&(FRAME_HEADER as u16).to_le_bytes());
    bytes.extend_from_slice(&generation.to_le_bytes());
    bytes.extend_from_slice(&sequence.to_le_bytes());
    bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    let header_crc = crc32fast::hash(&bytes);
    bytes.extend_from_slice(&header_crc.to_le_bytes());
    bytes.extend_from_slice(payload);
    bytes
}

fn action(name_len: usize, seed: u8) -> Vec<u8> {
    encode_store_wal_action_frame(&StoreWalActionFrame::CreateCollection {
        name: value(name_len)
            .into_iter()
            .map(|byte| char::from(b'a' + byte.wrapping_add(seed) % 26))
            .collect(),
    })
    .expect("action")
}

/// Three transactions that one append makes durable, and their actions.
fn batch(name_len: usize) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let actions: Vec<Vec<u8>> = (0..4).map(|seed| action(name_len, seed)).collect();
    let payloads = vec![
        actions[0].clone(),
        encode_store_wal_tx_batch(&actions[1..3]).expect("envelope"),
        actions[3].clone(),
    ];
    (payloads, actions)
}

fn recovered_actions(payloads: &[Vec<u8>]) -> Vec<Vec<u8>> {
    payloads
        .iter()
        .flat_map(|payload| match decode_store_wal_tx_batch_slices(payload) {
            Ok(actions) => actions.into_iter().map(<[u8]>::to_vec).collect(),
            Err(_) => vec![payload.clone()],
        })
        .collect()
}

#[test]
fn one_append_is_recovered_completely_or_not_at_all() {
    let first = action(20, 9);
    let next = action(20, 11);
    let old = file_with(std::slice::from_ref(&first));
    for name_len in [30, 3000] {
        let (payloads, actions) = batch(name_len);
        let mut file = open_bytes(old.clone()).expect("open");
        let state = file.append_wal_payloads(&payloads).expect("one append");
        let live_bytes = EmbeddedRdbArtifact::wal_payloads_encoded_len(&payloads).expect("length");
        assert_eq!(
            state.manifest.wal_live_bytes,
            (FRAME_HEADER + first.len()) as u64 + live_bytes
        );
        let new = {
            let file = file.into_inner();
            let bytes = file.image.borrow().durable.clone();
            bytes
        };
        let start = wal_offset(&old) + FRAME_HEADER + first.len();
        let end = start + live_bytes as usize;
        assert_eq!(old[end..], new[end..]);

        let recovers = |bytes: Vec<u8>, complete: bool, context: &str| {
            let mut expected = vec![first.clone()];
            if complete {
                expected.extend_from_slice(&actions);
            }
            let mut file = open_bytes(bytes).unwrap_or_else(|error| panic!("{context}: {error}"));
            let payloads = file.read_wal_payloads().expect("WAL");
            assert_eq!(recovered_actions(&payloads), expected, "{context}");
            file.append_wal_payloads(std::slice::from_ref(&next))
                .expect("next commit");
            expected.push(next.clone());
            let bytes = file.into_inner().image.borrow().durable.clone();
            let mut file = open_bytes(bytes).expect("reopen");
            let payloads = file.read_wal_payloads().expect("WAL");
            assert_eq!(recovered_actions(&payloads), expected, "{context}");
        };
        // Cut at every byte of the small batch, and around the edges and every
        // 97th byte of the large one.
        let step = if name_len < 100 { 1 } else { 97 };
        for cut in (start..=end).filter(|cut| (cut - start) % step == 0 || end - cut < 4) {
            let mut bytes = old.clone();
            bytes[start..cut].copy_from_slice(&new[start..cut]);
            recovers(bytes, cut == end, &format!("cut {}", cut - start));
        }
        let pages: Vec<usize> = (start / PAGE..=(end - 1) / PAGE)
            .map(|page| page * PAGE)
            .collect();
        for written in 0..1_u32 << pages.len() {
            let mut bytes = old.clone();
            for (bit, &at) in pages.iter().enumerate() {
                if written & (1 << bit) != 0 {
                    bytes[at..at + PAGE].copy_from_slice(&new[at..at + PAGE]);
                }
            }
            let complete = bytes == new;
            recovers(bytes, complete, &format!("pages {written:b}"));
        }
    }
}

#[test]
fn sharing_a_frame_never_needs_more_space() {
    let separate = |payloads: &[Vec<u8>]| -> u64 {
        payloads
            .iter()
            .map(|payload| (FRAME_HEADER + payload.len()) as u64)
            .sum()
    };
    let shared = |payloads: &[Vec<u8>]| {
        EmbeddedRdbArtifact::wal_payloads_encoded_len(payloads).expect("length")
    };
    let (payloads, _) = batch(700);
    for end in 2..=payloads.len() {
        assert!(shared(&payloads[..end]) < separate(&payloads[..end]));
    }
    let smallest = vec![vec![1, 0], vec![1, 0]];
    assert!(shared(&smallest) < separate(&smallest));

    // A batch fits when exactly its length is free, and not with a byte less.
    let needed = shared(&payloads);
    for (missing, fits) in [(0, true), (1, false)] {
        let image = Rc::new(RefCell::new(Image::default()));
        let mut file =
            EmbeddedRdbFile::create(MemoryFile::new(&image), "memory.rdb", &[], 1).expect("create");
        let region = file.state().expect("state").manifest.wal_region_bytes;
        let filler = usize::try_from(region - needed + missing).expect("length") - FRAME_HEADER;
        file.append_wal_payloads(&[vec![0xA5; filler]])
            .expect("fill the log");
        let before = image.borrow().bytes.clone();
        match file.append_wal_payloads(&payloads) {
            Ok(state) => {
                assert!(fits);
                assert_eq!(state.manifest.wal_live_bytes, region);
            }
            Err(error) => {
                assert!(!fits, "{error}");
                assert!(error.to_string().contains("wal region full"), "{error}");
                assert_eq!(image.borrow().bytes, before);
            }
        }
    }
}

#[test]
fn a_damaged_envelope_is_never_confirmed_as_part_of_a_batch() {
    let (mut payloads, _) = batch(40);
    let middle = payloads[1].len() / 2;
    payloads[1][middle] ^= 0xFF;
    let (image, mut file) = seeded_file();
    let before = image.borrow().bytes.clone();
    assert!(file.append_wal_payloads(&payloads).is_err());
    assert_eq!(image.borrow().bytes, before);
}
