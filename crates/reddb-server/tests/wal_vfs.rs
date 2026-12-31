use reddb_file::{OpenMode, Vfs, VfsDirEntry, VfsFile};
use reddb_server::storage::wal::{WalReader, WalRecord, WalWriter};
use std::io::{self, SeekFrom};
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    Open {
        read: bool,
        write: bool,
        create: bool,
        truncate: bool,
    },
    Write(Vec<u8>),
    Sync,
}

#[derive(Debug, Clone, Default)]
struct RecordingVfs {
    state: Arc<Mutex<State>>,
    write_through: bool,
}

#[derive(Debug, Default)]
struct State {
    bytes: Vec<u8>,
    on_disk: Vec<u8>,
    events: Vec<Event>,
    write_budget: Option<usize>,
    disk_full: bool,
    sync_full: bool,
    cuts: Vec<usize>,
}

#[derive(Debug)]
struct RecordingFile {
    state: Arc<Mutex<State>>,
    position: u64,
    write_through: bool,
}

impl VfsFile for RecordingFile {
    fn is_write_through(&self) -> bool {
        self.write_through
    }
    fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            state: Arc::clone(&self.state),
            position: self.position,
            write_through: self.write_through,
        })
    }
    fn file_len(&self) -> io::Result<u64> {
        Ok(self.state.lock().expect("").bytes.len() as u64)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        let len = usize::try_from(len).expect("");
        let mut state = self.state.lock().expect("");
        if len < state.bytes.len() {
            state.cuts.push(len);
        }
        state.bytes.resize(len, 0);
        Ok(())
    }
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut state = self.state.lock().expect("");
        let position = usize::try_from(self.position).expect("");
        let mut count = state.write_budget.unwrap_or(bytes.len()).min(bytes.len());
        if state.disk_full {
            count = count.min(state.bytes.len().saturating_sub(position));
        }
        if let Some(budget) = &mut state.write_budget {
            *budget -= count;
        }
        let end = position + count;
        let new_len = state.bytes.len().max(end);
        state.bytes.resize(new_len, 0);
        state.bytes[position..end].copy_from_slice(&bytes[..count]);
        if self.write_through {
            let disk_len = state.on_disk.len().max(end);
            state.on_disk.resize(disk_len, 0);
            state.on_disk[position..end].copy_from_slice(&bytes[..count]);
        }
        state.events.push(Event::Write(bytes[..count].to_vec()));
        self.position = end as u64;
        if count != bytes.len() {
            return Err(io::Error::new(io::ErrorKind::StorageFull, "disk full"));
        }
        Ok(())
    }
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let state = self.state.lock().expect("");
        let position = usize::try_from(self.position).expect("");
        let rest = state.bytes.get(position..).unwrap_or_default();
        let count = rest.len().min(bytes.len());
        bytes[..count].copy_from_slice(&rest[..count]);
        self.position += count as u64;
        Ok(count)
    }
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let len = self.state.lock().expect("").bytes.len() as u64;
        self.position = match position {
            SeekFrom::Start(position) => position,
            SeekFrom::End(delta) => len.saturating_add_signed(delta),
            SeekFrom::Current(delta) => self.position.saturating_add_signed(delta),
        };
        Ok(self.position)
    }
    fn sync_all(&self) -> io::Result<()> {
        if self.state.lock().expect("").sync_full {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "disk full at sync",
            ));
        }
        let mut state = self.state.lock().expect("");
        state.on_disk = state.bytes.clone();
        state.events.push(Event::Sync);
        Ok(())
    }
}

impl Vfs for RecordingVfs {
    type File = RecordingFile;
    fn open(&self, _path: &Path, mode: OpenMode) -> io::Result<Self::File> {
        let mut state = self.state.lock().expect("");
        if mode.truncate {
            state.bytes.clear();
        }
        state.events.push(Event::Open {
            read: mode.read,
            write: mode.write,
            create: mode.create,
            truncate: mode.truncate,
        });
        drop(state);
        Ok(RecordingFile {
            state: Arc::clone(&self.state),
            position: 0,
            write_through: self.write_through && mode.write_through,
        })
    }
    fn rename(&self, _from: &Path, _to: &Path) -> io::Result<()> {
        unreachable!("WAL append does not rename files")
    }
    fn sync_dir(&self, _dir: &Path) -> io::Result<()> {
        unreachable!("WAL append does not sync directories")
    }
    fn create_dir_all(&self, _dir: &Path) -> io::Result<()> {
        unreachable!("WAL append does not create directories")
    }
    fn read_dir(&self, _dir: &Path) -> io::Result<Vec<VfsDirEntry>> {
        unreachable!("WAL append does not list directories")
    }
    fn remove_file(&self, _path: &Path) -> io::Result<()> {
        unreachable!("WAL append does not remove files")
    }
    fn remove_dir_all(&self, _path: &Path) -> io::Result<()> {
        unreachable!("WAL append does not remove directories")
    }
    fn exists(&self, _path: &Path) -> bool {
        unreachable!("WAL append does not probe for existence")
    }
    fn is_file(&self, _path: &Path) -> bool {
        unreachable!("WAL append does not probe path kinds")
    }
}

#[test]
fn wal_append_and_sync_use_the_injected_vfs_in_order() {
    let vfs = RecordingVfs::default();
    let mut writer = WalWriter::open_with_vfs(vfs.clone(), Path::new("wal")).expect("");
    let record = WalRecord::Begin { tx_id: 42 };
    writer.append(&record).expect("");
    writer.sync().expect("");
    let events = vfs.state.lock().expect("").events.clone();
    assert_eq!(
        events,
        vec![
            Event::Open {
                read: true,
                write: true,
                create: true,
                truncate: false,
            },
            Event::Write(reddb_file::encode_wal_file_header().to_vec()),
            Event::Sync,
            Event::Write(record.encode()),
            Event::Sync,
        ]
    );
}

#[test]
fn records_read_at_a_start_survive_a_power_cut_after_the_next_commit() {
    for write_through in [false, true] {
        let vfs = RecordingVfs {
            write_through,
            ..RecordingVfs::default()
        };
        let first = WalRecord::Commit { tx_id: 1 };
        let killed = WalRecord::TxCommitBatch {
            tx_id: 2,
            actions: vec![vec![7; 40 * 1024]],
        };
        let confirmed = WalRecord::Commit { tx_id: 3 };
        let mut writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").unwrap();
        writer.append(&first).unwrap();
        writer.sync().unwrap();
        let end = usize::try_from(writer.current_lsn()).unwrap();
        drop(writer);
        let killed_bytes = killed.encode();
        vfs.state.lock().unwrap().bytes[end..end + killed_bytes.len()]
            .copy_from_slice(&killed_bytes);
        let mut writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").unwrap();
        assert_eq!(
            writer.current_lsn(),
            (end + killed_bytes.len() + reddb_file::WAL_WAVE_MARK_BYTES) as u64
        );
        assert_eq!(writer.durable_lsn(), writer.current_lsn());
        writer.append(&confirmed).unwrap();
        writer.sync().unwrap();
        drop(writer);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal");
        std::fs::write(&path, &vfs.state.lock().unwrap().on_disk).unwrap();
        let records = WalReader::open(&path)
            .unwrap()
            .iter()
            .map(|record| record.map(|(_, record)| record))
            .collect::<io::Result<Vec<_>>>()
            .expect("");
        assert_eq!(records, [first, killed, confirmed]);
    }
}

#[test]
fn an_opened_log_ends_with_a_mark() {
    let vfs = RecordingVfs::default();
    let open = || WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").unwrap();
    let start = reddb_file::WAL_FILE_HEADER_BYTES as u64;
    let mark = reddb_file::WAL_WAVE_MARK_BYTES as u64;
    let mut writer = open();
    assert_eq!(writer.current_lsn(), start);
    let record = WalRecord::Commit { tx_id: 1 };
    writer.append(&record).unwrap();
    writer.sync().unwrap();
    let end = writer.current_lsn();
    drop(writer);
    for opened in 1..=3 {
        let writer = open();
        assert_eq!(writer.current_lsn(), end + opened * mark);
        assert_eq!(writer.durable_lsn(), writer.current_lsn());
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal");
    std::fs::write(&path, &vfs.state.lock().unwrap().on_disk).unwrap();
    let records: Vec<_> = WalReader::open(&path)
        .unwrap()
        .iter()
        .collect::<io::Result<_>>()
        .expect("");
    assert_eq!(records, [(start, record)]);
    {
        let mut state = vfs.state.lock().unwrap();
        let (from, to) = (start as usize, (start + mark) as usize);
        state.bytes[from..].fill(0);
        reddb_file::complete_wal_wave_mark(&mut state.bytes[from..to], start).unwrap();
        state.on_disk = state.bytes.clone();
    }
    for _ in 0..2 {
        assert_eq!(open().current_lsn(), start);
    }
    let on_disk = &vfs.state.lock().unwrap().on_disk;
    assert!(on_disk[start as usize..].iter().all(|byte| *byte == 0));
}

#[test]
fn a_log_that_cannot_be_flushed_at_a_start_is_not_opened() {
    let vfs = RecordingVfs::default();
    let mut writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").unwrap();
    writer.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
    writer.sync().unwrap();
    drop(writer);
    vfs.state.lock().unwrap().sync_full = true;
    let error = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal")
        .err()
        .expect("");
    assert_eq!(error.kind(), io::ErrorKind::StorageFull);
}

#[test]
fn v4_reopen_does_not_require_more_space_after_a_small_checkpoint() {
    let vfs = RecordingVfs::default();
    let mut writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").unwrap();
    writer.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
    writer.sync().unwrap();
    writer.truncate().unwrap();
    drop(writer);
    let len = vfs.state.lock().unwrap().bytes.len();
    assert!(len < reddb_file::PREALLOC_WAL_INITIAL_BYTES as usize);
    vfs.state.lock().unwrap().disk_full = true;
    let mut writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").expect("");
    assert_eq!(
        writer.current_lsn(),
        reddb_file::WAL_FILE_HEADER_BYTES as u64
    );
    writer.append(&WalRecord::Commit { tx_id: 2 }).unwrap();
    writer.sync().unwrap();
    assert_eq!(vfs.state.lock().unwrap().bytes.len(), len);
    let end = writer.current_lsn();
    drop(writer);
    let writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").expect("");
    assert_eq!(
        writer.current_lsn(),
        end + reddb_file::WAL_WAVE_MARK_BYTES as u64
    );
    assert_eq!(vfs.state.lock().unwrap().bytes.len(), len);
}

fn wave(position: u64, records: &[WalRecord]) -> Vec<u8> {
    let mut wave = vec![0; reddb_file::WAL_WAVE_MARK_BYTES];
    for record in records {
        wave.extend(record.encode());
    }
    reddb_file::complete_wal_wave_mark(&mut wave, position).unwrap();
    wave
}

fn records_of(vfs: &RecordingVfs) -> Vec<WalRecord> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal");
    std::fs::write(&path, &vfs.state.lock().unwrap().bytes).unwrap();
    let mut records = Vec::new();
    for record in WalReader::open(&path).unwrap().iter() {
        match record {
            Ok((_, record)) => records.push(record),
            Err(error) => assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof),
        }
    }
    records
}

#[test]
fn a_start_on_a_full_disk_loses_nothing() {
    let records = [
        WalRecord::Commit { tx_id: 1 },
        WalRecord::TxCommitBatch {
            tx_id: 2,
            actions: vec![vec![7; 700]],
        },
    ];
    let log = |records: &[WalRecord]| {
        let vfs = RecordingVfs::default();
        let mut writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").unwrap();
        let start = writer.current_lsn();
        writer.append_bytes(&wave(start, records)).unwrap();
        writer.sync().unwrap();
        vfs
    };
    let open = |vfs: &RecordingVfs| WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal");
    let refused = |vfs: &RecordingVfs| {
        let Err(error) = open(vfs) else {
            return false;
        };
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        let error = error.to_string();
        assert!(error.contains("the log wal: disk full"));
        true
    };
    let last_write = wave(0, &records).len();
    let mut stops = 0;
    loop {
        let vfs = log(&records);
        vfs.state.lock().unwrap().write_budget = Some(stops);
        if !refused(&vfs) {
            break;
        }
        vfs.state.lock().unwrap().write_budget = None;
        open(&vfs).unwrap_or_else(|error| panic!("{stops} {error}"));
        assert_eq!(records_of(&vfs), records);
        stops += 1;
    }
    assert_eq!(stops, last_write + reddb_file::WAL_WAVE_MARK_BYTES);
    let vfs = log(&records);
    let end = reddb_file::WAL_FILE_HEADER_BYTES + last_write;
    vfs.state.lock().unwrap().bytes.truncate(end);
    vfs.state.lock().unwrap().disk_full = true;
    assert!(!refused(&vfs));
    assert_eq!(records_of(&vfs), records);
    let first = end - records[1].encode().len();
    vfs.state.lock().unwrap().bytes.truncate(end - 100);
    let mut writer = open(&vfs).unwrap();
    assert_eq!(writer.current_lsn(), first as u64);
    let error = writer.truncate_incomplete_tail(first as u64).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::StorageFull);
    drop(writer);
    assert!(refused(&vfs));
    vfs.state.lock().unwrap().disk_full = false;
    open(&vfs).unwrap();
    assert_eq!(records_of(&vfs), records[..1]);
}

#[test]
fn v4_small_checkpoint_can_grow_past_the_reduced_reserve() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.wal");
    let mut writer = WalWriter::open_preallocated(&path).unwrap();
    writer.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
    writer.sync().unwrap();
    writer.truncate().unwrap();
    let size = std::fs::metadata(&path).unwrap().len();
    assert!(size > 8 && size < reddb_file::PREALLOC_WAL_INITIAL_BYTES);
    let next = WalRecord::ProbabilisticDelta {
        kind: 1,
        operation: 1,
        name: "visitors".into(),
        operands: vec![vec![42; size as usize]],
    };
    writer.append(&next).unwrap();
    writer.sync().unwrap();
    drop(writer);
    let records = WalReader::open(&path)
        .unwrap()
        .iter()
        .map(|r| r.unwrap().1)
        .collect::<Vec<_>>();
    assert_eq!(records, [next]);
}

#[test]
fn v4_failed_growth_fences_small_appends_and_preserves_the_durable_prefix() {
    for write_through in [false, true] {
        let batch = WalRecord::ProbabilisticDelta {
            kind: 1,
            operation: 1,
            name: "visitors".into(),
            operands: vec![vec![42; if write_through { 300 * 1024 } else { 80 * 1024 }]],
        }
        .encode();
        for budget in [Some(17), Some(batch.len() + 17), None] {
            let vfs = RecordingVfs {
                write_through,
                ..RecordingVfs::default()
            };
            let mut writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").unwrap();
            writer.append(&WalRecord::Commit { tx_id: 0 }).unwrap();
            writer.sync().unwrap();
            writer.truncate().unwrap();
            let committed = WalRecord::Commit { tx_id: 1 }.encode();
            writer.append_bytes(&committed).unwrap();
            writer.sync().unwrap();
            let durable = writer.durable_lsn();
            {
                let mut state = vfs.state.lock().unwrap();
                state.write_budget = budget;
                state.sync_full = budget.is_none();
            }
            let error = writer.append_bytes(&batch).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::StorageFull);
            assert_eq!(writer.durable_lsn(), durable);
            assert_eq!(writer.current_lsn(), durable);
            let image = {
                let mut state = vfs.state.lock().unwrap();
                state.write_budget = None;
                state.sync_full = false;
                state.bytes.clone()
            };
            let end = durable as usize;
            assert_eq!(&image[reddb_file::WAL_FILE_HEADER_BYTES..end], committed);
            if write_through {
                assert_eq!(&image[end..end + 17], &batch[..17]);
            }
            assert!(writer.append(&WalRecord::Commit { tx_id: 2 }).is_err());
            assert!(writer.sync().is_err());
            assert!(writer.truncate().is_err());
            drop(writer);
            assert_eq!(vfs.state.lock().unwrap().bytes, image);
        }
    }
}

#[test]
fn v4_interrupted_checkpoint_keeps_a_readable_wal() {
    for budget in [None, Some(1), Some(4096)] {
        let vfs = RecordingVfs::default();
        let mut writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").unwrap();
        for tx_id in 1..=1024 {
            writer.append(&WalRecord::Commit { tx_id }).unwrap();
        }
        writer.sync().unwrap();
        assert!(writer.current_lsn() > 4096 + reddb_file::WAL_FILE_HEADER_BYTES as u64);
        {
            let mut state = vfs.state.lock().unwrap();
            state.sync_full = budget.is_none();
            state.write_budget = budget;
        }
        assert_eq!(
            writer.truncate().unwrap_err().kind(),
            io::ErrorKind::StorageFull
        );
        let image = vfs.state.lock().unwrap().bytes.clone();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal");
        std::fs::write(&path, &image).unwrap();
        let records = WalReader::open(&path)
            .unwrap()
            .iter()
            .collect::<io::Result<Vec<_>>>()
            .expect("");
        assert!(records.is_empty());
        {
            let mut state = vfs.state.lock().unwrap();
            state.sync_full = false;
            state.write_budget = None;
        }
        assert!(writer.append(&WalRecord::Commit { tx_id: 1025 }).is_err());
        drop(writer);
        assert_eq!(vfs.state.lock().unwrap().bytes, image);
    }
}

#[test]
fn a_new_log_has_its_header_on_the_disk_before_the_zeros() {
    let header = reddb_file::encode_marked_wal_file_header();
    for left in [&[][..], &[0; 8]] {
        let vfs = RecordingVfs::default();
        vfs.state.lock().unwrap().bytes = left.to_vec();
        drop(WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").unwrap());
        let state = vfs.state.lock().unwrap();
        let writes = |event: &Event| matches!(event, Event::Write(_));
        let first = state.events.iter().position(writes).expect("");
        assert_eq!(state.events[first], Event::Write(header.to_vec()));
        assert_eq!(state.events[first + 1], Event::Sync);
        assert!(matches!(&state.events[first + 2], Event::Write(zeros)
            if zeros.iter().all(|byte| *byte == 0)));
        assert_eq!(state.on_disk[..8], header);
    }
}

#[test]
fn a_checkpoint_never_cuts_the_log_inside_of_a_block() {
    let vfs = RecordingVfs::default();
    let mut writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal").unwrap();
    for round in 0..3 {
        for tx_id in 1..=1024 {
            writer.append(&WalRecord::Commit { tx_id }).unwrap();
        }
        writer.sync().unwrap();
        writer.truncate().unwrap();
        let mut state = vfs.state.lock().unwrap();
        assert_eq!(std::mem::take(&mut state.cuts), [0]);
        assert_eq!(
            state.on_disk[..8],
            reddb_file::encode_marked_wal_file_header()
        );
        assert!(state.on_disk[8..].iter().all(|byte| *byte == 0));
    }
}

#[test]
fn v4_zero_gap_before_records_still_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal");
    let mut image = reddb_file::encode_wal_file_header_v4().to_vec();
    image.extend([0; 4096]);
    image.extend(WalRecord::Commit { tx_id: 1 }.encode());
    std::fs::write(&path, &image).unwrap();
    let error = WalReader::open(&path)
        .unwrap()
        .iter()
        .next()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(std::fs::read(path).unwrap(), image);
}

#[test]
fn disk_full_wal_never_retries_a_partial_batch_or_flushes_it_on_drop() {
    for (length, budget) in [(128, 0), (128, 17), (128 * 1024, 17)] {
        let vfs = RecordingVfs::default();
        let mut writer = WalWriter::open_with_vfs(vfs.clone(), Path::new("wal")).expect("");
        let committed = WalRecord::Commit { tx_id: 1 }.encode();
        writer.append_bytes(&committed).expect("");
        writer.sync().expect("");
        let durable = writer.durable_lsn();
        let batch = WalRecord::TxCommitBatch {
            tx_id: 2,
            actions: vec![vec![7; length]],
        }
        .encode();
        vfs.state.lock().expect("").write_budget = Some(budget);
        let error = writer
            .append_bytes(&batch)
            .and_then(|_| writer.sync())
            .expect_err("partial write must report disk full");
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        assert_eq!(writer.durable_lsn(), durable);
        let partial = vfs.state.lock().expect("").bytes.clone();
        assert_eq!(&partial[8..durable as usize], committed);
        vfs.state.lock().expect("").write_budget = None;
        assert!(writer.append(&WalRecord::Commit { tx_id: 3 }).is_err());
        assert!(writer.sync().is_err());
        assert!(writer.truncate().is_err());
        drop(writer);
        assert_eq!(vfs.state.lock().expect("").bytes, partial);
    }
}

#[test]
fn disk_full_sync_fences_the_writer_without_claiming_the_batch_is_absent() {
    let vfs = RecordingVfs::default();
    let mut writer = WalWriter::open_with_vfs(vfs.clone(), Path::new("wal")).expect("");
    let durable = writer.durable_lsn();
    let record = WalRecord::Commit { tx_id: 1 }.encode();
    writer.append_bytes(&record).expect("");
    vfs.state.lock().expect("").sync_full = true;
    assert_eq!(
        writer.sync().expect_err("failed sync").kind(),
        io::ErrorKind::StorageFull
    );
    assert_eq!(writer.durable_lsn(), durable);
    let uncertain = vfs.state.lock().expect("").bytes.clone();
    assert_eq!(&uncertain[durable as usize..], record);
    vfs.state.lock().expect("").sync_full = false;
    assert!(writer.sync().is_err());
    assert!(writer.append(&WalRecord::Commit { tx_id: 2 }).is_err());
    assert!(writer.truncate().is_err());
    drop(writer);
    assert_eq!(vfs.state.lock().expect("").bytes, uncertain);
}

#[test]
fn clean_empty_wal_reopen_skips_open_sync_and_defers_full_sync_to_first_commit() {
    let header_len = reddb_file::WAL_FILE_HEADER_BYTES as u64;
    for write_through in [false, true] {
        let vfs = RecordingVfs {
            write_through,
            ..RecordingVfs::default()
        };
        {
            let mut writer = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal")
                .expect("invariant: initial v4 WAL open succeeds");
            writer
                .append(&WalRecord::Commit { tx_id: 1 })
                .expect("invariant: append succeeds");
            writer.sync().expect("invariant: sync succeeds");
            writer.truncate().expect("invariant: truncate succeeds");
        }
        vfs.state
            .lock()
            .expect("invariant: lock unpoisoned")
            .events
            .clear();
        let mut reopened = WalWriter::open_preallocated_with_vfs(vfs.clone(), "wal")
            .expect("invariant: clean empty v4 WAL reopen succeeds");
        assert_eq!(reopened.current_lsn(), header_len);
        assert_eq!(reopened.durable_lsn(), header_len);
        {
            let events = &vfs.state.lock().expect("invariant: lock unpoisoned").events;
            assert!(
                !events.iter().any(|event| matches!(event, Event::Sync)),
                "clean empty v4 WAL reopen must not issue fsync: {events:?}"
            );
            assert!(
                !events.iter().any(|event| matches!(event, Event::Write(_))),
                "clean empty v4 WAL reopen must not rewrite the file: {events:?}"
            );
        }
        // First commit after a clean empty reopen must issue a full sync to fence header/VDL.
        vfs.state
            .lock()
            .expect("invariant: lock unpoisoned")
            .events
            .clear();
        reopened
            .append(&WalRecord::Commit { tx_id: 2 })
            .expect("invariant: first post-reopen append succeeds");
        reopened
            .sync()
            .expect("invariant: first post-reopen sync succeeds");
        {
            let events = &vfs.state.lock().expect("invariant: lock unpoisoned").events;
            assert!(
                events.iter().any(|event| matches!(event, Event::Sync)),
                "first commit after skipped open sync must issue sync_all: {events:?}"
            );
        }
        // Second commit can use write-through without an extra fsync when FUA is active.
        vfs.state
            .lock()
            .expect("invariant: lock unpoisoned")
            .events
            .clear();
        reopened
            .append(&WalRecord::Commit { tx_id: 3 })
            .expect("invariant: second post-reopen append succeeds");
        reopened
            .sync()
            .expect("invariant: second post-reopen sync succeeds");
        {
            let events = &vfs.state.lock().expect("invariant: lock unpoisoned").events;
            let has_sync = events.iter().any(|event| matches!(event, Event::Sync));
            assert_eq!(
                has_sync, !write_through,
                "write_through={write_through} second commit sync expectation: {events:?}"
            );
        }
    }

    // Clean empty legacy v3 WAL (8-byte header only) also skips open fsync and syncs on commit.
    let v3_vfs = RecordingVfs::default();
    {
        let _writer = WalWriter::open_with_vfs(v3_vfs.clone(), Path::new("wal"))
            .expect("invariant: initial v3 WAL open succeeds");
    }
    v3_vfs
        .state
        .lock()
        .expect("invariant: lock unpoisoned")
        .events
        .clear();
    let mut v3_reopened = WalWriter::open_with_vfs(v3_vfs.clone(), Path::new("wal"))
        .expect("invariant: clean empty v3 WAL reopen succeeds");
    assert_eq!(v3_reopened.current_lsn(), header_len);
    assert!(
        !v3_vfs
            .state
            .lock()
            .expect("invariant: lock unpoisoned")
            .events
            .iter()
            .any(|event| matches!(event, Event::Sync)),
        "clean empty v3 WAL reopen must not issue fsync"
    );
    v3_reopened
        .append(&WalRecord::Commit { tx_id: 9 })
        .expect("invariant: v3 append succeeds");
    v3_reopened.sync().expect("invariant: v3 sync succeeds");
    assert!(
        v3_vfs
            .state
            .lock()
            .expect("invariant: lock unpoisoned")
            .events
            .iter()
            .any(|event| matches!(event, Event::Sync)),
        "first v3 commit after clean reopen must sync"
    );

    // A torn first record right at offset 8 has current_lsn == 8, yet MUST still sync on open.
    let torn_vfs = RecordingVfs::default();
    {
        let _writer = WalWriter::open_preallocated_with_vfs(torn_vfs.clone(), "wal")
            .expect("invariant: initial v4 WAL open succeeds");
    }
    let torn_record = WalRecord::TxCommitBatch {
        tx_id: 7,
        actions: vec![b"partial-first-record-payload".to_vec()],
    }
    .encode();
    {
        let mut state = torn_vfs.state.lock().expect("invariant: lock unpoisoned");
        let start = usize::try_from(header_len).expect("invariant: header fits usize");
        let half = torn_record.len() / 2;
        state.bytes[start..start + half].copy_from_slice(&torn_record[..half]);
        state.events.clear();
    }
    let torn_reopened = WalWriter::open_preallocated_with_vfs(torn_vfs.clone(), "wal")
        .expect("invariant: torn tail v4 WAL reopen succeeds");
    assert_eq!(torn_reopened.current_lsn(), header_len);
    assert!(
        torn_vfs
            .state
            .lock()
            .expect("invariant: lock unpoisoned")
            .events
            .iter()
            .any(|event| matches!(event, Event::Sync)),
        "torn tail at offset 8 must NOT skip open sync"
    );
}
