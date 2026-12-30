use super::record::{WalRecord, WAL_DEFAULT_TERM};
use reddb_file::WalFrames;
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

/// The bytes of a log up to the end of its last record. Each start adds a mark
/// behind it.
#[cfg(test)]
pub(crate) fn log_up_to_its_last_record(log: &[u8]) -> &[u8] {
    let mut reader = io::Cursor::new(log);
    let header = reddb_file::read_wal_file_header(&mut reader)
        .expect("log header")
        .expect("log header");
    let mut frames = WalFrames::new(reader, header, WAL_DEFAULT_TERM);
    for frame in frames.by_ref() {
        frame.expect("log record");
    }
    &log[..frames.records_end() as usize]
}

/// Reader for the Write-Ahead Log
pub struct WalReader {
    frames: WalFrames<BufReader<File>>,
    format_version: u8,
}

impl WalReader {
    /// Open a WAL file for reading
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let file = File::open(path)?;
        let mut reader = BufReader::new(file);

        // Check header
        let header = reddb_file::read_wal_file_header(&mut reader)?;
        let decoded = header.unwrap_or(reddb_file::WalFileHeader {
            version: reddb_file::WAL_FILE_VERSION_V4,
            marked: true,
        });
        let mut frames = WalFrames::new(reader, decoded, WAL_DEFAULT_TERM);
        if header.is_none() {
            // A power cut while the log was made or emptied. It has no records,
            // also if its writer adds some behind this reader.
            frames.stop_at(reddb_file::WAL_FILE_HEADER_BYTES as u64);
        }
        Ok(Self {
            frames,
            format_version: decoded.version,
        })
    }

    /// Open the WAL positioned at `offset`, a frame boundary this process
    /// has already read up to. An offset inside the header reads from the
    /// first frame.
    pub(crate) fn open_at<P: AsRef<Path>>(path: P, offset: u64) -> io::Result<Self> {
        let mut wal = Self::open(path)?;
        wal.frames.resume_at(offset)?;
        Ok(wal)
    }

    /// Iterate over records
    /// Returns iterator that yields (LSn, WalRecord)
    pub fn iter(self) -> WalIterator {
        WalIterator {
            frames: self.frames,
            format_version: self.format_version,
        }
    }

    /// Iterate over the records before `end`, a frame boundary. The log can be
    /// written behind it meanwhile.
    pub(crate) fn iter_until(mut self, end: u64) -> WalIterator {
        self.frames.stop_at(end);
        self.iter()
    }

    /// Inject torn writes at the append position, before any V4 zero padding.
    #[cfg(test)]
    pub(crate) fn append_offset_for_test(self) -> io::Result<u64> {
        let mut records = self.iter();
        for record in records.by_ref() {
            record?;
        }
        Ok(records.next_record_lsn())
    }

    /// Scan a WAL file and collect the most recent full-page image for
    /// each page id observed. Returned map is `page_id → (lsn, data)`.
    /// Recovery applies these images before redo so torn writes are
    /// healed without the legacy `-dwb` sidecar (gh-478).
    pub fn collect_full_page_images<P: AsRef<Path>>(
        path: P,
    ) -> io::Result<std::collections::BTreeMap<u32, (u64, Vec<u8>)>> {
        use std::collections::BTreeMap;
        let mut out: BTreeMap<u32, (u64, Vec<u8>)> = BTreeMap::new();
        if !path.as_ref().exists() {
            return Ok(out);
        }
        let reader = Self::open(path)?;
        for item in reader.iter() {
            let (lsn, record) = item?;
            if let WalRecord::FullPageImage { page_id, data, .. } = record {
                match out.get(&page_id) {
                    Some((existing_lsn, _)) if *existing_lsn > lsn => {}
                    _ => {
                        out.insert(page_id, (lsn, data));
                    }
                }
            }
        }
        Ok(out)
    }
}

pub struct WalIterator {
    frames: WalFrames<BufReader<File>>,
    format_version: u8,
}

impl WalIterator {
    /// Byte offset following the last complete record. V4 preallocated
    /// zeroes and the marks of the waves are not part of the logical WAL.
    pub fn next_record_lsn(&self) -> u64 {
        self.frames.records_end()
    }

    /// Physical start of the next frame, past any complete wave marks.
    #[cfg(test)]
    pub(crate) fn frame_position_for_test(&self) -> u64 {
        self.frames.position()
    }

    /// Inspect the frame that failed to decode at EOF, on this same WAL handle.
    /// Whether the frame the file ends inside is one that nothing acts on
    /// before it is durable: a commit batch, a checkpoint's page image, or an
    /// ownership record. A file that ends before the frame's type is the same,
    /// and so is a write that never reached the disk as a whole.
    pub(crate) fn incomplete_frame_is_written_before_its_effects(&mut self) -> io::Result<bool> {
        use reddb_file::MainWalRecordType as Type;
        if self.frames.unfinished() {
            return Ok(true);
        }
        let position = self.frames.position();
        let reader = self.frames.reader_mut();
        reader.seek(SeekFrom::Start(position))?;
        let mut tag = [0];
        match reader.read_exact(&mut tag) {
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(true),
            result => result?,
        }
        if self.format_version == reddb_file::WAL_FILE_VERSION_V4 && tag[0] == 0 {
            return Ok(true);
        }
        Ok(matches!(
            Type::from_u8(tag[0]),
            Some(Type::TxCommitBatch | Type::FullPageImage | Type::PageOwnership)
        ))
    }
}

impl Iterator for WalIterator {
    type Item = io::Result<(u64, WalRecord)>;

    /// `UnexpectedEof` if the log ends inside a write that never finished,
    /// `InvalidData` if it is damaged. See `reddb_file::wal_waves`.
    fn next(&mut self) -> Option<Self::Item> {
        let found = self.frames.next()?;
        Some(found.map(|(lsn, frame)| (lsn, WalRecord::from_file_frame(frame))))
    }
}

#[cfg(test)]
mod tests {
    use super::super::writer::WalWriter;
    use super::*;
    use std::path::PathBuf;

    struct FileGuard {
        path: PathBuf,
    }

    impl Drop for FileGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn temp_wal(name: &str) -> (FileGuard, PathBuf) {
        let path = reddb_file::layout::wal_component_temp_path(
            &std::env::temp_dir(),
            "reader",
            name,
            std::process::id(),
        );
        let guard = FileGuard { path: path.clone() };
        let _ = std::fs::remove_file(&path);
        (guard, path)
    }

    #[test]
    fn test_read_empty_wal() {
        let (_guard, path) = temp_wal("empty");

        // Create empty WAL
        {
            let _writer = WalWriter::open(&path).unwrap();
        }

        // Read it
        let reader = WalReader::open(&path).unwrap();
        let records: Vec<_> = reader.iter().collect();
        assert!(records.is_empty());
    }

    #[test]
    fn test_read_single_record() {
        let (_guard, path) = temp_wal("single");

        // Write one record
        {
            let mut writer = WalWriter::open(&path).unwrap();
            writer.append(&WalRecord::Begin { tx_id: 42 }).unwrap();
        }

        // Read it back
        let reader = WalReader::open(&path).unwrap();
        let records: Vec<_> = reader.iter().collect();

        assert_eq!(records.len(), 1);
        let (lsn, record) = records[0].as_ref().unwrap();
        assert_eq!(*lsn, 8);
        assert_eq!(*record, WalRecord::Begin { tx_id: 42 });
    }

    #[test]
    fn test_read_multiple_records() {
        let (_guard, path) = temp_wal("multi");

        // Write multiple records
        {
            let mut writer = WalWriter::open(&path).unwrap();
            writer.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
            writer
                .append(&WalRecord::PageWrite {
                    tx_id: 1,
                    page_id: 10,
                    data: vec![1, 2, 3],
                })
                .unwrap();
            writer.append(&WalRecord::Commit { tx_id: 1 }).unwrap();
        }

        // Read back
        let reader = WalReader::open(&path).unwrap();
        let records: Vec<_> = reader.iter().collect();

        assert_eq!(records.len(), 3);

        // Check each record
        match &records[0].as_ref().unwrap().1 {
            WalRecord::Begin { tx_id } => assert_eq!(*tx_id, 1),
            _ => panic!("Expected Begin"),
        }
        match &records[1].as_ref().unwrap().1 {
            WalRecord::PageWrite {
                tx_id,
                page_id,
                data,
            } => {
                assert_eq!(*tx_id, 1);
                assert_eq!(*page_id, 10);
                assert_eq!(data, &vec![1, 2, 3]);
            }
            _ => panic!("Expected PageWrite"),
        }
        match &records[2].as_ref().unwrap().1 {
            WalRecord::Commit { tx_id } => assert_eq!(*tx_id, 1),
            _ => panic!("Expected Commit"),
        }
    }

    #[test]
    fn test_lsn_tracking() {
        let (_guard, path) = temp_wal("lsn");

        // Write records
        let (lsn1, lsn2, lsn3);
        {
            let mut writer = WalWriter::open(&path).unwrap();
            lsn1 = writer.append(&WalRecord::Begin { tx_id: 1 }).unwrap();
            lsn2 = writer.append(&WalRecord::Checkpoint { lsn: 100 }).unwrap();
            lsn3 = writer.append(&WalRecord::Rollback { tx_id: 1 }).unwrap();
        }

        // Read and verify LSNs
        let reader = WalReader::open(&path).unwrap();
        let records: Vec<_> = reader.iter().collect();

        assert_eq!(records.len(), 3);
        assert_eq!(records[0].as_ref().unwrap().0, lsn1);
        assert_eq!(records[1].as_ref().unwrap().0, lsn2);
        assert_eq!(records[2].as_ref().unwrap().0, lsn3);
    }

    #[test]
    fn a_torn_first_image_is_after_the_wave_mark() {
        let (_guard, path) = temp_wal("torn-first-image");
        let mut log = reddb_file::encode_marked_wal_file_header().to_vec();
        let mark = log.len();
        log.resize(mark + reddb_file::WAL_WAVE_MARK_BYTES, 0);
        let image = log.len();
        WalRecord::FullPageImage {
            tx_id: 0,
            page_id: 42,
            ckpt_epoch: 1,
            data: vec![1; 4096],
        }
        .encode_into(&mut log);
        reddb_file::complete_wal_wave_mark(&mut log[mark..], mark as u64).unwrap();
        // The first block reached disk. The rest is still preallocated zeros.
        log[512..].fill(0);
        std::fs::write(&path, &log).unwrap();

        let mut records = WalReader::open(&path).unwrap().iter();
        assert!(records.next().unwrap().is_err());
        assert_eq!(records.next_record_lsn() as usize, mark);
        assert_eq!(records.frame_position_for_test() as usize, image);
    }

    #[test]
    fn a_log_without_a_header_is_empty() {
        let (_guard, path) = temp_wal("noheader");
        let header = reddb_file::encode_wal_file_header();
        for bytes in [&[][..], &header[..4], &[0; 8]] {
            std::fs::write(&path, bytes).unwrap();
            let mut records = WalReader::open(&path).unwrap().iter();
            assert!(records.next().is_none());
            assert_eq!(records.next_record_lsn(), 8);
            // Its writer makes it a log again.
            let mut writer = WalWriter::open_preallocated(&path).unwrap();
            writer.append(&WalRecord::Commit { tx_id: 7 }).unwrap();
            writer.sync().unwrap();
            drop(writer);
            assert_eq!(WalReader::open(&path).unwrap().iter().count(), 1);
        }
    }

    #[test]
    fn test_invalid_magic() {
        let (_guard, path) = temp_wal("badmagic");

        // Write invalid file
        std::fs::write(&path, b"BAAD0000").unwrap();

        let result = WalReader::open(&path);
        assert!(result.is_err());
    }

    #[test]
    fn test_invalid_version() {
        let (_guard, path) = temp_wal("badver");

        // Write header with wrong version
        let mut header = reddb_file::encode_wal_file_header();
        header[4] = 99; // Wrong version
        std::fs::write(&path, header).unwrap();

        let result = WalReader::open(&path);
        assert!(result.is_err());
    }

    #[test]
    fn test_read_large_page_write() {
        let (_guard, path) = temp_wal("large");

        let large_data: Vec<u8> = (0..4096).map(|i| (i % 256) as u8).collect();

        // Write large record
        {
            let mut writer = WalWriter::open(&path).unwrap();
            writer
                .append(&WalRecord::PageWrite {
                    tx_id: 1,
                    page_id: 0,
                    data: large_data.clone(),
                })
                .unwrap();
        }

        // Read back
        let reader = WalReader::open(&path).unwrap();
        let records: Vec<_> = reader.iter().collect();

        assert_eq!(records.len(), 1);
        match &records[0].as_ref().unwrap().1 {
            WalRecord::PageWrite { data, .. } => {
                assert_eq!(*data, large_data);
            }
            _ => panic!("Expected PageWrite"),
        }
    }
}
