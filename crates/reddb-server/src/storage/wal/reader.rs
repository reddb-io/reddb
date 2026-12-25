use super::record::WalRecord;
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

/// Reader for the Write-Ahead Log
pub struct WalReader {
    reader: BufReader<File>,
    position: u64,
    format_version: u8,
}

impl WalReader {
    /// Open a WAL file for reading
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let file = File::open(path)?;
        let mut reader = BufReader::new(file);

        // Check header
        let mut header = [0u8; reddb_file::WAL_FILE_HEADER_BYTES];
        reader.read_exact(&mut header)?;
        let decoded = reddb_file::decode_wal_file_header(&header)?;

        Ok(Self {
            reader,
            position: reddb_file::WAL_FILE_HEADER_BYTES as u64,
            format_version: decoded.version,
        })
    }

    /// Open the WAL positioned at `offset`, a frame boundary this process
    /// has already read up to. An offset inside the header reads from the
    /// first frame.
    pub(crate) fn open_at<P: AsRef<Path>>(path: P, offset: u64) -> io::Result<Self> {
        let mut wal = Self::open(path)?;
        if offset > wal.position {
            wal.reader.seek(SeekFrom::Start(offset))?;
            wal.position = offset;
        }
        Ok(wal)
    }

    /// Iterate over records
    /// Returns iterator that yields (LSn, WalRecord)
    pub fn iter(self) -> WalIterator {
        WalIterator {
            reader: self.reader,
            position: self.position,
            format_version: self.format_version,
        }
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
    reader: BufReader<File>,
    position: u64,
    format_version: u8,
}

impl WalIterator {
    /// Byte offset following the last complete record. V4 preallocated
    /// zeroes are not part of the logical WAL.
    pub fn next_record_lsn(&self) -> u64 {
        self.position
    }

    /// Inspect the frame that failed to decode at EOF, on this same WAL handle.
    /// Whether the frame the file ends inside is one that nothing acts on
    /// before it is durable: a commit batch, a checkpoint's page image, or an
    /// ownership record. A file that ends before the frame's type is the same.
    pub(crate) fn incomplete_frame_is_written_before_its_effects(&mut self) -> io::Result<bool> {
        use reddb_file::MainWalRecordType as Type;
        self.reader.seek(SeekFrom::Start(self.position))?;
        let mut tag = [0];
        match self.reader.read_exact(&mut tag) {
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

    fn verify_zero_tail(&mut self, start_pos: u64) -> io::Result<()> {
        self.reader.seek(SeekFrom::Start(start_pos))?;
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = self.reader.read(&mut buf)?;
            if n == 0 {
                return Ok(());
            }
            if buf[..n].iter().any(|&b| b != 0) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "non-zero bytes found past preallocated WAL zero tail",
                ));
            }
        }
    }

    fn is_v4_torn_tail_at(&mut self, start_pos: u64) -> io::Result<bool> {
        self.reader.seek(SeekFrom::Start(start_pos))?;
        let mut tail = Vec::new();
        self.reader.read_to_end(&mut tail)?;
        let Some(last_nonzero) = tail.iter().rposition(|&b| b != 0) else {
            return Ok(false);
        };
        let mut trimmed = io::Cursor::new(&tail[..=last_nonzero]);
        match WalRecord::read_with_format_version(&mut trimmed, reddb_file::WAL_FILE_VERSION) {
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => Ok(true),
            _ => Ok(false),
        }
    }
}

impl Iterator for WalIterator {
    type Item = io::Result<(u64, WalRecord)>;

    fn next(&mut self) -> Option<Self::Item> {
        // Need to record start position for LSN
        // Since BufReader buffers, we can't trust file.seek(Current) directly without accounting for buffer.
        // But `WalRecord::read` reads sequentially.
        // The simple way: track position manually based on bytes read.
        // WalRecord::read consumes bytes.

        // Wait, WalRecord::read takes &mut R. We can wrap the reader to count bytes?
        // Or just rely on the fact that we read sequentially.
        // But we need to know the *start* LSN of the record to return it.

        let start_pos = self.position;

        // We need a way to track how many bytes were read by `WalRecord::read`.
        // Let's create a counting wrapper.
        struct CountingReader<'a, R> {
            inner: &'a mut R,
            count: u64,
        }

        impl<'a, R: Read> Read for CountingReader<'a, R> {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let n = self.inner.read(buf)?;
                self.count += n as u64;
                Ok(n)
            }
        }

        let mut counter = CountingReader {
            inner: &mut self.reader,
            count: 0,
        };

        match WalRecord::read_with_format_version(&mut counter, self.format_version) {
            Ok(Some((_, record))) => {
                self.position += counter.count;
                Some(Ok((start_pos, record)))
            }
            Ok(None) => {
                // In V4 preallocated WAL files, once we hit the `0x00` tail
                // sentinel, verify no stray non-zero corruption follows it.
                if self.format_version == reddb_file::WAL_FILE_VERSION_V4 {
                    if let Err(err) = self.verify_zero_tail(start_pos) {
                        return Some(Err(err));
                    }
                }
                None
            }
            Err(e) => {
                // In V4 preallocated WAL files, a power-loss torn write leaves
                // a partial frame followed by pre-zeroed bytes rather than
                // physical EOF. Distinguish a genuine torn tail (which decodes
                // as UnexpectedEof once trailing zeros are stripped) from
                // bitrot / mid-log corruption (which fails closed with InvalidData).
                if self.format_version == reddb_file::WAL_FILE_VERSION_V4
                    && e.kind() == io::ErrorKind::InvalidData
                {
                    if let Ok(true) = self.is_v4_torn_tail_at(start_pos) {
                        return Some(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            format!("incomplete preallocated WAL tail frame at {start_pos}: {e}"),
                        )));
                    }
                }
                if e.kind() == io::ErrorKind::InvalidData {
                    return Some(Err(io::Error::new(
                        e.kind(),
                        format!("log record at byte {start_pos}: {e}"),
                    )));
                }
                Some(Err(e))
            }
        }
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
