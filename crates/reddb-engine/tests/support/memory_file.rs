use std::cell::{Cell, RefCell};
use std::io::{self, SeekFrom};
use std::rc::Rc;

use reddb_file::VfsFile;

#[derive(Clone, Debug, Eq)]
pub(crate) enum Operation {
    Write(u64, usize),
    Sync,
}

impl PartialEq for Operation {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Write(a, b), Self::Write(c, d)) => a == c && b == d,
            (Self::Sync, Self::Sync) => true,
            _ => false,
        }
    }
}

#[derive(Default)]
pub(crate) struct MemoryFile {
    pub(crate) bytes: RefCell<Vec<u8>>,
    pub(crate) durable: RefCell<Vec<u8>>,
    position: u64,
    pub(crate) operations: Rc<RefCell<Vec<Operation>>>,
    pub(crate) fail_at: Option<usize>,
    pub(crate) fail_prefix: Option<usize>,
    pub(crate) fail_write_range: Option<std::ops::Range<u64>>,
    pub(crate) failed_write_offset: Option<u64>,
    pub(crate) fail_len: Cell<bool>,
    pub(crate) max_len: Option<u64>,
    /// Large allocator sweeps synchronize thousands of single-page rewrites.
    /// Preserve the same durable image without cloning the whole file per sync.
    pub(crate) incremental_sync: bool,
    dirty_ranges: RefCell<Vec<std::ops::Range<usize>>>,
}

impl MemoryFile {
    pub(crate) fn from_bytes(bytes: Vec<u8>) -> Self {
        Self {
            durable: RefCell::new(bytes.clone()),
            bytes: RefCell::new(bytes),
            ..Self::default()
        }
    }

    fn operation(&self, operation: Operation) -> io::Result<()> {
        let mut operations = self.operations.borrow_mut();
        operations.push(operation);
        if self.fail_at == Some(operations.len()) {
            return Err(io::Error::other("injected page I/O failure"));
        }
        Ok(())
    }

    fn write_prefix(&self, buffer: &[u8]) {
        let start = usize::try_from(self.position).expect("fixture offset fits usize");
        let mut bytes = self.bytes.borrow_mut();
        let length = bytes.len().max(start + buffer.len());
        bytes.resize(length, 0);
        bytes[start..start + buffer.len()].copy_from_slice(buffer);
        if self.incremental_sync {
            self.dirty_ranges
                .borrow_mut()
                .push(start..start + buffer.len());
        }
    }
}

impl VfsFile for MemoryFile {
    fn try_clone(&self) -> io::Result<Self> {
        Err(io::ErrorKind::Unsupported.into())
    }

    fn file_len(&self) -> io::Result<u64> {
        if self.fail_len.get() {
            return Err(io::Error::other("injected metadata failure"));
        }
        Ok(self.bytes.borrow().len() as u64)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        if self.max_len.is_some_and(|max_len| len > max_len) {
            return Err(io::Error::other("injected storage capacity exhausted"));
        }
        let length = usize::try_from(len).map_err(|_| io::ErrorKind::InvalidInput)?;
        let mut bytes = self.bytes.borrow_mut();
        let previous = bytes.len();
        bytes.resize(length, 0);
        if self.incremental_sync {
            self.dirty_ranges
                .borrow_mut()
                .push(previous.min(length)..previous.max(length));
        }
        Ok(())
    }

    fn write_all(&mut self, buffer: &[u8]) -> io::Result<()> {
        let end = self
            .position
            .checked_add(buffer.len() as u64)
            .ok_or(io::ErrorKind::InvalidInput)?;
        if self.max_len.is_some_and(|max_len| end > max_len) {
            return Err(io::Error::other("injected storage capacity exhausted"));
        }
        if let Err(error) = self.operation(Operation::Write(self.position, buffer.len())) {
            self.write_prefix(&buffer[..self.fail_prefix.unwrap_or(buffer.len() / 2)]);
            return Err(error);
        }
        if self.failed_write_offset.is_none()
            && self
                .fail_write_range
                .as_ref()
                .is_some_and(|range| range.contains(&self.position))
        {
            self.fail_write_range = None;
            self.failed_write_offset = Some(self.position);
            self.write_prefix(&buffer[..buffer.len() / 2]);
            return Err(io::Error::other("injected torn home-page write"));
        }
        self.write_prefix(buffer);
        self.position += buffer.len() as u64;
        Ok(())
    }

    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let start = usize::try_from(self.position).map_err(|_| io::ErrorKind::InvalidInput)?;
        let bytes = self.bytes.borrow();
        let count = bytes.len().saturating_sub(start).min(buffer.len()).min(31);
        if count > 0 {
            buffer[..count].copy_from_slice(&bytes[start..start + count]);
        }
        self.position += count as u64;
        Ok(count)
    }

    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.position = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
            SeekFrom::End(offset) => self.file_len()?.checked_add_signed(offset),
        }
        .ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.position)
    }

    fn sync_all(&self) -> io::Result<()> {
        self.operation(Operation::Sync)?;
        if self.incremental_sync {
            let bytes = self.bytes.borrow();
            let mut durable = self.durable.borrow_mut();
            durable.resize(bytes.len(), 0);
            for range in self.dirty_ranges.borrow_mut().drain(..) {
                let range = range.start.min(bytes.len())..range.end.min(bytes.len());
                durable[range.clone()].copy_from_slice(&bytes[range]);
            }
        } else {
            *self.durable.borrow_mut() = self.bytes.borrow().clone();
        }
        Ok(())
    }
}

impl VfsFile for &mut MemoryFile {
    fn try_clone(&self) -> io::Result<Self> {
        Err(io::ErrorKind::Unsupported.into())
    }
    fn file_len(&self) -> io::Result<u64> {
        MemoryFile::file_len(self)
    }
    fn set_len(&self, size: u64) -> io::Result<()> {
        MemoryFile::set_len(self, size)
    }
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        MemoryFile::write_all(self, bytes)
    }
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        MemoryFile::read(self, bytes)
    }
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        MemoryFile::seek(self, pos)
    }
    fn sync_all(&self) -> io::Result<()> {
        MemoryFile::sync_all(self)
    }
}
