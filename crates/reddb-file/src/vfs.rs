use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy)]
pub struct OpenMode {
    pub read: bool,
    pub write: bool,
    pub create: bool,
    pub truncate: bool,
    pub create_new: bool,
    pub write_through: bool,
}

impl OpenMode {
    pub fn create_truncate() -> Self {
        Self {
            read: false,
            write: true,
            create: true,
            truncate: true,
            create_new: false,
            write_through: false,
        }
    }

    pub fn create_keep() -> Self {
        Self {
            read: true,
            write: true,
            create: true,
            truncate: false,
            create_new: false,
            write_through: false,
        }
    }

    pub fn wal_write_through() -> Self {
        Self {
            read: true,
            write: true,
            create: true,
            truncate: false,
            create_new: false,
            write_through: true,
        }
    }

    pub fn read_only() -> Self {
        Self {
            read: true,
            write: false,
            create: false,
            truncate: false,
            create_new: false,
            write_through: false,
        }
    }

    pub fn create_new() -> Self {
        Self {
            read: false,
            write: true,
            create: false,
            truncate: false,
            create_new: true,
            write_through: false,
        }
    }

    pub fn create_keep_write() -> Self {
        Self {
            read: false,
            write: true,
            create: true,
            truncate: false,
            create_new: false,
            write_through: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VfsDirEntry {
    pub path: PathBuf,
    pub file_name: String,
    pub is_file: bool,
    pub is_dir: bool,
}

pub trait VfsFile: Sized {
    fn max_read_buffer_bytes(&self) -> usize {
        usize::MAX
    }
    fn try_clone(&self) -> io::Result<Self>;
    fn same_file(&self, _other: &Self) -> io::Result<bool> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "file identity is unavailable",
        ))
    }
    fn file_len(&self) -> io::Result<u64>;
    fn set_len(&self, len: u64) -> io::Result<()>;
    fn write_all(&mut self, buf: &[u8]) -> io::Result<()>;
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize>;
    fn read_exact(&mut self, mut buf: &mut [u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.read(buf) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(count) => buf = &mut buf[count..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
    fn read_exact_at(&self, _offset: u64, _buf: &mut [u8]) -> Option<io::Result<()>> {
        None
    }
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64>;
    fn sync_all(&self) -> io::Result<()>;
    fn sync_data(&self) -> io::Result<()> {
        self.sync_all()
    }
    fn is_write_through(&self) -> bool {
        false
    }
    fn try_disable_cow(&self) -> bool {
        false
    }
    fn reserve(&self, _offset: u64, _len: u64) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "file preallocation is not supported by this VFS",
        ))
    }
    #[cfg(target_os = "linux")]
    fn raw_fd(&self) -> Option<std::os::unix::io::RawFd> {
        None
    }
}

pub trait Vfs: Clone {
    type File: VfsFile;

    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;
    fn create_dir_all(&self, dir: &Path) -> io::Result<()>;
    fn read_dir(&self, dir: &Path) -> io::Result<Vec<VfsDirEntry>>;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    fn remove_dir_all(&self, path: &Path) -> io::Result<()>;
    fn exists(&self, path: &Path) -> bool;
    fn is_file(&self, path: &Path) -> bool;
    fn fs_profile(&self, _path: &Path) -> crate::fs_probe::FsProfile {
        crate::fs_probe::FsProfile::unknown()
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct StdVfs;

pub(crate) fn fsync_parent_dir(_path: &Path) {
    #[cfg(not(windows))]
    if let Some(parent) = _path.parent() {
        let _ = std::fs::File::open(parent).and_then(|dir| dir.sync_all());
    }
}

#[derive(Debug)]
pub struct StdFile {
    #[cfg(not(target_os = "wasi"))]
    file: std::fs::File,
    #[cfg(target_os = "wasi")]
    file: std::sync::Arc<std::fs::File>,
    write_through: bool,
}

#[cfg(windows)]
pub(crate) fn windows_file_id(file: &std::fs::File) -> io::Result<(u64, [u8; 16])> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        FileIdInfo, GetFileInformationByHandleEx, FILE_ID_INFO,
    };

    let mut info = FILE_ID_INFO::default();
    let result = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle() as _,
            FileIdInfo,
            (&mut info as *mut FILE_ID_INFO).cast(),
            std::mem::size_of::<FILE_ID_INFO>() as u32,
        )
    };
    if result == 0 {
        return Err(io::Error::last_os_error());
    }
    if info.FileId.Identifier == [0; 16] {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "file identity is not stable",
        ));
    }
    Ok((info.VolumeSerialNumber, info.FileId.Identifier))
}

pub fn file_read_exact_at(
    file: &std::fs::File,
    offset: u64,
    buf: &mut [u8],
) -> Option<io::Result<()>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        Some(file.read_exact_at(buf, offset))
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut remaining = buf;
        let mut pos = offset;
        while !remaining.is_empty() {
            match file.seek_read(remaining, pos) {
                Ok(0) => return Some(Err(io::ErrorKind::UnexpectedEof.into())),
                Ok(count) => {
                    remaining = &mut remaining[count..];
                    pos = match pos.checked_add(count as u64) {
                        Some(next) => next,
                        None => {
                            return Some(Err(io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "positional read offset overflow",
                            )));
                        }
                    };
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Some(Err(error)),
            }
        }
        Some(Ok(()))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (file, offset, buf);
        None
    }
}

impl VfsFile for StdFile {
    fn try_clone(&self) -> io::Result<Self> {
        #[cfg(target_os = "wasi")]
        return Ok(Self {
            file: std::sync::Arc::clone(&self.file),
            write_through: self.write_through,
        });
        #[cfg(not(target_os = "wasi"))]
        self.file.try_clone().map(|file| Self {
            file,
            write_through: self.write_through,
        })
    }

    fn same_file(&self, other: &Self) -> io::Result<bool> {
        let left = self.file.metadata()?;
        let right = other.file.metadata()?;
        if !left.is_file() || !right.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "manifest is not a regular file",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(left.dev() == right.dev() && left.ino() == right.ino())
        }
        #[cfg(windows)]
        {
            Ok(windows_file_id(&self.file)? == windows_file_id(&other.file)?)
        }
        #[cfg(not(any(unix, windows)))]
        {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "file identity is unavailable",
            ))
        }
    }

    fn file_len(&self) -> io::Result<u64> {
        self.file.metadata().map(|metadata| metadata.len())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.file.write_all(buf)
    }

    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        io::Read::read(&mut self.file, buf)
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> Option<io::Result<()>> {
        file_read_exact_at(&self.file, offset, buf)
    }

    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.file.seek(pos)
    }

    fn sync_all(&self) -> io::Result<()> {
        self.file.sync_all()
    }

    fn sync_data(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    fn is_write_through(&self) -> bool {
        self.write_through
    }

    fn try_disable_cow(&self) -> bool {
        crate::fs_probe::try_disable_cow_on_file(&self.file)
    }

    #[cfg(target_os = "linux")]
    fn reserve(&self, offset: u64, len: u64) -> io::Result<()> {
        use std::os::unix::io::AsRawFd;

        if len == 0 {
            return Ok(());
        }
        let result = unsafe {
            libc::fallocate(
                self.file.as_raw_fd(),
                libc::FALLOC_FL_KEEP_SIZE,
                offset as libc::off_t,
                len as libc::off_t,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    #[cfg(target_os = "linux")]
    fn raw_fd(&self) -> Option<std::os::unix::io::RawFd> {
        use std::os::unix::io::AsRawFd;
        Some(self.file.as_raw_fd())
    }
}

pub struct BorrowedStdFile<'a>(pub &'a mut std::fs::File);

impl VfsFile for BorrowedStdFile<'_> {
    fn try_clone(&self) -> std::io::Result<Self> {
        Err(std::io::ErrorKind::Unsupported.into())
    }
    fn file_len(&self) -> std::io::Result<u64> {
        self.0.metadata().map(|metadata| metadata.len())
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)
    }
    fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        std::io::Write::write_all(self.0, bytes)
    }
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        std::io::Read::read(self.0, bytes)
    }
    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> Option<std::io::Result<()>> {
        file_read_exact_at(self.0, offset, buf)
    }
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        std::io::Seek::seek(self.0, position)
    }
    fn sync_all(&self) -> std::io::Result<()> {
        self.0.sync_all()
    }
    fn sync_data(&self) -> std::io::Result<()> {
        self.0.sync_data()
    }
}

impl Vfs for StdVfs {
    type File = StdFile;

    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<StdFile> {
        let mut opts = std::fs::OpenOptions::new();
        opts.read(mode.read)
            .write(mode.write)
            .create(mode.create)
            .create_new(mode.create_new)
            .truncate(mode.truncate);
        let write_through = if mode.write_through {
            #[cfg(windows)]
            {
                use std::os::windows::fs::OpenOptionsExt;
                use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_WRITE_THROUGH;
                opts.custom_flags(FILE_FLAG_WRITE_THROUGH);
                true
            }
            #[cfg(target_os = "linux")]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.custom_flags(libc::O_DSYNC);
                true
            }
            #[cfg(not(any(windows, target_os = "linux")))]
            {
                false
            }
        } else {
            false
        };
        let file = opts.open(path)?;
        #[cfg(target_os = "wasi")]
        let file = std::sync::Arc::new(file);
        Ok(StdFile {
            file,
            write_through,
        })
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        std::fs::rename(from, to)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        #[cfg(windows)]
        {
            let _ = dir;
            Ok(())
        }
        #[cfg(not(windows))]
        {
            if !crate::fs_probe::FsProfile::probe_path(dir).supports_dir_sync {
                return Ok(());
            }
            std::fs::File::open(dir).and_then(|directory| directory.sync_all())
        }
    }

    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        std::fs::create_dir_all(dir)
    }

    fn read_dir(&self, dir: &Path) -> io::Result<Vec<VfsDirEntry>> {
        std::fs::read_dir(dir)?
            .map(|entry| {
                let entry = entry?;
                let file_type = entry.file_type()?;
                Ok(VfsDirEntry {
                    path: entry.path(),
                    file_name: entry.file_name().to_string_lossy().into_owned(),
                    is_file: file_type.is_file(),
                    is_dir: file_type.is_dir(),
                })
            })
            .collect()
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_dir_all(path)
    }

    fn exists(&self, path: &Path) -> bool {
        path.exists()
    }

    fn is_file(&self, path: &Path) -> bool {
        path.is_file()
    }

    fn fs_profile(&self, path: &Path) -> crate::fs_probe::FsProfile {
        crate::fs_probe::FsProfile::probe_path(path)
    }
}
