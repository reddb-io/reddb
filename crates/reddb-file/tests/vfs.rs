use reddb_file::{OpenMode, StdVfs, Vfs, VfsFile};
use std::io::SeekFrom;

#[test]
fn std_vfs_preserves_file_and_directory_operations() {
    let directory = tempfile::tempdir().expect("");
    let source = directory.path().join("source");
    let target = directory.path().join("target");
    let vfs = StdVfs;

    let mut file = vfs.open(&source, OpenMode::create_truncate()).expect("");
    file.write_all(b"reddb").expect("");
    file.sync_all().expect("");
    drop(file);

    vfs.rename(&source, &target).expect("");
    vfs.sync_dir(directory.path()).expect("");

    let mut file = vfs.open(&target, OpenMode::create_keep()).expect("");
    file.seek(SeekFrom::Start(0)).expect("");
    let mut bytes = [0; 5];
    let count = file.read(&mut bytes).expect("");

    assert_eq!(count, bytes.len());
    assert_eq!(&bytes, b"reddb");
}
