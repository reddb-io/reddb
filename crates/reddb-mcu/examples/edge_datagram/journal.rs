use super::Result;
use reddb_mcu::edge::{Destination, Sensor, StreamIdentity};
use reddb_mcu::file::{OpenMode, StdVfs, Vfs, VfsFile};
use std::path::Path;

pub(super) fn key(name: &str) -> Result<[u8; 32]> {
    let mut key = [0; 32];
    let value = std::env::var(name).map_err(|_| "missing or unreadable key variable")?;
    reddb_mcu::types::encoding::hex::decode_to_slice(&value, &mut key)
        .map_err(|_| "expected a key with 64 hex digits")?;
    Ok(key)
}

pub(super) fn open_sensor(
    journal: &str,
    mode: &str,
    id: StreamIdentity,
    capacity: u64,
) -> Result<(std::fs::File, Sensor<impl VfsFile + Send>)> {
    let destination = match mode {
        "standalone" => Destination::Standalone,
        "cluster" => Destination::ReplicatedCloud,
        "gateway" => Destination::RedundantGateway,
        _ => return Err("choose standalone, cluster or gateway".into()),
    };
    let journal = Path::new(journal);
    let mut lock = journal.as_os_str().to_owned();
    lock.push(".lock");
    let writer = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock)?;
    writer.try_lock()?;
    let file = StdVfs.open(journal, OpenMode::create_keep())?;
    let sensor = Sensor::open(
        file,
        capacity,
        id,
        destination,
        key("REDDB_SENSOR_UPSTREAM_KEY")?,
    )?;
    let parent = journal
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    StdVfs.sync_dir(parent)?;
    Ok((writer, sensor))
}
