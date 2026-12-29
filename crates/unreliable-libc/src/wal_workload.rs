use crate::prng::SplitMix64;
use crate::superblock::{self, Superblock};
use reddb_file::wal_header::{encode_wal_file_header, WAL_FILE_VERSION};
use reddb_file::wal_record::{encode_main_wal_record_frame, MainWalRecordFrame};
use reddb_file::{OpenMode, StdVfs, Vfs, VfsFile};
use std::io::{self, SeekFrom};
use std::path::Path;

pub const WAL_FILE_NAME: &str = "wal.log";
pub const SUPERBLOCK_FILE_NAME: &str = "super.block";
pub const MANIFEST_FILE_NAME: &str = "commit.manifest";
pub const MANIFEST_TEMP_NAME: &str = "commit.manifest.tmp";

const WORKLOAD_TERM: u64 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkloadOutcome {
    pub transactions_committed: u64,
    pub last_committed_lsn: u64,
    pub checkpoints: u64,
    pub format_version: u8,
}

pub fn run_wal_workload(dir: &Path, seed: u64) -> io::Result<WorkloadOutcome> {
    run_wal_workload_on(&StdVfs, dir, seed)
}

pub fn run_wal_workload_on<V: Vfs>(vfs: &V, dir: &Path, seed: u64) -> io::Result<WorkloadOutcome> {
    let mut rng = SplitMix64::new(seed ^ 0x5741_4C5F_5345_4544);

    let wal_path = dir.join(WAL_FILE_NAME);
    let sb_path = dir.join(SUPERBLOCK_FILE_NAME);

    let mut wal = vfs.open(&wal_path, OpenMode::create_truncate())?;
    wal.write_all(&encode_wal_file_header())?;
    wal.sync_all()?;

    let num_tx = 8 + rng.below(24);
    let checkpoint_interval = 3 + rng.below(3);

    let mut last_committed_lsn = 0u64;
    let mut generation = 0u64;
    let mut checkpoints = 0u64;
    let mut committed = 0u64;

    for tx_id in 1..=num_tx {
        append_frame(&mut wal, &MainWalRecordFrame::Begin { tx_id })?;

        let pages = 1 + rng.below(4);
        for page_index in 0..pages {
            let page_id = u32::try_from(tx_id * 16 + page_index).unwrap_or(u32::MAX);
            let payload_len = 1 + usize::try_from(rng.below(48)).unwrap_or(0);
            let mut data = vec![0u8; payload_len];
            rng.fill_bytes(&mut data);
            append_frame(
                &mut wal,
                &MainWalRecordFrame::PageWrite {
                    tx_id,
                    page_id,
                    data,
                },
            )?;
        }

        append_frame(&mut wal, &MainWalRecordFrame::Commit { tx_id })?;
        wal.sync_all()?;
        last_committed_lsn = tx_id;
        committed = tx_id;

        if tx_id % checkpoint_interval == 0 {
            append_frame(&mut wal, &MainWalRecordFrame::Checkpoint { lsn: tx_id })?;
            wal.sync_all()?;
            write_superblock(vfs, &sb_path, generation, last_committed_lsn)?;
            write_manifest_atomic(vfs, dir, generation, last_committed_lsn)?;
            generation += 1;
            checkpoints += 1;
        }
    }

    write_superblock(vfs, &sb_path, generation, last_committed_lsn)?;
    write_manifest_atomic(vfs, dir, generation, last_committed_lsn)?;
    checkpoints += 1;

    Ok(WorkloadOutcome {
        transactions_committed: committed,
        last_committed_lsn,
        checkpoints,
        format_version: WAL_FILE_VERSION,
    })
}

fn append_frame<F: VfsFile>(wal: &mut F, frame: &MainWalRecordFrame) -> io::Result<()> {
    let bytes = encode_main_wal_record_frame(frame, WORKLOAD_TERM)?;
    wal.write_all(&bytes)
}

fn write_superblock<V: Vfs>(
    vfs: &V,
    path: &Path,
    generation: u64,
    committed_lsn: u64,
) -> io::Result<()> {
    let slot = Superblock {
        generation,
        committed_lsn,
    }
    .encode();
    let mut file = vfs.open(path, OpenMode::create_keep())?;
    file.seek(SeekFrom::Start(superblock::slot_offset(generation)))?;
    file.write_all(&slot)?;
    file.sync_all()
}

fn write_manifest_atomic<V: Vfs>(
    vfs: &V,
    dir: &Path,
    generation: u64,
    committed_lsn: u64,
) -> io::Result<()> {
    let temp = dir.join(MANIFEST_TEMP_NAME);
    let live = dir.join(MANIFEST_FILE_NAME);
    let bytes = encode_manifest(generation, committed_lsn);

    let mut file = vfs.open(&temp, OpenMode::create_truncate())?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);

    vfs.rename(&temp, &live)?;
    vfs.sync_dir(dir)
}

pub const MANIFEST_BYTES: usize = 32;
const MANIFEST_MAGIC: &[u8; 8] = b"DSTMNFS1";

pub fn encode_manifest(generation: u64, committed_lsn: u64) -> [u8; MANIFEST_BYTES] {
    let mut out = [0u8; MANIFEST_BYTES];
    out[0..8].copy_from_slice(MANIFEST_MAGIC);
    out[8..16].copy_from_slice(&generation.to_le_bytes());
    out[16..24].copy_from_slice(&committed_lsn.to_le_bytes());
    let crc = crc32(&out[0..24]);
    out[24..28].copy_from_slice(&crc.to_le_bytes());
    out
}

pub fn decode_manifest(bytes: &[u8]) -> Option<(u64, u64)> {
    if bytes.len() < 28 || &bytes[0..8] != MANIFEST_MAGIC {
        return None;
    }
    let stored = u32::from_le_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]);
    if crc32(&bytes[0..24]) != stored {
        return None;
    }
    let generation = u64::from_le_bytes(bytes[8..16].try_into().ok()?);
    let committed_lsn = u64::from_le_bytes(bytes[16..24].try_into().ok()?);
    Some((generation, committed_lsn))
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(bytes);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fault_free_workload_commits_everything() {
        let dir = tempfile::tempdir().unwrap();
        let outcome = run_wal_workload(dir.path(), 123).unwrap();
        assert!(outcome.transactions_committed >= 8);
        assert_eq!(outcome.last_committed_lsn, outcome.transactions_committed);
        assert!(dir.path().join(WAL_FILE_NAME).exists());
        assert!(dir.path().join(SUPERBLOCK_FILE_NAME).exists());
        assert!(dir.path().join(MANIFEST_FILE_NAME).exists());
    }

    #[test]
    fn same_seed_produces_identical_wal_bytes() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        run_wal_workload(dir_a.path(), 777).unwrap();
        run_wal_workload(dir_b.path(), 777).unwrap();
        let wal_a = std::fs::read(dir_a.path().join(WAL_FILE_NAME)).unwrap();
        let wal_b = std::fs::read(dir_b.path().join(WAL_FILE_NAME)).unwrap();
        assert_eq!(wal_a, wal_b, "same seed must yield byte-identical WAL");
    }

    #[test]
    fn sim_and_std_produce_identical_wal_without_faults() {
        use crate::vfs::{SimFaultConfig, SimVfs};
        let std_dir = tempfile::tempdir().unwrap();
        run_wal_workload(std_dir.path(), 4242).unwrap();
        let std_wal = std::fs::read(std_dir.path().join(WAL_FILE_NAME)).unwrap();

        let sim = SimVfs::new(0, SimFaultConfig::none());
        run_wal_workload_on(&sim, Path::new("/sim"), 4242).unwrap();
        let sim_wal = sim
            .crash_image()
            .get(Path::new("/sim").join(WAL_FILE_NAME).as_path())
            .cloned()
            .unwrap();

        assert_eq!(std_wal, sim_wal, "Vfs routing must not change WAL bytes");
    }

    #[test]
    fn manifest_roundtrips_and_rejects_tears() {
        let bytes = encode_manifest(7, 42);
        assert_eq!(decode_manifest(&bytes), Some((7, 42)));
        let mut torn = bytes;
        torn[18] ^= 0xFF;
        assert_eq!(decode_manifest(&torn), None);
        assert_eq!(decode_manifest(&[]), None);
    }
}
