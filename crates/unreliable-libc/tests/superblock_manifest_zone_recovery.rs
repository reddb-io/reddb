use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use reddb_file::dst::SECTOR_BYTES;
use reddb_file::{
    seal_paged_superblock_slot, select_paged_superblock, EmbeddedRdbArtifact, FaultClass,
    EMBEDDED_RDB_MANIFEST_0_OFFSET, EMBEDDED_RDB_SUPERBLOCK_0_OFFSET,
    EMBEDDED_RDB_SUPERBLOCK_1_OFFSET, EMBEDDED_RDB_SUPERBLOCK_SIZE, PAGED_SUPERBLOCK_SLOT_COUNT,
    PAGED_SUPERBLOCK_SLOT_SIZE, PAGED_SUPERBLOCK_ZONE_SIZE,
};
use unreliable_libc::vfs::POWER_CUT_MESSAGE;
use unreliable_libc::wal_workload::{MANIFEST_FILE_NAME, SUPERBLOCK_FILE_NAME};
use unreliable_libc::{
    decode_manifest, recover_and_check, run_wal_workload_on, SimFaultConfig, SimVfs,
};

const SIM_DIR: &str = "/db";

const SUPERBLOCK_LEN: usize = 4096;

const CRASH_POINT_SWEEP: u64 = 120;

const CAMPAIGN_SEED: u64 = 0x5B10_C4A5;

#[test]
fn the_superblock_copy_length_matches_the_file_layer() {
    assert_eq!(
        u64::try_from(SUPERBLOCK_LEN),
        Ok(EMBEDDED_RDB_SUPERBLOCK_SIZE)
    );
}

fn power_cut_only(after: u64) -> SimFaultConfig {
    SimFaultConfig {
        power_cut_after: Some(after),
        ..SimFaultConfig::none()
    }
}

#[test]
fn crash_at_every_point_of_the_superblock_and_manifest_sequence_recovers() {
    for crash_after in 1..=CRASH_POINT_SWEEP {
        let vfs = SimVfs::new(CAMPAIGN_SEED, power_cut_only(crash_after));
        match run_wal_workload_on(&vfs, Path::new(SIM_DIR), CAMPAIGN_SEED) {
            Ok(_) => {}
            Err(err) => assert!(err.to_string().contains(POWER_CUT_MESSAGE)),
        }

        let crash_dir = tempfile::tempdir().expect("");
        vfs.materialize(crash_dir.path()).expect("");

        let report = recover_and_check(crash_dir.path())
            .unwrap_or_else(|err| panic!("{crash_after} {err} {CAMPAIGN_SEED} {crash_after}"));
        let manifest = std::fs::read(crash_dir.path().join(MANIFEST_FILE_NAME)).unwrap_or_default();
        if let Some((generation, committed_lsn)) = decode_manifest(&manifest) {
            assert!(committed_lsn <= report.last_committed_lsn);
            if let Some(sb_generation) = report.superblock_generation {
                assert!(generation <= sb_generation);
            }
        }
    }
}

#[test]
fn once_both_slots_exist_no_crash_point_leaves_the_superblock_rootless() {
    for crash_after in 1..=CRASH_POINT_SWEEP {
        let vfs = SimVfs::new(CAMPAIGN_SEED, power_cut_only(crash_after));
        let _ = run_wal_workload_on(&vfs, Path::new(SIM_DIR), CAMPAIGN_SEED);

        let crash_dir = tempfile::tempdir().expect("");
        vfs.materialize(crash_dir.path()).expect("");

        let superblock =
            std::fs::read(crash_dir.path().join(SUPERBLOCK_FILE_NAME)).unwrap_or_default();
        if superblock.len() < 2 * 64 {
            continue;
        }
        recover_and_check(crash_dir.path()).unwrap_or_else(|err| panic!("{crash_after} {err}"));
    }
}

fn read_at(path: &Path, offset: u64, len: usize) -> Vec<u8> {
    let mut file = File::open(path).expect("");
    let mut buf = vec![0u8; len];
    file.seek(SeekFrom::Start(offset)).expect("");
    file.read_exact(&mut buf).expect("");
    buf
}

fn write_at(path: &Path, offset: u64, bytes: &[u8]) {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("");
    file.seek(SeekFrom::Start(offset)).expect("");
    file.write_all(bytes).expect("");
    file.sync_all().expect("");
}

fn temp_store(label: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::Builder::new()
        .prefix(&format!("reddb-dst-zone-{label}-"))
        .tempdir()
        .expect("");
    let path = dir.path().join("data.rdb");
    (dir, path)
}

fn apply_fault(path: &Path, offset: u64, len: usize, class: FaultClass, stale: &[u8]) {
    match class {
        FaultClass::TornWrite => {
            let cut = usize::try_from(SECTOR_BYTES).unwrap_or(512).min(len);
            let resume = u64::try_from(cut).unwrap_or(0);
            write_at(path, offset + resume, &stale[cut..]);
        }
        FaultClass::MisdirectedWrite => write_at(path, offset, stale),
        FaultClass::BitRot => {
            let mut byte = read_at(path, offset + 40, 1);
            byte[0] ^= 0x01;
            write_at(path, offset + 40, &byte);
        }
        FaultClass::LostWrite => write_at(path, offset, stale),
    }
}

#[test]
fn every_fault_class_against_one_superblock_copy_is_detected_and_survived() {
    for class in [
        FaultClass::TornWrite,
        FaultClass::BitRot,
        FaultClass::LostWrite,
    ] {
        let (_dir, path) = temp_store(class.name());
        EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-v1").expect("");
        let genesis = [
            read_at(&path, EMBEDDED_RDB_SUPERBLOCK_0_OFFSET, SUPERBLOCK_LEN),
            read_at(&path, EMBEDDED_RDB_SUPERBLOCK_1_OFFSET, SUPERBLOCK_LEN),
        ];

        let checkpointed = EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-v2").expect("");
        let newest = checkpointed.selected_superblock.copy_index;
        let newest_offset = if newest == 0 {
            EMBEDDED_RDB_SUPERBLOCK_0_OFFSET
        } else {
            EMBEDDED_RDB_SUPERBLOCK_1_OFFSET
        };

        apply_fault(
            &path,
            newest_offset,
            SUPERBLOCK_LEN,
            class,
            &genesis[usize::from(newest)],
        );
        let recovered =
            EmbeddedRdbArtifact::open(&path).unwrap_or_else(|err| panic!("{class} {err}"));
        assert_ne!(recovered.selected_superblock.copy_index, newest);
        let snapshot = EmbeddedRdbArtifact::read_snapshot(&recovered)
            .expect("")
            .expect("");
        assert_eq!(snapshot, b"RDST-v1".to_vec());
    }
}

#[test]
fn a_misdirected_superblock_write_is_detected_not_read_as_an_older_generation() {
    let (_dir, path) = temp_store("misdirected");
    EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-v1").expect("");
    EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-v2").expect("");
    let copy_zero = read_at(&path, EMBEDDED_RDB_SUPERBLOCK_0_OFFSET, SUPERBLOCK_LEN);
    write_at(&path, EMBEDDED_RDB_SUPERBLOCK_1_OFFSET, &copy_zero);
    let recovered = EmbeddedRdbArtifact::open(&path).expect("");
    assert_eq!(recovered.selected_superblock.copy_index, 0);
}

#[test]
fn both_superblock_copies_damaged_fails_the_open_by_name() {
    let (_dir, path) = temp_store("both_copies");
    EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-v1").expect("");

    for offset in [
        EMBEDDED_RDB_SUPERBLOCK_0_OFFSET,
        EMBEDDED_RDB_SUPERBLOCK_1_OFFSET,
    ] {
        apply_fault(&path, offset, SUPERBLOCK_LEN, FaultClass::BitRot, &[]);
    }

    let err = EmbeddedRdbArtifact::open(&path).expect_err("a rootless store must not open");
    let message = err.to_string();
    assert!(message.contains("superblock zone"));
    assert!(message.contains("salvage"));
}

#[test]
fn bit_rot_in_the_manifest_zone_fails_the_open_by_name() {
    let (_dir, path) = temp_store("manifest_rot");
    EmbeddedRdbArtifact::create_with_snapshot(&path, b"RDST-v1").expect("");

    apply_fault(
        &path,
        EMBEDDED_RDB_MANIFEST_0_OFFSET,
        4096,
        FaultClass::BitRot,
        &[],
    );

    let err = EmbeddedRdbArtifact::open(&path).expect_err("a rotted manifest must not open");
    let message = err.to_string();
    assert!(message.contains("manifest zone"));
    assert!(message.contains("salvage"));
}

fn paged_zone(generations: [u64; 2]) -> Vec<u8> {
    let mut zone = vec![0u8; PAGED_SUPERBLOCK_ZONE_SIZE];
    for copy_index in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
        let start = copy_index * PAGED_SUPERBLOCK_SLOT_SIZE;
        let slot = &mut zone[start..start + PAGED_SUPERBLOCK_SLOT_SIZE];
        reddb_file::init_database_header_page(slot, 3).expect("");
        seal_paged_superblock_slot(slot, copy_index, generations[copy_index]).expect("");
    }
    zone
}

#[test]
fn paged_zone_fault_classes_leave_exactly_one_trustworthy_copy() {
    let pristine = paged_zone([4, 5]);
    assert_eq!(select_paged_superblock(&pristine).expect("").generation, 5);
    let mut torn = pristine.clone();
    torn[PAGED_SUPERBLOCK_SLOT_SIZE + PAGED_SUPERBLOCK_SLOT_SIZE / 2..].fill(0);
    let selected = select_paged_superblock(&torn).expect("");
    assert_eq!((selected.copy_index, selected.generation), (0, 4));
    let mut rotted = pristine.clone();
    rotted[PAGED_SUPERBLOCK_SLOT_SIZE + 40] ^= 0x01;
    let selected = select_paged_superblock(&rotted).expect("");
    assert_eq!((selected.copy_index, selected.generation), (0, 4));
    let mut misdirected = pristine.clone();
    let (copy_zero, copy_one) = misdirected.split_at_mut(PAGED_SUPERBLOCK_SLOT_SIZE);
    copy_one.copy_from_slice(copy_zero);
    let selected = select_paged_superblock(&misdirected).expect("");
    assert_eq!((selected.copy_index, selected.generation), (0, 4));
    let lost = paged_zone([4, 3]);
    let selected = select_paged_superblock(&lost).expect("");
    assert_eq!((selected.copy_index, selected.generation), (0, 4));
    let mut both = pristine;
    both[40] ^= 0x01;
    both[PAGED_SUPERBLOCK_SLOT_SIZE + 40] ^= 0x01;
    assert!(select_paged_superblock(&both).is_none());
}
