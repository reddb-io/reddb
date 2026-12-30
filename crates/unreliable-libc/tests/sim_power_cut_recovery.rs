#![allow(clippy::unwrap_used)]

use reddb_file::{FaultClass, FaultRecord, SimulationContext};
use std::collections::BTreeSet;
use std::path::Path;
use unreliable_libc::vfs::POWER_CUT_MESSAGE;
use unreliable_libc::wal_workload::{MANIFEST_FILE_NAME, MANIFEST_TEMP_NAME, WAL_FILE_NAME};
use unreliable_libc::{
    decode_manifest, recover_and_check, run_wal_workload_on, RecoveryError, RecoveryReport,
    SimFaultConfig, SimVfs,
};

const SIM_DIR: &str = "/db";
const SEED_COUNT: u64 = 256;
const FAULT_SEED_COUNT: u64 = 64;

fn config_for(seed: u64) -> SimFaultConfig {
    SimFaultConfig {
        enospc_ppm: 30_000 + (seed % 7) * 10_000,
        drop_fsync_ppm: 40_000 + (seed % 5) * 12_000,
        reorder_fsync_ppm: 50_000 + (seed % 3) * 20_000,
        revert_rename_ppm: 100_000 + (seed % 4) * 50_000,
        torn_rename_ppm: 80_000 + (seed % 6) * 20_000,
        power_cut_after: Some(4 + seed % 60),
        ..SimFaultConfig::none()
    }
}

fn run_seed(seed: u64, cfg: SimFaultConfig) -> RecoveryReport {
    let vfs = SimVfs::new(seed, cfg);
    match run_wal_workload_on(&vfs, Path::new(SIM_DIR), seed) {
        Ok(_) => {}
        Err(err) => {
            let msg = err.to_string();
            let os = err.raw_os_error();
            assert!(
                msg.contains(POWER_CUT_MESSAGE) || os == Some(28) || os == Some(5),
                "SEED={seed}: unexpected workload error: {err}"
            );
        }
    }

    let crash_dir = tempfile::tempdir().unwrap();
    vfs.materialize(crash_dir.path()).unwrap();

    let report = match recover_and_check(crash_dir.path()) {
        Ok(report) => report,
        Err(err) => panic!(
            "recovery invariant violated for SEED={seed}: {err}\n\
             reproduce with: SEED={seed} cargo nextest run -p unreliable-libc --test sim_power_cut_recovery"
        ),
    };

    assert_manifest_consistent(seed, crash_dir.path(), &report);
    report
}

fn assert_manifest_consistent(seed: u64, dir: &Path, report: &RecoveryReport) {
    let manifest = std::fs::read(dir.join(MANIFEST_FILE_NAME)).unwrap_or_default();
    if let Some((_generation, committed_lsn)) = decode_manifest(&manifest) {
        assert!(
            committed_lsn <= report.last_committed_lsn,
            "SEED={seed}: manifest committed_lsn {committed_lsn} ahead of WAL {}",
            report.last_committed_lsn
        );
    }
    assert_ne!(MANIFEST_FILE_NAME, MANIFEST_TEMP_NAME);
}

fn seeds() -> Vec<u64> {
    match std::env::var("SEED") {
        Ok(raw) => match raw.parse::<u64>() {
            Ok(seed) => vec![seed],
            Err(_) => (0..SEED_COUNT).collect(),
        },
        Err(_) => (0..SEED_COUNT).collect(),
    }
}

#[test]
fn power_cut_recovery_holds_across_seeds() {
    for seed in seeds() {
        let report = run_seed(seed, config_for(seed));
        if let Some(sb_lsn) = report.superblock_committed_lsn {
            assert!(sb_lsn <= report.last_committed_lsn, "SEED={seed}");
        }
    }
}

#[test]
fn fault_free_sim_run_recovers_everything() {
    let vfs = SimVfs::new(123, SimFaultConfig::none());
    let outcome = run_wal_workload_on(&vfs, Path::new(SIM_DIR), 123).unwrap();
    let crash_dir = tempfile::tempdir().unwrap();
    vfs.materialize(crash_dir.path()).unwrap();
    let report = recover_and_check(crash_dir.path()).unwrap();
    assert_eq!(report.last_committed_lsn, outcome.last_committed_lsn);
    assert_eq!(report.torn_tail_bytes, 0);
    assert!(report.records_recovered > 0);
    assert_eq!(
        report.superblock_committed_lsn,
        Some(outcome.last_committed_lsn)
    );
    let manifest = std::fs::read(crash_dir.path().join(MANIFEST_FILE_NAME)).unwrap();
    assert_eq!(
        decode_manifest(&manifest).map(|(_, lsn)| lsn),
        Some(outcome.last_committed_lsn)
    );
}

#[test]
fn same_seed_recovers_identically() {
    let a = run_seed(4242, config_for(4242));
    let b = run_seed(4242, config_for(4242));
    assert_eq!(a, b, "recovery must be reproducible by seed");
}

#[test]
fn enospc_alone_never_violates_invariants() {
    let cfg = SimFaultConfig {
        enospc_ppm: 150_000,
        ..SimFaultConfig::none()
    };
    for seed in 0..64u64 {
        run_seed(seed, cfg);
    }
}

#[test]
fn dropped_and_reordered_fsync_never_resurrect_data() {
    let cfg = SimFaultConfig {
        drop_fsync_ppm: 200_000,
        reorder_fsync_ppm: 200_000,
        power_cut_after: Some(20),
        ..SimFaultConfig::none()
    };
    for seed in 0..64u64 {
        run_seed(seed, cfg);
    }
}

#[test]
fn same_seed_produces_byte_identical_buggify_trace_log() {
    fn trace_for(seed: u64) -> Vec<u8> {
        let context = SimulationContext::new(seed);
        let guard = context.install();
        let _ = run_seed(seed, config_for(seed));
        guard.trace()
    }

    let first = trace_for(4242);
    let second = trace_for(4242);
    assert_eq!(
        first, second,
        "same seed must produce byte-identical trace logs"
    );

    let trace = String::from_utf8(first).unwrap();
    assert!(trace.contains("env=REDDB_TURBO_CRASH_AT"));
    assert!(trace.contains("point=simvfs_"));
}

#[test]
fn pinned_regression_seed_1337() {
    let report = run_seed(1337, config_for(1337));
    if let Some(sb_lsn) = report.superblock_committed_lsn {
        assert!(sb_lsn <= report.last_committed_lsn);
    }
}

fn fault_class_config_for(seed: u64) -> SimFaultConfig {
    SimFaultConfig {
        torn_write_ppm: 20_000,
        misdirected_write_ppm: 15_000,
        lost_write_ppm: 15_000,
        bit_rot_ppm: 150_000,
        power_cut_after: Some(6 + seed % 60),
        ..SimFaultConfig::none()
    }
}

struct FaultOutcome {
    faults: Vec<FaultRecord>,
    recovery: Result<RecoveryReport, RecoveryError>,
}

impl FaultOutcome {
    fn classes(&self) -> BTreeSet<FaultClass> {
        self.faults.iter().map(|record| record.class).collect()
    }

    fn touched_a_recovered_object(&self) -> bool {
        self.faults
            .iter()
            .any(|record| !record.file.ends_with(MANIFEST_TEMP_NAME))
    }
}

fn run_fault_seed(seed: u64, cfg: SimFaultConfig) -> FaultOutcome {
    let vfs = SimVfs::new(seed, cfg);
    if let Err(err) = run_wal_workload_on(&vfs, Path::new(SIM_DIR), seed) {
        let msg = err.to_string();
        let os = err.raw_os_error();
        assert!(
            msg.contains(POWER_CUT_MESSAGE) || os == Some(28) || os == Some(5),
            "SEED={seed}: unexpected workload error: {err}"
        );
    }

    let crash_dir = tempfile::tempdir().unwrap();
    vfs.materialize(crash_dir.path()).unwrap();
    let recovery = recover_and_check(crash_dir.path());

    FaultOutcome {
        faults: vfs.fault_log(),
        recovery,
    }
}

#[test]
fn all_four_fault_classes_are_injected_logged_and_attributable() {
    let mut observed: BTreeSet<FaultClass> = BTreeSet::new();

    for seed in fault_seeds() {
        let outcome = run_fault_seed(seed, fault_class_config_for(seed));
        observed.extend(outcome.classes());

        for record in &outcome.faults {
            assert!(!record.file.is_empty(), "SEED={seed}: fault names no file");
            assert!(
                record.length > 0,
                "SEED={seed}: fault covers no bytes: {record}"
            );
        }

        match &outcome.recovery {
            Ok(report) => {
                if let Some(sb_lsn) = report.superblock_committed_lsn {
                    assert!(sb_lsn <= report.last_committed_lsn, "SEED={seed}");
                }
            }
            Err(err) => {
                assert!(
                    !outcome.faults.is_empty(),
                    "SEED={seed}: oracle violated with no injected fault: {err}\n\
                     reproduce with: SEED={seed} cargo nextest run -p unreliable-libc \
                     --test sim_power_cut_recovery"
                );
                assert!(
                    outcome.touched_a_recovered_object(),
                    "SEED={seed}: oracle violated but every fault hit a staging file: {err}\n\
                     fault log:\n{}",
                    outcome
                        .faults
                        .iter()
                        .map(|record| format!("  {record}\n"))
                        .collect::<String>()
                );
            }
        }
    }

    if std::env::var("SEED").is_err() {
        assert_eq!(
            observed,
            FaultClass::ALL.into_iter().collect::<BTreeSet<_>>(),
            "the campaign must exercise every named class across the sweep"
        );
    }
}

#[test]
fn named_classes_are_off_in_the_crash_only_campaign() {
    for seed in fault_seeds() {
        let outcome = run_fault_seed(seed, config_for(seed));
        assert!(
            outcome.faults.is_empty(),
            "SEED={seed}: a crash-only campaign must inject no named fault"
        );
        outcome
            .recovery
            .unwrap_or_else(|err| panic!("SEED={seed}: crash-only recovery must hold: {err}"));
    }
}

#[test]
fn same_seed_produces_an_identical_fault_schedule() {
    let schedule = |seed: u64| {
        run_fault_seed(seed, fault_class_config_for(seed))
            .faults
            .iter()
            .map(|record| format!("{record}\n"))
            .collect::<String>()
    };

    let first = schedule(4242);
    assert!(!first.is_empty(), "seed 4242 must inject something");
    assert_eq!(first, schedule(4242), "same seed → same fault schedule");
    assert_ne!(first, schedule(4243), "different seeds must diverge");
}

#[test]
fn crash_plus_torn_write_composes_deterministically() {
    let cfg = SimFaultConfig {
        torn_write_ppm: 60_000,
        power_cut_after: Some(30),
        ..SimFaultConfig::none()
    };
    let run = |seed: u64| {
        let outcome = run_fault_seed(seed, cfg);
        let log = outcome
            .faults
            .iter()
            .map(|record| format!("{record}\n"))
            .collect::<String>();
        (log, format!("{:?}", outcome.recovery))
    };

    for seed in 0..16u64 {
        let first = run(seed);
        assert!(
            first.0.contains("class=torn_write") || first.1.contains("Ok"),
            "SEED={seed}: a torn write must either land or leave recovery clean"
        );
        assert_eq!(
            first,
            run(seed),
            "SEED={seed}: crash + torn_write must replay"
        );
    }
}

#[test]
fn bit_rot_in_the_wal_is_detected_not_silently_accepted() {
    let cfg = SimFaultConfig::none().with_fault_class(FaultClass::BitRot, 1_000_000);

    for seed in 0..32u64 {
        let outcome = run_fault_seed(seed, cfg);

        let rotted_wal = outcome.faults.iter().any(|record| {
            record.class == FaultClass::BitRot && record.file.ends_with(WAL_FILE_NAME)
        });
        assert!(rotted_wal, "SEED={seed}: bit_rot at 1e6 must rot the WAL");

        match outcome.recovery {
            Err(_) => {}
            Ok(report) => assert!(
                report.torn_tail_bytes > 0,
                "SEED={seed}: a rotted WAL recovered clean — silent corruption"
            ),
        }
    }
}

#[test]
fn lost_writes_never_resurrect_a_commit() {
    let cfg = SimFaultConfig::none().with_fault_class(FaultClass::LostWrite, 80_000);
    for seed in 0..32u64 {
        let outcome = run_fault_seed(seed, cfg);
        if let Ok(report) = outcome.recovery {
            if let Some(sb_lsn) = report.superblock_committed_lsn {
                assert!(sb_lsn <= report.last_committed_lsn, "SEED={seed}");
            }
        }
    }
}

fn fault_seeds() -> Vec<u64> {
    match std::env::var("SEED") {
        Ok(raw) => match raw.parse::<u64>() {
            Ok(seed) => vec![seed],
            Err(_) => (0..FAULT_SEED_COUNT).collect(),
        },
        Err(_) => (0..FAULT_SEED_COUNT).collect(),
    }
}
