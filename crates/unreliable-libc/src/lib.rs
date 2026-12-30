#![allow(clippy::unwrap_used)]

pub mod oracle;
pub mod prng;
pub mod superblock;
pub mod tm_commit_path;
pub mod value_equivalence;
pub mod vfs;
pub mod wal_workload;

pub use oracle::{recover_and_check, RecoveryError, RecoveryReport};
pub use prng::SplitMix64;
pub use tm_commit_path::{
    assert_tm_recovery_matches, recover_tm_commit_path, run_tm_commit_path_workload,
    run_tm_commit_path_workload_on, tm_commit_path_scenarios, TmCommitPathModel,
    TmCommitPathScenario, TmCommittedTx, TmRecoveredTx, TmWrite,
};
pub use value_equivalence::{
    canonical_value_corpus, recover_committed_values, run_typed_workload, CommittedTx,
    EquivalenceError, RecoveredTx, TypedModel,
};
pub use vfs::{SimFaultConfig, SimVfs};
pub use wal_workload::{
    decode_manifest, run_wal_workload, run_wal_workload_on, WorkloadOutcome, MANIFEST_FILE_NAME,
};
