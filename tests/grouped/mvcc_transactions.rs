#![allow(dead_code)]

#[path = "mvcc_transactions/docs_transaction_guarantees.rs"]
mod docs_transaction_guarantees;
#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;

#[path = "mvcc_transactions/e2e_commit_time_effect_invariant.rs"]
mod e2e_commit_time_effect_invariant;

#[path = "mvcc_transactions/e2e_cross_model_tx.rs"]
mod e2e_cross_model_tx;

#[path = "mvcc_transactions/e2e_isolation_levels.rs"]
mod e2e_isolation_levels;

#[path = "mvcc_transactions/e2e_mvcc_delete_tombstones.rs"]
mod e2e_mvcc_delete_tombstones;

#[path = "mvcc_transactions/e2e_mvcc_dml_target_scans.rs"]
mod e2e_mvcc_dml_target_scans;

#[path = "mvcc_transactions/e2e_mvcc_first_committer_wins.rs"]
mod e2e_mvcc_first_committer_wins;

#[path = "mvcc_transactions/e2e_concurrent_multi_writer_harness.rs"]
mod e2e_concurrent_multi_writer_harness;

#[path = "mvcc_transactions/e2e_autocommit_index_visibility.rs"]
mod e2e_autocommit_index_visibility;

#[path = "mvcc_transactions/e2e_mvcc_index_recheck.rs"]
mod e2e_mvcc_index_recheck;

#[path = "mvcc_transactions/e2e_mvcc_logical_lookup.rs"]
mod e2e_mvcc_logical_lookup;

#[path = "mvcc_transactions/e2e_mvcc_read_resolver_conformance.rs"]
mod e2e_mvcc_read_resolver_conformance;

#[path = "mvcc_transactions/e2e_mvcc_vacuum.rs"]
mod e2e_mvcc_vacuum;

#[path = "mvcc_transactions/e2e_savepoint_update_reversal.rs"]
mod e2e_savepoint_update_reversal;

#[path = "mvcc_transactions/e2e_savepoints.rs"]
mod e2e_savepoints;

#[path = "mvcc_transactions/e2e_ssi_serializable.rs"]
mod e2e_ssi_serializable;

#[path = "mvcc_transactions/e2e_txcommitbatch_wal.rs"]
mod e2e_txcommitbatch_wal;
