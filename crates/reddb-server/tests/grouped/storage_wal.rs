#![allow(unexpected_cfgs)]

#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;

#[path = "storage_wal/agg_spill_failure_recovery.rs"]
mod agg_spill_failure_recovery;
#[path = "storage_wal/append_only_segment_runtime.rs"]
mod append_only_segment_runtime;
#[path = "storage_wal/automatic_history_reclamation.rs"]
mod automatic_history_reclamation;
#[path = "storage_wal/bounded_disk_residency.rs"]
mod bounded_disk_residency;
#[path = "storage_wal/bounded_write_progress.rs"]
mod bounded_write_progress;
#[path = "storage_wal/btree_delete_stack.rs"]
mod btree_delete_stack;
#[path = "storage_wal/btree_mixed_width_split.rs"]
mod btree_mixed_width_split;
#[path = "storage_wal/cache_topology_spike_contract.rs"]
mod cache_topology_spike_contract;
#[path = "storage_wal/checkpoint_bulk_append.rs"]
mod checkpoint_bulk_append;
#[path = "storage_wal/checkpoint_concurrent_transaction.rs"]
mod checkpoint_concurrent_transaction;
#[path = "storage_wal/checkpoint_gc_provenance.rs"]
mod checkpoint_gc_provenance;
#[path = "storage_wal/checkpoint_hidden_rows.rs"]
mod checkpoint_hidden_rows;
#[path = "storage_wal/checkpoint_idle_pressure.rs"]
mod checkpoint_idle_pressure;
#[path = "storage_wal/checkpoint_index_removals.rs"]
mod checkpoint_index_removals;
#[path = "storage_wal/checkpoint_open_transaction.rs"]
mod checkpoint_open_transaction;
#[path = "storage_wal/checkpoint_sealed_preimage.rs"]
mod checkpoint_sealed_preimage;
#[path = "storage_wal/checkpoint_sparse_update.rs"]
mod checkpoint_sparse_update;
#[path = "storage_wal/cold_append_checkpoint.rs"]
mod cold_append_checkpoint;
#[path = "storage_wal/cold_catalog.rs"]
mod cold_catalog;
#[path = "storage_wal/cold_control_events.rs"]
mod cold_control_events;
#[path = "storage_wal/cold_materialized_views.rs"]
mod cold_materialized_views;
#[path = "storage_wal/commit_ack_durability.rs"]
mod commit_ack_durability;
#[path = "storage_wal/compact_native_storage_benchmark.rs"]
mod compact_native_storage_benchmark;
#[path = "storage_wal/cross_model_crash_recovery.rs"]
mod cross_model_crash_recovery;
#[path = "storage_wal/dead_storage_modules.rs"]
mod dead_storage_modules;
#[path = "storage_wal/decimal_storage.rs"]
mod decimal_storage;
#[path = "storage_wal/declared_type_persistence.rs"]
mod declared_type_persistence;
#[path = "storage_wal/durability_after_restart.rs"]
mod durability_after_restart;
#[path = "storage_wal/durability_mode_change.rs"]
mod durability_mode_change;
#[path = "storage_wal/embedded_rdb_skeleton.rs"]
mod embedded_rdb_skeleton;
#[path = "storage_wal/empty_schema_persistence.rs"]
mod empty_schema_persistence;
#[path = "storage_wal/ephemeral_store_1786.rs"]
mod ephemeral_store_1786;
#[path = "storage_wal/generation_thread_stack.rs"]
mod generation_thread_stack;
#[path = "storage_wal/index_integrity_recovery.rs"]
mod index_integrity_recovery;
#[path = "storage_wal/index_mvcc_fault_recovery.rs"]
mod index_mvcc_fault_recovery;
#[path = "storage_wal/inline_config_read_gate_1743.rs"]
mod inline_config_read_gate_1743;
#[path = "storage_wal/integration_turbo_boot_rebuild.rs"]
mod integration_turbo_boot_rebuild;
#[path = "storage_wal/integration_turbo_snapshot.rs"]
mod integration_turbo_snapshot;
#[path = "storage_wal/integration_turboquant_blocked_layout.rs"]
mod integration_turboquant_blocked_layout;
#[path = "storage_wal/issue_704_btree_rebuild_spills_oversized.rs"]
mod issue_704_btree_rebuild_spills_oversized;
#[path = "storage_wal/legacy_pager_v117.rs"]
mod legacy_pager_v117;
#[path = "storage_wal/log_after_a_power_cut.rs"]
mod log_after_a_power_cut;
#[path = "storage_wal/many_small_collections.rs"]
mod many_small_collections;
#[path = "storage_wal/mcu_rdb_interop.rs"]
mod mcu_rdb_interop;
#[path = "storage_wal/native_artifact_shrink.rs"]
mod native_artifact_shrink;
#[path = "storage_wal/native_paged_read_only.rs"]
mod native_paged_read_only;
#[path = "storage_wal/native_readiness_snapshot.rs"]
mod native_readiness_snapshot;
#[path = "storage_wal/native_rowref_join.rs"]
mod native_rowref_join;
#[path = "storage_wal/native_state_recovery.rs"]
mod native_state_recovery;
#[path = "storage_wal/no_metadata_sidecars.rs"]
mod no_metadata_sidecars;
#[path = "storage_wal/no_record_of_rows_that_are_gone.rs"]
mod no_record_of_rows_that_are_gone;
#[path = "storage_wal/offline_compaction.rs"]
mod offline_compaction;
#[path = "storage_wal/operational_backup_restore.rs"]
mod operational_backup_restore;
#[path = "storage_wal/paged_checkpoint_rebuild.rs"]
mod paged_checkpoint_rebuild;
#[path = "storage_wal/paged_stats_lock.rs"]
mod paged_stats_lock;
#[path = "storage_wal/pager_allocation_recovery.rs"]
mod pager_allocation_recovery;
#[path = "storage_wal/pager_flush_transaction.rs"]
mod pager_flush_transaction;
#[path = "storage_wal/pager_freelist_flush_recovery.rs"]
mod pager_freelist_flush_recovery;
#[path = "storage_wal/perf_and_space_truth.rs"]
mod perf_and_space_truth;
#[path = "storage_wal/phase1_zoned_rdb.rs"]
mod phase1_zoned_rdb;
#[path = "storage_wal/physical_delete_root_publication.rs"]
mod physical_delete_root_publication;
#[cfg(any(target_os = "linux", windows))]
#[path = "storage_wal/populated_cold_start.rs"]
mod populated_cold_start;
#[path = "storage_wal/rdb_capability_temperature.rs"]
mod rdb_capability_temperature;
#[path = "storage_wal/same_kv_key_after_a_save.rs"]
mod same_kv_key_after_a_save;
#[path = "storage_wal/same_row_after_a_save.rs"]
mod same_row_after_a_save;
#[path = "storage_wal/saved_column_readers.rs"]
mod saved_column_readers;
#[path = "storage_wal/server_disk_residency.rs"]
mod server_disk_residency;
#[path = "storage_wal/single_file_collection_model_recovery.rs"]
mod single_file_collection_model_recovery;
#[path = "storage_wal/store_fork_at_lsn.rs"]
mod store_fork_at_lsn;
#[path = "storage_wal/store_fork_profile.rs"]
mod store_fork_profile;
#[path = "storage_wal/store_fork_recovery.rs"]
mod store_fork_recovery;
#[path = "storage_wal/vacuum_rollback_visibility.rs"]
mod vacuum_rollback_visibility;
#[path = "storage_wal/vacuum_snapshot_horizon.rs"]
mod vacuum_snapshot_horizon;
#[path = "storage_wal/wal_vfs.rs"]
mod wal_vfs;
