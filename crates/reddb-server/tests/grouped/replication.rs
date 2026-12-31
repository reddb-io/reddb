#![allow(unexpected_cfgs)]

#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;

#[path = "replication/binary_wal_replication_cycles.rs"]
mod binary_wal_replication_cycles;
#[path = "replication/cascade_replication_e2e.rs"]
mod cascade_replication_e2e;
#[path = "replication/logical_wal_retention.rs"]
mod logical_wal_retention;
#[path = "replication/primary_replica_basebackup_runtime.rs"]
mod primary_replica_basebackup_runtime;
#[path = "replication/primary_replica_rebootstrap_runtime.rs"]
mod primary_replica_rebootstrap_runtime;
#[path = "replication/primary_replica_relay_runtime.rs"]
mod primary_replica_relay_runtime;
#[path = "replication/primary_replica_slot_catalog.rs"]
mod primary_replica_slot_catalog;
#[path = "replication/primary_replica_timeline_runtime.rs"]
mod primary_replica_timeline_runtime;
#[path = "replication/replica_first_copy.rs"]
mod replica_first_copy;
#[path = "replication/replication_log_cleanup.rs"]
mod replication_log_cleanup;
#[path = "replication/replication_metadata_internal.rs"]
mod replication_metadata_internal;
#[path = "replication/replication_reconnect_telemetry.rs"]
mod replication_reconnect_telemetry;
#[path = "replication/transactional_replication.rs"]
mod transactional_replication;
