#![allow(unexpected_cfgs)]

extern crate reddb_server as reddb;

#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;

#[path = "cluster/adr0089_edge_http_e2e.rs"]
mod adr0089_edge_http_e2e;
#[path = "cluster/adr0089_live_edge_gateway.rs"]
mod adr0089_live_edge_gateway;
#[path = "cluster/adr0089_live_support_smoke.rs"]
mod adr0089_live_support_smoke;
#[path = "cluster/adr0089_step3_partition_placement_e2e.rs"]
mod adr0089_step3_partition_placement_e2e;
#[path = "cluster/adr0089_step6_causal_agent_memory_e2e.rs"]
mod adr0089_step6_causal_agent_memory_e2e;
#[path = "cluster/adr0089_step6_telemetry_e2e.rs"]
mod adr0089_step6_telemetry_e2e;
#[path = "cluster/cluster_live_migration_e2e.rs"]
mod cluster_live_migration_e2e;
#[path = "cluster/cluster_multi_writer_runtime_e2e.rs"]
mod cluster_multi_writer_runtime_e2e;
#[path = "cluster/cluster_queue_subscribe_e2e.rs"]
mod cluster_queue_subscribe_e2e;
#[path = "cluster/cluster_sharded_multi_writer_e2e.rs"]
mod cluster_sharded_multi_writer_e2e;
#[path = "cluster/cluster_single_range_txn_credits_e2e.rs"]
mod cluster_single_range_txn_credits_e2e;
#[path = "cluster/cluster_step2_drain_replace_e2e.rs"]
mod cluster_step2_drain_replace_e2e;
#[path = "cluster/cluster_step2_identity_placement_e2e.rs"]
mod cluster_step2_identity_placement_e2e;
#[path = "cluster/cluster_step2_voter_reconfig_e2e.rs"]
mod cluster_step2_voter_reconfig_e2e;
#[path = "cluster/cluster_strict_durability_e2e.rs"]
mod cluster_strict_durability_e2e;
#[path = "cluster/election_consensus_e2e.rs"]
mod election_consensus_e2e;
#[path = "cluster/hot_failover_and_swapdb_e2e.rs"]
mod hot_failover_and_swapdb_e2e;
#[path = "cluster/lease_start_local_files.rs"]
mod lease_start_local_files;
#[path = "cluster/multi_writer_cluster_drill_e2e.rs"]
mod multi_writer_cluster_drill_e2e;
#[path = "cluster/regional_auto_failover_e2e.rs"]
mod regional_auto_failover_e2e;
#[path = "cluster/server_bootstrap_boot_path.rs"]
mod server_bootstrap_boot_path;
#[path = "cluster/serverless_file_runtime.rs"]
mod serverless_file_runtime;
#[path = "cluster/serverless_multi_writer_runtime_e2e.rs"]
mod serverless_multi_writer_runtime_e2e;
#[path = "cluster/serverless_multiprocess_failover_e2e.rs"]
mod serverless_multiprocess_failover_e2e;
#[path = "cluster/serverless_wal_archive_takeover.rs"]
mod serverless_wal_archive_takeover;
#[path = "cluster/supervisor_auto_failover_e2e.rs"]
mod supervisor_auto_failover_e2e;
#[path = "cluster/witness_failover_e2e.rs"]
mod witness_failover_e2e;
