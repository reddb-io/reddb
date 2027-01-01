#![allow(unexpected_cfgs)]

#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;

#[path = "queues_streams/durable_streams_conformance.rs"]
mod durable_streams_conformance;
#[path = "queues_streams/event_filters.rs"]
mod event_filters;
#[path = "queues_streams/one_message_for_a_key.rs"]
mod one_message_for_a_key;
#[path = "queues_streams/queue_ack_nack_wire_compat_transport.rs"]
mod queue_ack_nack_wire_compat_transport;
#[path = "queues_streams/queue_delayed_messages.rs"]
mod queue_delayed_messages;
#[path = "queues_streams/queue_extend_lease.rs"]
mod queue_extend_lease;
#[path = "queues_streams/queue_extend_other_leases.rs"]
mod queue_extend_other_leases;
#[path = "queues_streams/queue_failed_delivery_crash.rs"]
mod queue_failed_delivery_crash;
#[path = "queues_streams/queue_policy_descriptor.rs"]
mod queue_policy_descriptor;
#[path = "queues_streams/queue_read_wait_cap_and_txn.rs"]
mod queue_read_wait_cap_and_txn;
#[path = "queues_streams/queue_read_wait_grpc_smoke.rs"]
mod queue_read_wait_grpc_smoke;
#[path = "queues_streams/queue_read_wait_http_smoke.rs"]
mod queue_read_wait_http_smoke;
#[path = "queues_streams/queue_read_wait_pg_wire_smoke.rs"]
mod queue_read_wait_pg_wire_smoke;
#[path = "queues_streams/queue_read_wait_redwire_smoke.rs"]
mod queue_read_wait_redwire_smoke;
#[path = "queues_streams/queue_read_wait_runtime.rs"]
mod queue_read_wait_runtime;
#[path = "queues_streams/queue_read_wait_telemetry.rs"]
mod queue_read_wait_telemetry;
#[path = "queues_streams/queue_retry_policy.rs"]
mod queue_retry_policy;
#[path = "queues_streams/queue_shaped_claim_lifecycle.rs"]
mod queue_shaped_claim_lifecycle;
#[path = "queues_streams/queue_transaction_recovery.rs"]
mod queue_transaction_recovery;
