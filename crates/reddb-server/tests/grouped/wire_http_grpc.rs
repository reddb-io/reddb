#![allow(unexpected_cfgs)]

#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;

#[path = "wire_http_grpc/ai_transport.rs"]
mod ai_transport;
#[path = "wire_http_grpc/caller_limit.rs"]
mod caller_limit;
#[path = "wire_http_grpc/consumer_incidents.rs"]
mod consumer_incidents;
#[path = "wire_http_grpc/e2e_issue_1042_ui_bridge.rs"]
mod e2e_issue_1042_ui_bridge;
#[path = "wire_http_grpc/e2e_issue_1044_remote_bridge.rs"]
mod e2e_issue_1044_remote_bridge;
#[path = "wire_http_grpc/e2e_issue_1047_server_ui.rs"]
mod e2e_issue_1047_server_ui;
#[path = "wire_http_grpc/e2e_issue_805_query_stream.rs"]
mod e2e_issue_805_query_stream;
#[path = "wire_http_grpc/e2e_issue_806_query_streaming.rs"]
mod e2e_issue_806_query_streaming;
#[path = "wire_http_grpc/e2e_issue_807_query_stream_cursor.rs"]
mod e2e_issue_807_query_stream_cursor;
#[path = "wire_http_grpc/e2e_issue_808_query_stream_cancel.rs"]
mod e2e_issue_808_query_stream_cancel;
#[path = "wire_http_grpc/e2e_issue_809_query_stream_matrix.rs"]
mod e2e_issue_809_query_stream_matrix;
#[path = "wire_http_grpc/engine_presentation_boundary.rs"]
mod engine_presentation_boundary;
#[path = "wire_http_grpc/grpc_compression_smoke.rs"]
mod grpc_compression_smoke;
#[path = "wire_http_grpc/grpc_large_answer.rs"]
mod grpc_large_answer;
#[path = "wire_http_grpc/pg_wire_tls_smoke.rs"]
mod pg_wire_tls_smoke;
#[path = "wire_http_grpc/primitive_wire_compat.rs"]
mod primitive_wire_compat;
#[path = "wire_http_grpc/query_request_contract.rs"]
mod query_request_contract;
#[path = "wire_http_grpc/redwire_tls_auth_smoke.rs"]
mod redwire_tls_auth_smoke;
#[path = "wire_http_grpc/stored_registrations.rs"]
mod stored_registrations;
