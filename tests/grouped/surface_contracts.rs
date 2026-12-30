#![allow(dead_code)]

#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;
#[path = "../support/mod.rs"]
mod support;

#[path = "surface_contracts/cross_binary_smoke.rs"]
mod cross_binary_smoke;

#[path = "surface_contracts/integration_rpc_stdio.rs"]
mod integration_rpc_stdio;

#[path = "surface_contracts/public_surface_contract_matrix.rs"]
mod public_surface_contract_matrix;

#[path = "surface_contracts/reddb_client_embedded.rs"]
mod reddb_client_embedded;

#[path = "surface_contracts/regress.rs"]
mod regress;

#[path = "surface_contracts/rql_conformance.rs"]
mod rql_conformance;

#[path = "surface_contracts/rql_browser_conformance.rs"]
mod rql_browser_conformance;

#[path = "surface_contracts/rql_reddb_conformance.rs"]
mod rql_reddb_conformance;

#[path = "surface_contracts/rql_sqlite_equivalence.rs"]
mod rql_sqlite_equivalence;

#[path = "surface_contracts/smoke_embedded.rs"]
mod smoke_embedded;

#[path = "surface_contracts/cross_transport_result_equivalence.rs"]
mod cross_transport_result_equivalence;

#[path = "surface_contracts/nextest_lane_config.rs"]
mod nextest_lane_config;
