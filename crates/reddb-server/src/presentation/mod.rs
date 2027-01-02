#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod admin_json;
pub(crate) mod cache;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod capabilities_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod catalog_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod cluster_status_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod deployment_json;
pub(crate) mod entity_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod graph_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod native_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod native_state_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod ops_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod query_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod query_plan_json;
pub(crate) mod query_result;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod query_result_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod query_result_server;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod query_result_toon;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod query_view;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod serverless_json;
