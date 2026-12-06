//! Create native data whose ingestion API is outside the embedded SQL/RPC driver.
#[path = "../tests/support/prometheus.rs"]
#[allow(dead_code)]
mod prometheus;

use reddb::catalog::CollectionModel;
use reddb::{RedDBOptions, RedDBRuntime, StorageDeployPreset};

fn main() {
    // Match the native CLI/FFI worker stack when building on Windows.
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(create_fixture)
        .expect("start fixture worker")
        .join()
        .expect("fixture worker");
}

fn create_fixture() {
    let path = std::env::args_os().nth(1).expect("fixture path");
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("single-file storage profile");
    let runtime = RedDBRuntime::with_options(options).expect("open fixture");
    runtime
        .execute_query("CREATE TABLE parity_mixed (name TEXT)")
        .expect("create collection");
    let mut contract = runtime
        .db()
        .collection_contract("parity_mixed")
        .expect("contract");
    contract.declared_model = CollectionModel::Mixed;
    runtime
        .db()
        .save_collection_contract(contract)
        .expect("mixed model");

    runtime
        .execute_query("CREATE METRICS parity_metrics")
        .expect("metrics");
    let request = prometheus::WriteRequest {
        timeseries: vec![prometheus::TimeSeries {
            labels: vec![prometheus::label("__name__", "requests_total")],
            samples: vec![prometheus::sample(7.5, 1_704_067_200_000)],
        }],
    };
    let (status, body) = prometheus::post_remote_write(runtime.clone(), "parity_metrics", &request);
    assert_eq!(status, 204, "Prometheus ingestion failed: {body}");

    let pager = std::sync::Arc::clone(runtime.db().store().pager().expect("paged fixture"));
    let auth = reddb::auth::AuthStore::with_vault_certificate(
        reddb::auth::AuthConfig::default(),
        pager,
        "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
    )
    .expect("synthetic test certificate");
    auth.ensure_vault_secret_key();
    runtime.set_auth_store(std::sync::Arc::new(auth));
    runtime
        .execute_query("CREATE VAULT parity_secrets")
        .expect("vault");
    runtime
        .execute_query("VAULT PUT parity_secrets.ticket = 'test-only'")
        .expect("secret");
    runtime.checkpoint().expect("persist fixture");
}
