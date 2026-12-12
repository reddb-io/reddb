use std::sync::Arc;

use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_connection_id, clear_current_tenant,
};
use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use reddb_types::Value;

pub const CERTIFICATE: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

pub struct Scope;

impl Scope {
    pub fn reset() -> Self {
        clear_current_connection_id();
        clear_current_auth_identity();
        clear_current_tenant();
        Self
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        clear_current_connection_id();
        clear_current_auth_identity();
        clear_current_tenant();
    }
}

pub fn open_vault_runtime(options: RedDBOptions) -> (RedDBRuntime, Arc<AuthStore>) {
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    let pager = runtime.db().store().pager().cloned().expect("pager");
    let auth = Arc::new(
        AuthStore::with_vault_certificate(AuthConfig::default(), pager, CERTIFICATE)
            .expect("vault"),
    );
    auth.ensure_vault_secret_key();
    runtime.set_auth_store(Arc::clone(&auth));
    (runtime, auth)
}

pub fn exec(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

pub fn exec_all(runtime: &RedDBRuntime, stmts: &[&str]) {
    for sql in stmts {
        exec(runtime, sql);
    }
}

pub fn query_value(runtime: &RedDBRuntime, sql: &str, column: &str) -> Value {
    exec(runtime, sql).result.records[0]
        .get(column)
        .expect(column)
        .clone()
}
