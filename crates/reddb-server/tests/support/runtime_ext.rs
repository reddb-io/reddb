#![allow(dead_code)]

use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::{RedDBError, RedDBRuntime};
use reddb_types::Value;

pub trait RuntimeTestExt {
    fn exec(&self, query: &str) -> RuntimeQueryResult;
    fn exec_params(&self, query: &str, params: &[Value]) -> RuntimeQueryResult;
    fn exec_err(&self, query: &str) -> RedDBError;
    #[track_caller]
    fn rows(&self, query: &str) -> Vec<reddb_server::storage::query::UnifiedRecord> {
        self.exec(query).result.records
    }
}

impl RuntimeTestExt for RedDBRuntime {
    #[track_caller]
    fn exec(&self, query: &str) -> RuntimeQueryResult {
        self.execute_query(query)
            .unwrap_or_else(|err| panic!("{query} {err:?}"))
    }

    #[track_caller]
    fn exec_params(&self, query: &str, params: &[Value]) -> RuntimeQueryResult {
        self.execute_query_with_params(query, params)
            .unwrap_or_else(|err| panic!("{query} {err:?}"))
    }

    #[track_caller]
    fn exec_err(&self, query: &str) -> RedDBError {
        match self.execute_query(query) {
            Err(err) => err,
            Ok(res) => panic!("{query} {res:?}"),
        }
    }
}
