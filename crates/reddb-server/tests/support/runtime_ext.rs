#![allow(dead_code)]

use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::RedDBRuntime;

pub trait RuntimeTestExt {
    fn exec(&self, query: &str) -> RuntimeQueryResult;
}

impl RuntimeTestExt for RedDBRuntime {
    #[track_caller]
    fn exec(&self, query: &str) -> RuntimeQueryResult {
        self.execute_query(query)
            .unwrap_or_else(|err| panic!("query failed: {query}\nerror: {err:?}"))
    }
}
