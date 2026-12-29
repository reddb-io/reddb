#![allow(dead_code)]

use reddb::runtime::RuntimeQueryResult;
use reddb::RedDBRuntime;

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
