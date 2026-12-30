extern crate reddb_server as reddb;

#[path = "support/runtime_ext.rs"]
#[allow(dead_code)]
mod runtime_ext;

#[path = "../../../tests/grouped/runtime_persistence/vault_capacity.rs"]
mod capacity;
#[path = "../../../tests/grouped/runtime_persistence/vault_chain_recovery.rs"]
mod chain_recovery;
#[path = "../../../tests/grouped/runtime_persistence/e2e_vault_sealed_storage.rs"]
mod sealed_storage;
