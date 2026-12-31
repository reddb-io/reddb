#![allow(unexpected_cfgs)]

#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;

#[path = "views_indexes_tx/as_of_in_a_subquery.rs"]
mod as_of_in_a_subquery;
#[path = "views_indexes_tx/concurrent_ddl_issue_2376.rs"]
mod concurrent_ddl_issue_2376;
#[path = "views_indexes_tx/document_body_updates.rs"]
mod document_body_updates;
#[path = "views_indexes_tx/document_btree_index_e2e.rs"]
mod document_btree_index_e2e;
#[path = "views_indexes_tx/drop_beside_an_open_transaction.rs"]
mod drop_beside_an_open_transaction;
#[path = "views_indexes_tx/index_name_exists.rs"]
mod index_name_exists;
#[path = "views_indexes_tx/multi_predicate_index_selection.rs"]
mod multi_predicate_index_selection;
#[path = "views_indexes_tx/result_cache_access.rs"]
mod result_cache_access;
#[path = "views_indexes_tx/result_cache_answers.rs"]
mod result_cache_answers;
#[path = "views_indexes_tx/statement_reuse.rs"]
mod statement_reuse;
#[path = "views_indexes_tx/statement_snapshot_retention.rs"]
mod statement_snapshot_retention;
#[path = "views_indexes_tx/versioned_transaction_updates.rs"]
mod versioned_transaction_updates;
#[path = "views_indexes_tx/view_joins_and_writes.rs"]
mod view_joins_and_writes;
#[path = "views_indexes_tx/view_limits.rs"]
mod view_limits;
#[path = "views_indexes_tx/view_select.rs"]
mod view_select;
#[path = "views_indexes_tx/views_after_restart.rs"]
mod views_after_restart;
#[path = "views_indexes_tx/virtual_columns_in_joins.rs"]
mod virtual_columns_in_joins;
#[path = "views_indexes_tx/virtual_columns_in_writes.rs"]
mod virtual_columns_in_writes;
