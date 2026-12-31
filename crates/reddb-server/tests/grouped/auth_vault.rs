#![allow(unexpected_cfgs)]

#[path = "../support/runtime_ext.rs"]
pub mod runtime_ext;

#[path = "auth_vault/administrator_work.rs"]
mod administrator_work;
#[path = "auth_vault/control_events_config.rs"]
mod control_events_config;
#[path = "auth_vault/control_events_policy.rs"]
mod control_events_policy;
#[path = "auth_vault/control_events_user.rs"]
mod control_events_user;
#[path = "auth_vault/denied_columns.rs"]
mod denied_columns;
#[path = "auth_vault/denied_writes.rs"]
mod denied_writes;
#[path = "auth_vault/e2e_issue_1048_auth_handoff.rs"]
mod e2e_issue_1048_auth_handoff;
#[path = "auth_vault/e2e_issue_936_browser_credential_layer.rs"]
mod e2e_issue_936_browser_credential_layer;
#[path = "auth_vault/embedded_writer_identity.rs"]
mod embedded_writer_identity;
#[path = "auth_vault/function_permissions.rs"]
mod function_permissions;
#[path = "auth_vault/index_rights.rs"]
mod index_rights;
#[path = "auth_vault/kv_substitution_audit.rs"]
mod kv_substitution_audit;
#[path = "auth_vault/moderation_gate.rs"]
mod moderation_gate;
#[path = "auth_vault/returning_rights.rs"]
mod returning_rights;
#[path = "auth_vault/role_before_policies.rs"]
mod role_before_policies;
#[path = "auth_vault/row_policy_keys.rs"]
mod row_policy_keys;
#[path = "auth_vault/row_policy_messages.rs"]
mod row_policy_messages;
#[path = "auth_vault/row_policy_nested_fields.rs"]
mod row_policy_nested_fields;
#[path = "auth_vault/row_policy_no_login.rs"]
mod row_policy_no_login;
#[path = "auth_vault/row_policy_outer_join.rs"]
mod row_policy_outer_join;
#[path = "auth_vault/row_policy_subquery.rs"]
mod row_policy_subquery;
#[path = "auth_vault/row_policy_typed_columns.rs"]
mod row_policy_typed_columns;
#[path = "auth_vault/row_policy_virtual_columns.rs"]
mod row_policy_virtual_columns;
#[path = "auth_vault/runtime_signed_writes.rs"]
mod runtime_signed_writes;
#[path = "auth_vault/shared_tenant_logs.rs"]
mod shared_tenant_logs;
#[path = "auth_vault/sql_injection_audit.rs"]
mod sql_injection_audit;
#[path = "auth_vault/statement_rights.rs"]
mod statement_rights;
#[path = "auth_vault/upsert_rights.rs"]
mod upsert_rights;
#[path = "auth_vault/vault_contract.rs"]
mod vault_contract;
#[path = "auth_vault/vault_import_corruption.rs"]
mod vault_import_corruption;
#[path = "auth_vault/vault_join_contract.rs"]
mod vault_join_contract;
#[path = "auth_vault/vault_scalar_contract.rs"]
mod vault_scalar_contract;
#[path = "auth_vault/vault_transactions.rs"]
mod vault_transactions;
#[path = "auth_vault/with_rights.rs"]
mod with_rights;
