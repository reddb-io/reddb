//! Durable application policies. Only the compiled predicates are cached in the runtime.
use super::*;
use reddb_rql::ast::{CompareOp, CreatePolicyQuery, Expr, Filter};
use std::collections::BTreeMap;

fn definitions_key(table: &str) -> String {
    format!("rls.policies.v1.{table}")
}

impl RedDBRuntime {
    fn check_rls_ddl(&self) -> RedDBResult<()> {
        // Both `CREATE` and `DROP` can shut somebody out, so they work as long
        // as `DELETE` does on an almost full disk.
        self.check_write(write_gate::WriteKind::Drop)?;
        if self
            .inner
            .transaction_state
            .in_transaction(super::mvcc::current_connection_id())
        {
            return Err(RedDBError::Query(
                "row policy DDL requires autocommit".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn restore_rls_definitions(&self, table: &str) -> RedDBResult<()> {
        for (name, sql) in stored_definitions(&self.db().store(), table)? {
            let (mut policy, refused) = decode_definition(table, &name, &sql)?;
            if let Some(refused) = refused {
                // An earlier version stored it. Its condition has no answer, so
                // it admits no row.
                policy.using = Box::new(no_row());
                crate::telemetry::operator_event::OperatorEvent::SchemaCorruption {
                    collection: table.to_owned(),
                    detail: format!("row policy {name} admits no row: {refused}"),
                }
                .emit_global();
            }
            self.note_subquery_policy(&policy);
            self.inner
                .rls_policies
                .write()
                .insert((table.to_owned(), name), Arc::new(policy));
        }
        Ok(())
    }

    pub(super) fn store_rls_policy(&self, policy: &CreatePolicyQuery) -> RedDBResult<()> {
        self.check_rls_ddl()?;
        let sql = policy.source_sql.as_deref().ok_or_else(|| {
            RedDBError::Query("application row policy requires its defining SQL".into())
        })?;
        let (decoded, refused) = decode_definition(&policy.table, &policy.name, sql)?;
        if let Some(refused) = refused {
            return Err(RedDBError::Query(refused));
        }
        // Native AST callers can edit a parsed statement. A different predicate
        // on disk and in memory would give two different authorization decisions.
        if decoded.action != policy.action
            || decoded.role != policy.role
            || decoded.target_kind != policy.target_kind
            || decoded.using != policy.using
        {
            return Err(RedDBError::Query(
                "row policy differs from its defining SQL".into(),
            ));
        }
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        self.check_policy_reads_no_dropped_column(&decoded)?;
        let mut definitions = stored_definitions(&store, &policy.table)?;
        definitions.insert(policy.name.clone(), sql.to_owned());
        self.require_application_rls_policy(&policy.table)?;
        save_definitions(&store, &policy.table, &definitions)?;
        self.note_subquery_policy(&decoded);
        self.inner.rls_policies.write().insert(
            (policy.table.clone(), policy.name.clone()),
            Arc::new(decoded),
        );
        self.publish_definition(&policy.table)
    }

    pub(super) fn remove_rls_policy(&self, table: &str, name: &str) -> RedDBResult<bool> {
        self.check_rls_ddl()?;
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let mut definitions = stored_definitions(&store, table)?;
        if definitions.remove(name).is_none() {
            return Ok(false);
        }
        save_definitions(&store, table, &definitions)?;
        self.inner
            .rls_policies
            .write()
            .remove(&(table.to_owned(), name.to_owned()));
        self.publish_definition(table)?;
        Ok(true)
    }

    // Remove grants before deleting the collection, while its independent
    // required marker still holds. A crash cannot transfer a grant to a new
    // collection which happens to reuse this name.
    pub(super) fn clear_dropped_rls_definitions(&self, table: &str) -> RedDBResult<()> {
        if !self.inner.rls_requires_policy.read().contains(table) {
            return Ok(());
        }
        let store = self.inner.db.snapshot().store();
        store.try_set_storage_metadata(&definitions_key(table), &crate::serde_json::Value::Null)?;
        store.sync_control_metadata()?;
        self.inner
            .rls_policies
            .write()
            .retain(|(t, n), _| t != table || n == "__tenant_iso");
        self.invalidate_result_cache();
        Ok(())
    }
}

pub(super) fn stored_definitions(
    store: &crate::storage::UnifiedStore,
    table: &str,
) -> RedDBResult<BTreeMap<String, String>> {
    match store.try_get_storage_metadata(&definitions_key(table))? {
        None | Some(Value::Null) => Ok(BTreeMap::new()),
        Some(Value::Text(encoded)) => ::serde_json::from_str(&encoded)
            .map_err(|_| RedDBError::Internal(format!("invalid row policy catalog for {table}"))),
        _ => Err(RedDBError::Internal(format!(
            "invalid row policy catalog for {table}"
        ))),
    }
}

pub(super) fn save_definitions(
    store: &crate::storage::UnifiedStore,
    table: &str,
    definitions: &BTreeMap<String, String>,
) -> RedDBResult<()> {
    let encoded = ::serde_json::to_string(definitions)
        .map_err(|error| RedDBError::Internal(error.to_string()))?;
    store.try_set_storage_metadata(
        &definitions_key(table),
        &crate::serde_json::Value::String(encoded),
    )?;
    store.sync_control_metadata()?;
    Ok(())
}

fn no_row() -> Filter {
    Filter::CompareExpr {
        lhs: Expr::lit(Value::Integer(1)),
        op: CompareOp::Eq,
        rhs: Expr::lit(Value::Integer(0)),
    }
}

/// The policy, and what is wrong with a function call in it.
fn decode_definition(
    table: &str,
    name: &str,
    source: &str,
) -> RedDBResult<(CreatePolicyQuery, Option<String>)> {
    if let Ok((parsed, refused)) = reddb_rql::parser::parse_stored(source) {
        if let QueryExpr::CreatePolicy(policy) = parsed.query {
            if policy.table == table
                && policy.name == name
                && !name.eq_ignore_ascii_case("__tenant_iso")
            {
                return Ok((policy, refused));
            }
        }
    }
    Err(RedDBError::Internal(format!(
        "invalid stored row policy {name} on {table}"
    )))
}
