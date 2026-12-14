//! Durable application policies. Only the compiled predicates are cached in the runtime.
use super::*;
use reddb_rql::ast::CreatePolicyQuery;
use std::collections::BTreeMap;

fn definitions_key(table: &str) -> String {
    format!("rls.policies.v1.{table}")
}

impl RedDBRuntime {
    fn check_rls_ddl(&self) -> RedDBResult<()> {
        self.check_write(write_gate::WriteKind::Ddl)?;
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

    fn stored_rls_definitions(&self, table: &str) -> RedDBResult<BTreeMap<String, String>> {
        match self
            .db()
            .store()
            .try_get_storage_metadata(&definitions_key(table))?
        {
            None | Some(Value::Null) => Ok(BTreeMap::new()),
            Some(Value::Text(encoded)) => ::serde_json::from_str(&encoded).map_err(|_| {
                RedDBError::Internal(format!("invalid row policy catalog for {table}"))
            }),
            _ => Err(RedDBError::Internal(format!(
                "invalid row policy catalog for {table}"
            ))),
        }
    }

    fn save_rls_definitions(
        &self,
        table: &str,
        definitions: &BTreeMap<String, String>,
    ) -> RedDBResult<()> {
        let encoded = ::serde_json::to_string(definitions)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        let store = self.inner.db.snapshot().store();
        store.try_set_storage_metadata(
            &definitions_key(table),
            &crate::serde_json::Value::String(encoded),
        )?;
        store.sync_control_metadata()?;
        Ok(())
    }

    pub(super) fn restore_rls_definitions(&self, table: &str) -> RedDBResult<()> {
        for (name, sql) in self.stored_rls_definitions(table)? {
            let policy = decode_definition(table, &name, &sql)?;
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
        let decoded = decode_definition(&policy.table, &policy.name, sql)?;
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
        let mut definitions = self.stored_rls_definitions(&policy.table)?;
        definitions.insert(policy.name.clone(), sql.to_owned());
        self.require_application_rls_policy(&policy.table)?;
        self.save_rls_definitions(&policy.table, &definitions)?;
        self.inner.rls_policies.write().insert(
            (policy.table.clone(), policy.name.clone()),
            Arc::new(decoded),
        );
        Ok(())
    }

    pub(super) fn remove_rls_policy(&self, table: &str, name: &str) -> RedDBResult<bool> {
        self.check_rls_ddl()?;
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let mut definitions = self.stored_rls_definitions(table)?;
        if definitions.remove(name).is_none() {
            return Ok(false);
        }
        self.save_rls_definitions(table, &definitions)?;
        self.inner
            .rls_policies
            .write()
            .remove(&(table.to_owned(), name.to_owned()));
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

fn decode_definition(table: &str, name: &str, source: &str) -> RedDBResult<CreatePolicyQuery> {
    if let Ok(parsed) = reddb_rql::parser::parse(source) {
        if let QueryExpr::CreatePolicy(policy) = parsed.query {
            if policy.table == table
                && policy.name == name
                && !name.eq_ignore_ascii_case("__tenant_iso")
            {
                return Ok(policy);
            }
        }
    }
    Err(RedDBError::Internal(format!(
        "invalid stored row policy {name} on {table}"
    )))
}
