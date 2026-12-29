use super::RedDBRuntime;
use crate::api::{RedDBError, RedDBResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MutationKind {
    Insert,
    Update,
    Delete,
}

impl MutationKind {
    fn verb(self) -> &'static str {
        match self {
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }
}

pub(super) struct CollectionContractGate;

impl CollectionContractGate {
    pub(super) fn check(
        runtime: &RedDBRuntime,
        table: &str,
        kind: MutationKind,
    ) -> RedDBResult<()> {
        runtime.refuse_write_to_a_view(table)?;
        runtime.check_legacy_uuid_writable(table)?;
        if let Some(sketch_kind) = runtime.sketch_kind_for(table) {
            return Err(RedDBError::InvalidOperation(format!(
                "'{table}' is a '{sketch_kind}' sketch in red.sketches and does not allow '{}' writes",
                kind.verb()
            )));
        }
        let Some(contract) = runtime.db().collection_contract_arc(table) else {
            return Ok(());
        };

        if contract.append_only {
            match kind {
                MutationKind::Update => {
                    return Err(RedDBError::Query(format!(
                        "table '{}' is APPEND ONLY — UPDATE is rejected. \
                         Drop the APPEND ONLY clause (ALTER TABLE ... SET APPEND_ONLY = false) \
                         or insert a new row instead.",
                        table
                    )));
                }
                MutationKind::Delete if super::retention_sweeper::is_retention_delete(table) => {}
                MutationKind::Delete => {
                    return Err(RedDBError::Query(format!(
                        "table '{}' is APPEND ONLY — DELETE is rejected. \
                         Drop the APPEND ONLY clause (ALTER TABLE ... SET APPEND_ONLY = false) \
                         or use a retention policy / drop_chunks for time-series.",
                        table
                    )));
                }
                MutationKind::Insert => {}
            }
        }

        let _ = kind.verb();

        Ok(())
    }
}

impl RedDBRuntime {
    pub(crate) fn check_change_by_id(
        &self,
        action: reddb_rql::ast::PolicyAction,
        collection: &str,
    ) -> RedDBResult<()> {
        let kind = match action {
            reddb_rql::ast::PolicyAction::Delete => MutationKind::Delete,
            _ => MutationKind::Update,
        };
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.check_collection_privilege(action, collection)?;
        if crate::runtime::blockchain_kind::try_is_chain_for_db(&self.db(), collection)? {
            return Err(RedDBError::InvalidOperation(format!(
                "BlockchainCollectionImmutable: {} not allowed on '{collection}'",
                kind.verb()
            )));
        }
        let model = self
            .db()
            .collection_contract_arc(collection)
            .map(|contract| contract.declared_model);
        let name = match model {
            Some(crate::catalog::CollectionModel::CONFIG) => "CONFIG",
            Some(crate::catalog::CollectionModel::VAULT) => "VAULT",
            _ => return CollectionContractGate::check(self, collection, kind),
        };
        Err(RedDBError::InvalidOperation(format!(
            "'{collection}' is a {name} collection and does not allow '{}' by row id; use the {name} commands",
            kind.verb()
        )))
    }
}

#[cfg(test)]
mod tests {
    use crate::application::entity::{DeleteEntityInput, PatchEntityInput};
    use crate::application::ports::RuntimeEntityPort;
    use crate::storage::EntityId;
    use crate::RedDBRuntime;

    fn rows(runtime: &RedDBRuntime, table: &str, value: &str) -> Vec<(u64, String)> {
        runtime.invalidate_result_cache();
        let answer = runtime
            .execute_query(&format!("SELECT * FROM {table}"))
            .expect("read");
        let mut rows: Vec<_> = answer
            .result
            .records
            .iter()
            .map(|row| {
                let id = row.get("rid").expect("rid").plain_text();
                let value = row
                    .get(value)
                    .map_or("none".to_string(), |value| value.plain_text());
                (id.parse().expect("a number"), value)
            })
            .collect();
        rows.sort();
        rows
    }

    fn patch(runtime: &RedDBRuntime, table: &str, id: u64, payload: &str) -> Result<(), String> {
        runtime
            .patch_entity(PatchEntityInput {
                collection: table.to_string(),
                id: EntityId::new(id),
                payload: crate::json::from_str(payload).expect("payload"),
                operations: Vec::new(),
            })
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn remove(runtime: &RedDBRuntime, table: &str, id: u64) -> Result<bool, String> {
        runtime
            .delete_entity(DeleteEntityInput {
                collection: table.to_string(),
                id: EntityId::new(id),
            })
            .map(|answer| answer.deleted)
            .map_err(|error| error.to_string())
    }

    #[test]
    fn calls_by_row_id_keep_append_only_rows_and_ledgers() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE entries (id BIGINT, v TEXT) APPEND ONLY",
            "INSERT INTO entries (id, v) VALUES (1, 'old'), (2, 'old'), (3, 'old')",
            "CREATE COLLECTION sealed KIND blockchain",
            "INSERT INTO sealed (actor) VALUES ('alice')",
            "INSERT INTO sealed (actor) VALUES ('bob')",
            "INSERT INTO sealed (actor) VALUES ('carol')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        for (table, value, refusal) in [
            ("entries", "v", "is APPEND ONLY"),
            ("sealed", "actor", "BlockchainCollectionImmutable"),
        ] {
            let before = rows(&runtime, table, value);
            assert!(before.len() >= 3, "{before:?}");
            for &(id, _) in &before {
                let fields = format!(r#"{{"fields": {{"{value}": "x"}}}}"#);
                for answer in [
                    patch(&runtime, table, id, &fields).map(|()| true),
                    patch(&runtime, table, id, r#"{"ttl_ms": 1}"#).map(|()| true),
                    remove(&runtime, table, id),
                ] {
                    let error = answer.expect_err("the call must be refused");
                    assert!(error.contains(refusal), "{table} {id}: {error}");
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
            assert_eq!(rows(&runtime, table, value), before, "{table}");
        }
        let chain = runtime
            .verify_chain_for_collection("sealed")
            .expect("a ledger");
        assert!(chain.ok && chain.checked == 4, "{chain:?}");
    }

    #[test]
    fn calls_by_row_id_still_change_other_tables() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE plain (id BIGINT, v TEXT)",
            "INSERT INTO plain (id, v) VALUES (1, 'old')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let id = rows(&runtime, "plain", "v")[0].0;
        patch(&runtime, "plain", id, r#"{"fields": {"v": "x"}}"#).expect("change");
        assert_eq!(rows(&runtime, "plain", "v"), [(id, "x".to_string())]);
        assert_eq!(remove(&runtime, "plain", id), Ok(true));
        assert!(rows(&runtime, "plain", "v").is_empty());
    }

    #[test]
    fn derived_fields_still_reach_an_append_only_table() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE entries (id BIGINT, v TEXT) APPEND ONLY",
            "INSERT INTO entries (id, v) VALUES (1, 'old')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let id = rows(&runtime, "entries", "v")[0].0;
        let changed = runtime.patch_derived_fields(PatchEntityInput {
            collection: "entries".to_string(),
            id: EntityId::new(id),
            payload: crate::json::from_str(r#"{"fields": {"v": "x"}}"#).expect("payload"),
            operations: Vec::new(),
        });
        assert!(changed.is_ok(), "{:?}", changed.err());
        assert_eq!(rows(&runtime, "entries", "v"), [(id, "x".to_string())]);
    }
}
