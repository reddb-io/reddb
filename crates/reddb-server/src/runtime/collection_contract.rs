//! Centralized CollectionContract enforcement for the DML path.
//!
//! Lifts the per-mutation contract checks (`APPEND ONLY` rejection of
//! UPDATE/DELETE, future versioned/vault rules) out of inline DML
//! dispatch into a single Module that INSERT, UPDATE, and DELETE all
//! consult via one call.
//!
//! Behaviour preservation
//! ----------------------
//! Today the only contract flag enforced on the DML path is
//! `append_only`, which rejects UPDATE and DELETE with a fixed error
//! string and a hint pointing at the DDL.  This module reproduces
//! those error strings byte-for-byte so the operator-facing diagnostic
//! (and any callers grepping for it) keeps working.
//!
//! INSERT is still allowed against `APPEND ONLY` collections — that is
//! the whole point of the flag — so calling `check` on the INSERT path
//! is a no-op for the only contract bit currently defined.  Routing
//! INSERT through the gate now means future contract bits (versioned,
//! vault-only writes, …) can plug in here without touching every DML
//! entry point again.
//!
//! The Interface is intentionally tiny: a `MutationKind` discriminator
//! and a single `check(runtime, table, kind)` associated function.

use super::RedDBRuntime;
use crate::api::{RedDBError, RedDBResult};

/// Which DML verb is being dispatched.
///
/// Carried into the contract gate so a single shape covers INSERT,
/// UPDATE, and DELETE without one-off helpers per verb.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MutationKind {
    Insert,
    Update,
    Delete,
}

impl MutationKind {
    /// Human-readable verb for error messages.
    fn verb(self) -> &'static str {
        match self {
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }
}

/// Gate that consolidates CollectionContract enforcement for DML.
pub(super) struct CollectionContractGate;

impl CollectionContractGate {
    /// Run all collection-contract checks for `table` under
    /// mutation verb `kind`.
    ///
    /// Returns `Ok(())` when the mutation is permitted (the common
    /// case — collections without a contract or contracts whose flags
    /// don't restrict `kind`).  Returns `Err(RedDBError::Query(..))`
    /// with the same operator-facing message the inline check used to
    /// produce.
    ///
    /// Tables without a registered contract are treated as
    /// unrestricted, matching the previous inline `if let Some(..)`
    /// behaviour.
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
                MutationKind::Insert => {
                    // APPEND ONLY explicitly permits INSERT — that's
                    // the whole point of the flag.
                }
            }
        }

        // Future contract bits (versioned, vault-only, ...) plug in
        // here.  Each new rule should branch on `kind` so the
        // semantics are explicit per verb.
        let _ = kind.verb(); // Reserved for future error strings.

        Ok(())
    }
}

impl RedDBRuntime {
    /// The rules of `UPDATE` and `DELETE` for a call that names the row by its
    /// id (HTTP, gRPC, MCP). No call of a client changes or removes a row of a
    /// ledger or of an append-only table. The privilege comes first: the refusal
    /// must not tell what kind of table it is.
    pub(crate) fn check_change_by_id(
        &self,
        action: reddb_rql::ast::PolicyAction,
        collection: &str,
    ) -> RedDBResult<()> {
        let kind = match action {
            reddb_rql::ast::PolicyAction::Delete => MutationKind::Delete,
            _ => MutationKind::Update,
        };
        let _write = self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.check_collection_privilege(action, collection)?;
        if crate::runtime::blockchain_kind::try_is_chain_for_db(&self.db(), collection)? {
            return Err(RedDBError::InvalidOperation(format!(
                "BlockchainCollectionImmutable: {} not allowed on '{collection}'",
                kind.verb()
            )));
        }
        // These two have commands of their own, which keep versions and secrets.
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

    /// Row id and value of each row, by row id.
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
                    // With a lifetime the row would go away by itself.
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

    /// The server writes what it finds in a row's image back into that row.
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
