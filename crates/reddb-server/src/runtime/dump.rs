//! The rows and definitions that `red dump` exports.

use std::collections::{BTreeMap, BTreeSet};

use reddb_engine::catalog::schema::resolved_contract_columns;
use reddb_engine::storage::manager::metadata_expiry_deadline_ms;
use reddb_engine::transaction::read::entity_visibility_check;

use super::red_schema::{collection_creator, creator_key, CREATOR_KEYS};
use super::table_definition::TableDefinition;
use super::RedDBRuntime;
use crate::application::collection_contract_enforcer::CollectionContractWriteEnforcer;
use crate::catalog::CollectionModel;
use crate::storage::{MetadataValue, UnifiedEntity};
use crate::{RedDBError, RedDBResult};
use reddb_types::Value;

/// When a dumped row expires, in Unix milliseconds, and the time to live it was
/// written with.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowExpiry {
    pub expires_at_ms: Option<u64>,
    pub ttl_ms: Option<u64>,
}

impl RedDBRuntime {
    /// Visit the current version of every row in `collection`, in ID order,
    /// until `visit` returns `false`.
    ///
    /// Rows that a checkpoint moved to disk are read one at a time, so the
    /// collection doesn't have to fit in memory. A row that can't be read is
    /// an error, not a gap. This reads without permission checks, policies or
    /// masks: it is for the owner of the database file. `visit` runs under
    /// storage locks and must not use the database.
    pub fn for_each_dump_row(
        &self,
        collection: &str,
        mut visit: impl FnMut(&UnifiedEntity, RowExpiry) -> bool,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let manager = store
            .get_collection(collection)
            .ok_or_else(|| RedDBError::NotFound(collection.to_string()))?;
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let now_ms = crate::utils::now_unix_millis();
        let _publication = store.vault_publication_lock.lock();
        manager.try_for_each_physical_with_metadata(|entity, metadata| {
            let expiry = metadata.map_or_else(RowExpiry::default, |metadata| RowExpiry {
                expires_at_ms: metadata_expiry_deadline_ms(entity, &metadata),
                ttl_ms: match metadata.get("_ttl_ms") {
                    Some(MetadataValue::Int(ms)) => u64::try_from(*ms).ok(),
                    Some(MetadataValue::Timestamp(ms)) => Some(*ms),
                    _ => None,
                },
            });
            // An expired row can still be stored.
            let expired = expiry
                .expires_at_ms
                .is_some_and(|deadline_ms| deadline_ms <= now_ms);
            if expired || !entity_visibility_check(&snapshot, entity) {
                return true;
            }
            let mut entity = entity.clone();
            manager.restore_owned_row_schemas(std::iter::once(&mut entity));
            visit(&entity, expiry)
        })?;
        Ok(())
    }

    /// What makes `collection` again, protections included. This is for the
    /// owner of the database file. `None`: `red dump` can't export its kind.
    pub fn dump_definition(&self, collection: &str) -> RedDBResult<Option<TableDefinition>> {
        let Some(contract) = self.db().collection_contract(collection) else {
            return Ok(Some(TableDefinition::default()));
        };
        if !matches!(
            contract.declared_model,
            CollectionModel::TABLE | CollectionModel::Document | CollectionModel::KV
        ) {
            return Ok(None);
        }
        let mut definition = self.table_definition(&contract, true)?;
        if self.vcs_is_versioned(collection)? {
            definition
                .left_out
                .push("earlier versions of its rows".to_string());
        }
        Ok(Some(definition))
    }

    pub fn view_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self.inner.views.read().keys().cloned().collect();
        names.sort();
        names
    }

    /// Make a table that no one declared, before its first row.
    pub fn create_undeclared_table(&self, table: &str) -> RedDBResult<()> {
        let db = self.db();
        db.store()
            .create_collection(table)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        CollectionContractWriteEnforcer::new(self, &db, table).ensure_model(CollectionModel::TABLE)
    }

    /// The columns of `table` that are declared as `VECTOR(n)`, and their `n`.
    pub fn vector_lengths(&self, table: &str) -> Vec<(String, usize)> {
        let contract = self.db().collection_contract(table);
        contract
            .iter()
            .filter_map(|contract| resolved_contract_columns(contract).ok())
            .flatten()
            .filter_map(|column| Some((column.name, column.vector_dimension?)))
            .collect()
    }

    /// The identity columns of `table`, and the last number each gave out.
    pub fn identity_values(&self, table: &str) -> RedDBResult<Vec<(String, i64)>> {
        let store = self.db().store();
        let mut values = Vec::new();
        for (column, key) in self.identity_keys(table) {
            let last = match store.try_get_storage_metadata(&key)? {
                Some(Value::Text(last)) => last.parse().unwrap_or(0),
                _ => 0,
            };
            values.push((column, last));
        }
        Ok(values)
    }

    /// Let the identity `column` go on after `last`, unless it is further already.
    pub fn advance_identity(&self, table: &str, column: &str, last: i64) -> RedDBResult<()> {
        let current = self.identity_values(table)?;
        if !current
            .iter()
            .any(|(name, current)| name == column && *current < last)
        {
            return Ok(());
        }
        for (name, key) in self.identity_keys(table) {
            if name == column {
                self.db().store().publish_sql_identity_current(&key, last)?;
            }
        }
        Ok(())
    }

    fn identity_keys(&self, table: &str) -> Vec<(String, String)> {
        let contract = self.db().collection_contract(table);
        contract
            .iter()
            .filter_map(|contract| contract.table_def.as_ref())
            .flat_map(|table| &table.columns)
            .filter_map(|column| {
                let sequence = column.metadata.get("identity_sequence")?;
                Some((column.name.clone(), format!("sql.identity.{sequence}")))
            })
            .collect()
    }

    /// The owner records that can be rebound to a restored table's new time.
    /// The ordinary config rows retain even unconfirmed names. Without a
    /// matching record, restore explicitly marks their ownership as uncertain.
    pub fn dump_owners(&self, left_out: &mut Vec<String>) -> RedDBResult<Vec<(String, String)>> {
        use super::control_events::CONTROL_EVENTS_COLLECTION;

        let db = self.inner.db.snapshot();
        let store = db.store();
        let mut records = Vec::new();
        let mut legacy = BTreeMap::new();
        let mut uncertain = |name: &str| {
            left_out.push(format!("unconfirmed ownership of '{name}' (name retained)"));
        };
        for name in store.list_collections() {
            let key = format!("collection_tenants.{name}");
            let Some(entry) = store.try_get_config_entity(&key)? else {
                continue;
            };
            let Some(Value::Text(tenant)) = entry.data.as_row().and_then(|r| r.get_field("value"))
            else {
                continue;
            };
            if collection_creator(&db, &name).flatten().as_deref() != Some(tenant.as_ref()) {
                uncertain(&name);
                continue;
            }
            match store.try_get_config(&creator_key(&name))? {
                Some(Value::Text(_)) => records.push((creator_key(&name), format!("0 {tenant}"))),
                None | Some(Value::Null) => {
                    let Some(contract) = db.collection_contract(&name) else {
                        uncertain(&name);
                        continue;
                    };
                    // The old writer logged CREATE HYPERTABLE as a time-series
                    // event. Use the same distinction as table_definition.
                    let hypertable = contract.declared_model == CollectionModel::TABLE
                        && db.hypertables().get(&name).is_some();
                    legacy.insert(
                        name,
                        LegacyOwner {
                            tenant: tenant.to_string(),
                            row_id: entry.id.raw(),
                            created_ms: contract.created_at_unix_ms,
                            hypertable,
                            confirmed: false,
                            contradicted: false,
                        },
                    );
                }
                _ => uncertain(&name),
            }
        }
        if !legacy.is_empty() && store.get_collection(CONTROL_EVENTS_COLLECTION).is_some() {
            self.for_each_dump_row(CONTROL_EVENTS_COLLECTION, |event, _| {
                LegacyOwner::observe(&mut legacy, event);
                true
            })?;
        }
        for (name, owner) in legacy {
            if owner.confirmed && !owner.contradicted {
                records.push((creator_key(&name), format!("0 {}", owner.tenant)));
            } else {
                uncertain(&name);
            }
        }
        Ok(records)
    }
}

/// Old owner rows have only second precision. Within one physical store the
/// owner row is inserted before the DDL completion event. Checkpoints keep
/// their global entity IDs. A logical restore writes a bound or zero record
/// instead, so it never compares IDs from different stores.
struct LegacyOwner {
    tenant: String,
    row_id: u64,
    created_ms: u128,
    hypertable: bool,
    confirmed: bool,
    contradicted: bool,
}

impl LegacyOwner {
    fn observe(owners: &mut BTreeMap<String, Self>, event: &UnifiedEntity) {
        use super::control_events::{EventKind, Outcome};

        let Some(row) = event.data.as_row() else {
            return;
        };
        let text = |key| row.get_field(key).and_then(Value::as_text);
        if text("kind") != Some(EventKind::SchemaDdl.as_str())
            || text("outcome") != Some(Outcome::Allowed.as_str())
        {
            return;
        }
        let Some((kind, name)) = text("resource").and_then(|s| s.split_once(':')) else {
            return;
        };
        let Some(owner) = owners.get_mut(name) else {
            return;
        };
        if event.id.raw() <= owner.row_id {
            return;
        }
        match (kind, text("action")) {
            ("table", Some("create_table"))
            | ("collection", Some("create_collection"))
            | ("vector", Some("create_vector"))
            | ("timeseries", Some("create_timeseries")) => {
                let time = row.get_field("ts").and_then(Value::as_integer);
                if (kind == "timeseries") == owner.hypertable
                    && text("scope") == Some(owner.tenant.as_str())
                    && time.is_some_and(|ns| ns > 0 && ns as u128 / 1_000_000 >= owner.created_ms)
                {
                    owner.confirmed = true;
                } else {
                    owner.contradicted = true;
                }
            }
            (
                _,
                Some(
                    "drop_table" | "drop_collection" | "drop_document" | "drop_kv" | "drop_graph"
                    | "drop_vector" | "drop_timeseries",
                ),
            ) => owner.contradicted = true,
            _ => {}
        }
    }
}

/// The owners in a dump. One that came without a record that it counts, as in
/// every dump of v1.62.24 and earlier, is restored as one that doesn't: only an
/// administrator without a tenant changes that table.
#[derive(Default)]
pub struct RestoredOwners {
    named: BTreeSet<String>,
    certain: BTreeSet<String>,
}

impl RestoredOwners {
    /// Take note of a restored row of `red.config`.
    pub fn note(&mut self, key: &str) {
        if let Some(name) = key.strip_prefix(CREATOR_KEYS) {
            self.certain.insert(name.to_string());
        } else if let Some(name) = key.strip_prefix("collection_tenants.") {
            self.named.insert(name.to_string());
        }
    }

    /// Store the owners for the tables that the restore has created.
    pub fn store(&self, runtime: &RedDBRuntime) -> RedDBResult<()> {
        let db = runtime.inner.db.snapshot();
        let store = db.store();
        for name in &self.named {
            let owner = store.try_get_config(&format!("collection_tenants.{name}"))?;
            let Some(Value::Text(tenant)) = owner else {
                continue;
            };
            let contract = db.collection_contract(name);
            let time = contract
                .filter(|_| self.certain.contains(name))
                .map_or(0, |contract| contract.created_at_unix_ms);
            let record = format!("{time} {tenant}");
            store.try_set_config_tree(&creator_key(name), &crate::json!(record))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RedDBOptions;

    #[test]
    fn legacy_hypertable_owners_survive_only_with_current_creation_evidence() {
        use crate::runtime::control_events::{EventKind, Outcome};
        use crate::runtime::mvcc::{clear_current_tenant, set_current_tenant};

        let source = RedDBRuntime::in_memory().expect("source");
        let create = |rt: &RedDBRuntime, name: &str| {
            rt.execute_query(&format!(
                "CREATE HYPERTABLE {name} TIME_COLUMN ts CHUNK_INTERVAL '1s'"
            ))
            .expect("create hypertable");
        };
        let names = ["ht_stable", "ht_reused"];
        set_current_tenant("acme".into());
        for name in names {
            create(&source, name);
            source
                .db()
                .store()
                .set_config_tree(&creator_key(name), &crate::json!(null));
        }
        source
            .execute_query("CREATE TIMESERIES ordinary RETENTION 7 d")
            .expect("series");
        clear_current_tenant();
        source
            .db()
            .store()
            .set_config_tree(&creator_key("ordinary"), &crate::json!(null));
        assert!(source
            .dump_definition("ordinary")
            .expect("definition")
            .is_none());
        source
            .emit_control_event(
                EventKind::SchemaDdl,
                Outcome::Allowed,
                "drop_timeseries",
                Some("timeseries:ht_reused".into()),
                None,
                Vec::new(),
            )
            .expect("retired name");
        let mut omitted = Vec::new();
        let records = source.dump_owners(&mut omitted).expect("legacy export");
        assert_eq!(records, [(creator_key("ht_stable"), "0 acme".to_string())]);
        assert!(omitted.iter().any(|s| s.contains("ht_reused")));

        let target = RedDBRuntime::in_memory().expect("target");
        let mut restored = RestoredOwners::default();
        for name in names {
            create(&target, name);
            let key = format!("collection_tenants.{name}");
            target
                .db()
                .store()
                .set_config_tree(&key, &crate::json!("acme"));
            restored.note(&key);
        }
        for (key, _) in &records {
            restored.note(key);
        }
        restored.store(&target).expect("restore owners");
        assert_eq!(
            collection_creator(&target.db(), "ht_stable"),
            Some(Some("acme".into()))
        );
        assert_eq!(collection_creator(&target.db(), "ht_reused"), Some(None));
        omitted.clear();
        assert_eq!(
            target.dump_owners(&mut omitted).expect("re-export"),
            records
        );
        assert_eq!(omitted.len(), 1);
        assert!(omitted[0].contains("ht_reused"));
    }

    #[test]
    fn legacy_dump_requires_creation_evidence_that_survives_compaction() {
        use crate::runtime::control_events::{EventKind, Outcome};
        use crate::runtime::mvcc::{clear_current_tenant, set_current_tenant};

        let dir = tempfile::tempdir().expect("database folder");
        let open = || {
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("owners.rdb")))
                .expect("open")
        };
        let rt = open();
        set_current_tenant("acme".into());
        for name in ["stable", "reused", "unlogged"] {
            rt.execute_query(&format!("CREATE TABLE {name} (id INT)"))
                .expect("create");
            rt.db()
                .store()
                .set_config_tree(&creator_key(name), &crate::json!(null));
        }
        clear_current_tenant();
        // Model the history left by the old writer without relying on a race
        // against the next whole second. A failed drop never retires an owner.
        for (name, outcome) in [("stable", Outcome::Denied), ("reused", Outcome::Allowed)] {
            rt.emit_control_event(
                EventKind::SchemaDdl,
                outcome,
                "drop_table",
                Some(format!("table:{name}")),
                None,
                Vec::new(),
            )
            .expect("drop event");
        }
        rt.emit_control_event(
            EventKind::SchemaDdl,
            Outcome::Allowed,
            "create_table",
            Some("table:reused".into()),
            None,
            Vec::new(),
        )
        .expect("server create");
        // With no corresponding create after this config entry, timing alone
        // cannot certify the name, even if it is a known tenant.
        let key = "collection_tenants.unlogged";
        rt.db()
            .store()
            .set_config_tree(key, &crate::json!("globex"));
        let check = |rt: &RedDBRuntime| {
            let mut missing = Vec::new();
            let records = rt.dump_owners(&mut missing).expect("dump");
            assert_eq!(records, [(creator_key("stable"), "0 acme".to_string())]);
            assert_eq!(missing.len(), 2);
            for name in ["reused", "unlogged"] {
                assert!(
                    missing.iter().any(|line| line.contains(name)),
                    "{missing:?}"
                );
            }
            assert_eq!(
                rt.db()
                    .store()
                    .get_config(key)
                    .as_ref()
                    .and_then(Value::as_text),
                Some("globex")
            );
        };
        check(&rt);
        rt.execute_query("VACUUM").expect("vacuum");
        rt.checkpoint().expect("checkpoint");
        drop(rt);
        check(&open());
    }

    #[test]
    fn a_restored_owner_counts_only_with_its_record() {
        use crate::runtime::mvcc::{clear_current_tenant, set_current_tenant};
        let open = || RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let tables = ["certain", "older", "wrong"];
        let source = open();
        set_current_tenant("acme".into());
        for name in tables {
            let create = format!("CREATE TABLE {name} (id INT)");
            source.execute_query(&create).expect("create");
        }
        clear_current_tenant();
        let store = source.db().store();
        store.set_config_tree(&creator_key("wrong"), &crate::json!("1 acme"));
        // As v1.62.24 left it: only the name, stored right after the table.
        store.set_config_tree(&creator_key("older"), &crate::json!(null));
        let mut left_out = Vec::new();
        let mut dumped = source.dump_owners(&mut left_out).expect("dump owners");
        assert_eq!(left_out.len(), 1);
        assert!(left_out[0].contains("'wrong'"));
        dumped.sort();
        let expected = ["certain", "older"].map(|name| (creator_key(name), "0 acme".to_string()));
        assert_eq!(dumped, expected);

        let target = open();
        let store = target.db().store();
        let mut owners = RestoredOwners::default();
        let named = tables.map(|name| (format!("collection_tenants.{name}"), "acme".to_string()));
        for (key, value) in named.into_iter().chain(dumped) {
            store.set_config_tree(&key, &crate::json!(value));
            owners.note(&key);
        }
        for name in tables {
            let create = format!("CREATE TABLE {name} (id INT)");
            // A restore creates the table without its owner's entry.
            let kept = store.get_config(&format!("collection_tenants.{name}"));
            target.execute_query(&create).expect("create");
            if let Some(Value::Text(tenant)) = kept {
                let key = format!("collection_tenants.{name}");
                store.set_config_tree(&key, &crate::json!(tenant.as_ref()));
            }
        }
        owners.store(&target).expect("owners");
        let creator = |name| collection_creator(&target.db(), name);
        assert_eq!(creator("certain"), Some(Some("acme".to_string())));
        assert_eq!(creator("older"), Some(Some("acme".to_string())));
        assert_eq!(creator("wrong"), Some(None));
        left_out.clear();
        let mut again = target.dump_owners(&mut left_out).expect("re-export");
        again.sort();
        assert_eq!(again, expected);
        assert_eq!(left_out.len(), 1);
        assert!(left_out[0].contains("'wrong'"));
    }

    fn rows(runtime: &RedDBRuntime) -> Vec<(i64, String)> {
        let mut rows = Vec::new();
        runtime
            .for_each_dump_row("notes", |entity, _| {
                let row = entity.data.as_row().expect("a table row");
                let id = row.get_field("id").and_then(Value::as_integer);
                let body = row.get_field("body").and_then(Value::as_text);
                rows.push((id.expect("id"), body.expect("body").to_string()));
                true
            })
            .expect("read every row");
        rows.sort_unstable();
        rows
    }

    fn change_rows(runtime: &RedDBRuntime, between: impl Fn()) {
        let run = |sql: &str| {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        };
        run("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
        run("INSERT INTO notes (id, body) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')");
        run("UPDATE notes SET body = 'B' WHERE id = 2");
        run("DELETE FROM notes WHERE id = 3");
        between();
        run("UPDATE notes SET body = 'A' WHERE id = 1");
        run("DELETE FROM notes WHERE id = 4");
        run("INSERT INTO notes (id, body) VALUES (5, 'e')");
        run("BEGIN");
        run("INSERT INTO notes (id, body) VALUES (6, 'f')");
        run("DELETE FROM notes WHERE id = 5");
        run("ROLLBACK");
    }

    fn expected() -> Vec<(i64, String)> {
        [(1, "A"), (2, "B"), (5, "e")]
            .map(|(id, body)| (id, body.to_string()))
            .to_vec()
    }

    #[test]
    fn b321_dump_rows_are_the_current_ones_on_disk_and_in_memory() {
        let directory = tempfile::tempdir().expect("fixture");
        let open = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(directory.path().join("dump.rdb"))
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .expect("runtime")
        };
        let runtime = open();
        change_rows(&runtime, || {
            runtime.checkpoint().expect("checkpoint");
            let store = runtime.db().store();
            let manager = store.get_collection("notes").expect("notes");
            assert!(
                manager.query_all(|_| true).is_empty(),
                "the checkpoint must move the rows to disk for this test"
            );
        });
        assert_eq!(rows(&runtime), expected());
        runtime.checkpoint().expect("checkpoint");
        assert_eq!(rows(&runtime), expected());
        drop(runtime);
        assert_eq!(rows(&open()), expected());
    }

    #[test]
    fn b321_dump_rows_without_a_database_file() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        change_rows(&runtime, || {});
        assert_eq!(rows(&runtime), expected());
    }

    #[test]
    fn b321_dump_rows_leave_out_expired_ones_and_can_stop() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
            "INSERT INTO notes (id, body) VALUES (1, 'a')",
            "INSERT INTO notes (id, body) VALUES (2, 'b') WITH TTL 1 ms",
            "INSERT INTO notes (id, body) VALUES (3, 'c') WITH TTL 1 h",
        ] {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(rows(&runtime), [(1, "a".to_string()), (3, "c".to_string())]);
        let mut visited = 0;
        runtime
            .for_each_dump_row("notes", |_, _| {
                visited += 1;
                false
            })
            .expect("stop after one row");
        assert_eq!(visited, 1);
        assert!(runtime.for_each_dump_row("missing", |_, _| true).is_err());
    }
}
