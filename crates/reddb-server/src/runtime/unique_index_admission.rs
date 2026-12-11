//! Admission for standalone UNIQUE indexes (HASH and BTREE), before row/WAL
//! installation.

use super::index_store::{unique_index_key, RegisteredIndex};
use crate::storage::EntityId;
use crate::{RedDBError, RedDBResult, RedDBRuntime};
use reddb_types::Value;
use std::collections::HashSet;

fn matches_target(index: &RegisteredIndex, target: Option<&[String]>) -> bool {
    target.is_none_or(|target| {
        target.len() == index.columns.len()
            && target.iter().all(|column| {
                index
                    .columns
                    .iter()
                    .any(|indexed| indexed.eq_ignore_ascii_case(column))
            })
    })
}

fn duplicate_key_error(index: &RegisteredIndex, collection: &str) -> RedDBError {
    if index.name.starts_with("__pk_idx_") {
        RedDBError::Query(format!(
            "duplicate key violates primary key index '{}' on collection '{}'",
            index.name, collection
        ))
    } else {
        RedDBError::Query(format!(
            "duplicate key violates unique index '{}' on collection '{}'",
            index.name, collection
        ))
    }
}

impl RedDBRuntime {
    fn index_key(&self, index: &RegisteredIndex, fields: &[(String, Value)]) -> Option<Vec<u8>> {
        // Match the physical writer exactly, including legacy numeric encodings.
        // Logical SQL equality is not its key representation. A composite index
        // keys on every column; a NULL column reserves no key (`unique_index_key`).
        unique_index_key(
            &index.columns,
            &self
                .index_store_ref()
                .bound_fields(&index.collection, fields),
        )
    }

    pub(crate) fn has_unique_target(&self, collection: &str, target: &[String]) -> bool {
        self.index_store_ref()
            .unique_indexes(collection)
            .iter()
            .any(|index| matches_target(index, Some(target)))
    }

    pub(crate) fn unique_conflict_id(
        &self,
        collection: &str,
        fields: &[(String, Value)],
        target: Option<&[String]>,
    ) -> RedDBResult<Option<EntityId>> {
        self.unique_conflict_id_excluding(collection, fields, target, None)
    }

    /// Like [`Self::unique_conflict_id`], optionally excluding a physical row
    /// version being replaced (`UPDATE`). Used by the contract enforcer to
    /// probe an already-resident unique index (e.g. `__pk_idx_*`) instead of
    /// lazily materializing a duplicate per-segment `SegmentUniqueKey` map.
    pub(crate) fn unique_conflict_id_excluding(
        &self,
        collection: &str,
        fields: &[(String, Value)],
        target: Option<&[String]>,
        exclude: Option<EntityId>,
    ) -> RedDBResult<Option<EntityId>> {
        for index in self.index_store_ref().unique_indexes(collection) {
            if !matches_target(&index, target) {
                continue;
            }
            if let Some(key) = self.index_key(&index, fields) {
                if let Some(id) = self.unique_key_conflict(&index, &key, exclude)? {
                    return Ok(Some(id));
                }
            }
        }
        Ok(None)
    }

    /// Zero-allocation single-column unique-index conflict probe for the
    /// direct columnar batch path (`COPY` / columnar `INSERT`), avoiding both
    /// `SegmentUniqueKey` materialization and per-row `Vec<(String, Value)>`
    /// copies when a covering unique `HashIndex` already exists.
    pub(crate) fn unique_conflict_for_single_column_value(
        &self,
        collection: &str,
        column: &str,
        value: &Value,
    ) -> RedDBResult<Option<EntityId>> {
        if matches!(value, Value::Null) {
            return Ok(None);
        }
        let target = [column.to_string()];
        let mut stack = [0u8; 16];
        for index in self.index_store_ref().unique_indexes(collection) {
            if !matches_target(&index, Some(&target)) {
                continue;
            }
            let bound = self
                .index_store_ref()
                .bind_column_value(collection, column, value);
            let val_ref = bound.as_ref().unwrap_or(value);
            let key = super::index_store::value_to_bytes_cow(val_ref, &mut stack);
            if let Some(id) = self.unique_key_conflict(&index, &key, None)? {
                return Ok(Some(id));
            }
        }
        Ok(None)
    }

    /// A row other than `exclude` that reserves `key` in `index`. `exclude` is
    /// the version an UPDATE replaces: it never conflicts with its successor.
    fn unique_key_conflict(
        &self,
        index: &RegisteredIndex,
        key: &[u8],
        exclude: Option<EntityId>,
    ) -> RedDBResult<Option<EntityId>> {
        let store = self.db().store();
        let snapshots = self.snapshot_manager();
        let own_xids = self.own_transaction_xids();
        if self.vcs_is_versioned(&index.collection)? {
            let (snapshot, _retention) = self.native_read_snapshot()?;
            let mut conflict = None;
            if let Some(manager) = store.get_collection(&index.collection) {
                manager.try_for_each_entity(usize::MAX, |entity| {
                    if exclude != Some(entity.id)
                        && reddb_engine::transaction::read::entity_reserves_unique_key(
                            &snapshot, entity,
                        )
                    {
                        if let Some(row) = entity.data.as_row() {
                            let fields: Vec<_> = row
                                .iter_fields()
                                .map(|(name, value)| (name.to_string(), value.clone()))
                                .collect();
                            if self.index_key(index, &fields).as_deref() == Some(key) {
                                conflict = Some(entity.id);
                                return false;
                            }
                        }
                    }
                    true
                })?;
            }
            return Ok(conflict);
        }
        let pocket = index.hash_lookup_name();
        let candidates = self
            .index_store_ref()
            .hash_lookup(&index.collection, &pocket, key)
            .map_err(RedDBError::Internal)?;
        let read_workspace = if !candidates.is_empty() {
            match store.get_collection(&index.collection) {
                Some(manager) if manager.has_backing() => Some(self.reserve_index_scan(&manager)?),
                _ => None,
            }
        } else {
            None
        };
        let read_bytes_max = read_workspace
            .as_ref()
            .map_or(usize::MAX, |(_, limit)| *limit);
        for id in candidates {
            if exclude == Some(id) {
                continue;
            }
            if let Some(entity) = store.try_get(&index.collection, id, read_bytes_max)? {
                if snapshots.row_reserves_unique_key(entity.xmin, entity.xmax, &own_xids) {
                    if snapshots.is_active(entity.xmin) && !own_xids.contains(&entity.xmin) {
                        return Err(RedDBError::Query(format!(
                            "serialization conflict: unique index '{}' is owned by active transaction {}; retry after it resolves",
                            index.name, entity.xmin
                        )));
                    }
                    return Ok(Some(id));
                }
            }
            // Aborted/obsolete physical entries must not reject a replacement.
            // The collection constraint gate is held through this cleanup and
            // the eventual insertion by all row mutation callers.
            self.index_store_ref()
                .hash
                .remove(&index.collection, &pocket, key, id)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        }
        Ok(None)
    }

    /// A row in the disk base that reserves a declared `PRIMARY KEY`/`UNIQUE`
    /// key. The contract's resident probe only sees rows still in memory, so
    /// a constraint without a unique index over the same columns must look at
    /// the base as well, or a checkpoint silently drops the constraint.
    ///
    /// A HASH index over exactly these columns narrows the search to its
    /// candidates; the contract's own rule still decides whether a candidate
    /// reserves the key. Without one this costs a bounded pass over the
    /// collection.
    pub(crate) fn cold_constraint_conflict(
        &self,
        collection: &str,
        columns: &[String],
        fields: &[(String, Value)],
        signatures: &[String],
        exclude: Option<EntityId>,
    ) -> RedDBResult<Option<EntityId>> {
        let store = self.db().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(None);
        };
        if !manager.has_backing() {
            return Ok(None);
        }
        let snapshots = self.snapshot_manager();
        let own_xids = self.own_transaction_xids();
        let reserves = |entity: &crate::storage::UnifiedEntity| {
            if exclude == Some(entity.id)
                || !snapshots.row_reserves_unique_key(entity.xmin, entity.xmax, &own_xids)
            {
                return false;
            }
            // Same key representation as the resident probe.
            entity.data.as_row().is_some_and(|row| {
                columns.iter().zip(signatures).all(|(column, signature)| {
                    row.get_field(column)
                        .is_some_and(|value| format!("{value:?}") == *signature)
                })
            })
        };
        let candidates = self
            .index_store_ref()
            .list_indices(collection)
            .into_iter()
            .find(|index| {
                matches!(index.method, super::index_store::IndexMethodKind::Hash)
                    && matches_target(index, Some(columns))
            })
            .and_then(|index| Some((self.index_key(&index, fields)?, index)));
        if let Some((key, index)) = candidates {
            let ids = self
                .index_store_ref()
                .hash_lookup(collection, &index.hash_lookup_name(), &key)
                .map_err(RedDBError::Internal)?;
            if ids.is_empty() {
                return Ok(None);
            }
            // Only after the probe: it reserves its own workspace, and a scan
            // allowance held across it would crowd that out under pressure.
            let (_workspace, read_bytes_max) = self.reserve_index_scan(&manager)?;
            for id in ids {
                if let Some(entity) = store.try_get(collection, id, read_bytes_max)? {
                    if reserves(&entity) {
                        return Ok(Some(id));
                    }
                }
            }
            return Ok(None);
        }
        let (_workspace, read_bytes_max) = self.reserve_index_scan(&manager)?;
        let mut conflict = None;
        manager.try_for_each_entity(read_bytes_max, |entity| {
            if reserves(entity) {
                conflict = Some(entity.id);
            }
            conflict.is_none()
        })?;
        Ok(conflict)
    }

    pub(crate) fn has_unique_batch_conflict(
        &self,
        collection: &str,
        fields: &[(String, Value)],
        accepted: &[Vec<(String, Value)>],
        target: Option<&[String]>,
    ) -> bool {
        self.index_store_ref()
            .unique_indexes(collection)
            .iter()
            .any(|index| {
                matches_target(index, target)
                    && self.index_key(index, fields).is_some_and(|key| {
                        accepted
                            .iter()
                            .any(|row| self.index_key(index, row).as_ref() == Some(&key))
                    })
            })
    }

    pub(crate) fn enforce_unique_fields(
        &self,
        collection: &str,
        fields: &[(String, Value)],
    ) -> RedDBResult<()> {
        for index in self.index_store_ref().unique_indexes(collection) {
            let Some(key) = self.index_key(&index, fields) else {
                continue;
            };
            if self.unique_key_conflict(&index, &key, None)?.is_some() {
                return Err(duplicate_key_error(&index, collection));
            }
        }
        Ok(())
    }

    pub(crate) fn enforce_unique_rows(
        &self,
        collection: &str,
        rows: &[super::mutation::MutationRow],
    ) -> RedDBResult<()> {
        let unique_indexes = self.index_store_ref().unique_indexes(collection);
        if unique_indexes.is_empty() || rows.is_empty() {
            return Ok(());
        }
        let store = self.db().store();
        let manager = store.get_collection(collection);
        let is_versioned = self.vcs_is_versioned(collection)?;
        let has_existing = is_versioned
            || manager
                .as_ref()
                .is_some_and(|m| m.count() > 0 || m.has_backing());
        for index in unique_indexes {
            let mut proposed = HashSet::with_capacity(rows.len());
            for row in rows {
                let Some(key) = self.index_key(&index, &row.fields) else {
                    continue;
                };
                if has_existing && self.unique_key_conflict(&index, &key, None)?.is_some() {
                    return Err(duplicate_key_error(&index, collection));
                }
                if !proposed.insert(key) {
                    return Err(duplicate_key_error(&index, collection));
                }
            }
        }
        Ok(())
    }

    /// Direct columnar unique-index admission for uniform table batches
    /// (PGWire `COPY ... FROM STDIN` and columnar bulk `INSERT`). Hoists all
    /// metadata/VCS/lock checks out of the row loop, skips existing-row probes
    /// when the table is empty, and uses a zero-alloc `HashSet<i64>` for
    /// single-column integer/bigint unique keys.
    pub(crate) fn enforce_unique_columnar_rows(
        &self,
        collection: &str,
        schema: &[String],
        rows: &[Vec<Value>],
    ) -> RedDBResult<()> {
        let unique_indexes = self.index_store_ref().unique_indexes(collection);
        if unique_indexes.is_empty() || rows.is_empty() {
            return Ok(());
        }
        let store = self.db().store();
        let manager = store.get_collection(collection);
        let is_versioned = self.vcs_is_versioned(collection)?;
        let has_existing = is_versioned
            || manager
                .as_ref()
                .is_some_and(|m| m.count() > 0 || m.has_backing());
        let has_uuid = self.index_store_ref().has_uuid_columns(collection);

        for index in unique_indexes {
            let single_slot = if !has_uuid && index.columns.len() == 1 {
                schema.iter().position(|col| col == &index.columns[0])
            } else {
                None
            };
            if let (Some(slot), false) = (single_slot, is_versioned) {
                let pocket = index.hash_lookup_name();
                // Single read-lock probe across the whole batch when existing rows exist.
                if has_existing {
                    let mut conflict_keys: Vec<Vec<u8>> = Vec::new();
                    self.index_store_ref()
                        .hash
                        .with_index(collection, &pocket, |opt_idx| {
                            if let Some(hash_idx) = opt_idx {
                                let mut stack = [0u8; 16];
                                for row in rows {
                                    let Some(val) = row.get(slot) else {
                                        continue;
                                    };
                                    if matches!(val, Value::Null) {
                                        continue;
                                    }
                                    let key =
                                        super::index_store::value_to_bytes_cow(val, &mut stack);
                                    if hash_idx.contains_key(&key) {
                                        conflict_keys.push(key.into_owned());
                                    }
                                }
                            }
                        });
                    for key in conflict_keys {
                        if self.unique_key_conflict(&index, &key, None)?.is_some() {
                            return Err(duplicate_key_error(&index, collection));
                        }
                    }
                }
                if rows.len() > 1 {
                    let mut seen_i64: Option<HashSet<i64>> =
                        Some(HashSet::with_capacity(rows.len()));
                    let mut seen_bytes: HashSet<Vec<u8>> = HashSet::new();
                    let mut stack = [0u8; 16];
                    for row in rows {
                        let Some(val) = row.get(slot) else {
                            continue;
                        };
                        if matches!(val, Value::Null) {
                            continue;
                        }
                        if let Some(ref mut set_i64) = seen_i64 {
                            match *val {
                                Value::BigInt(n) | Value::Integer(n) => {
                                    if !set_i64.insert(n) {
                                        return Err(duplicate_key_error(&index, collection));
                                    }
                                    continue;
                                }
                                _ => {
                                    seen_bytes.reserve(set_i64.len() + rows.len());
                                    for &n in set_i64.iter() {
                                        seen_bytes.insert(n.to_le_bytes().to_vec());
                                    }
                                    seen_i64 = None;
                                }
                            }
                        }
                        let key = super::index_store::value_to_bytes_cow(val, &mut stack);
                        if !seen_bytes.insert(key.into_owned()) {
                            return Err(duplicate_key_error(&index, collection));
                        }
                    }
                }
                continue;
            }

            // General fallback (composite / UUID / VCS-versioned / body-path unique index).
            let mut proposed = HashSet::with_capacity(rows.len());
            for row in rows {
                let fields: Vec<(String, Value)> =
                    schema.iter().cloned().zip(row.iter().cloned()).collect();
                let Some(key) = self.index_key(&index, &fields) else {
                    continue;
                };
                if has_existing && self.unique_key_conflict(&index, &key, None)?.is_some() {
                    return Err(duplicate_key_error(&index, collection));
                }
                if !proposed.insert(key) {
                    return Err(duplicate_key_error(&index, collection));
                }
            }
        }
        Ok(())
    }

    /// Admit the post-images of one UPDATE: `(replaced version, new fields)`.
    /// Each must stay clear of every other live row, and of each other.
    pub(crate) fn enforce_unique_updates(
        &self,
        collection: &str,
        rows: &[(EntityId, Vec<(String, Value)>)],
    ) -> RedDBResult<()> {
        let unique_indexes = self.index_store_ref().unique_indexes(collection);
        if unique_indexes.is_empty() || rows.is_empty() {
            return Ok(());
        }
        let store = self.db().store();
        for index in unique_indexes {
            let mut proposed = HashSet::with_capacity(rows.len());
            for (previous, fields) in rows {
                let Some(key) = self.index_key(&index, fields) else {
                    continue;
                };
                // A row that keeps its exact existing key cannot newly violate
                // its unique constraint due to a pre-existing legacy duplicate.
                let previous_key =
                    store
                        .try_get(collection, *previous, usize::MAX)?
                        .and_then(|entity| {
                            let prev_fields =
                                crate::application::ports::entity_row_fields_snapshot(&entity);
                            self.index_key(&index, &prev_fields)
                        });
                if previous_key.as_deref() == Some(key.as_slice()) {
                    continue;
                }
                if self
                    .unique_key_conflict(&index, &key, Some(*previous))?
                    .is_some()
                    || !proposed.insert(key)
                {
                    return Err(duplicate_key_error(&index, collection));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;

    /// A table whose rows all live in the disk base, like after a restart.
    fn cold_table(ddl: &[&str]) -> (tempfile::TempDir, RedDBRuntime) {
        let directory = tempfile::tempdir().expect("constraint fixture");
        let options = RedDBOptions::persistent(directory.path().join("constraints.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        for sql in ddl {
            seed.execute_query(sql).expect(sql);
        }
        seed.flush().expect("seed checkpoint");
        drop(seed);
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("cold runtime");
        (directory, runtime)
    }

    fn values(runtime: &RedDBRuntime, sql: &str, column: &str) -> Vec<Value> {
        runtime
            .execute_query(sql)
            .expect(sql)
            .result
            .records
            .iter()
            .filter_map(|record| record.get(column).cloned())
            .collect()
    }

    #[test]
    fn an_update_that_keeps_its_key_is_not_refused_for_a_duplicate_it_did_not_create() {
        let (_directory, runtime) = cold_table(&[
            "CREATE TABLE snapshots (id TEXT PRIMARY KEY, seq INTEGER, payload TEXT)",
            "INSERT INTO snapshots (id, seq, payload) VALUES ('0007', 7, 'first'), ('0008', 8, 'kept')",
        ]);
        // An engine that did not check keys against rows on disk let a second
        // row with the same key in. Put one there below the constraint.
        let store = runtime.db().store();
        let manager = store.get_collection("snapshots").expect("collection");
        let mut duplicate = None;
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                let is_seven = entity.data.as_row().is_some_and(|row| {
                    matches!(row.get_field("id"), Some(Value::Text(id)) if id.as_ref() == "0007")
                });
                if is_seven {
                    duplicate = Some(entity.clone());
                }
                !is_seven
            })
            .expect("find the row");
        let mut duplicate = duplicate.expect("row 0007");
        // A row of its own, not another version of the first: its own
        // physical and logical identity.
        let own_id = crate::storage::EntityId::new(900_000);
        duplicate.id = own_id;
        duplicate.set_logical_id(own_id);
        if let crate::storage::EntityKind::TableRow { row_id, .. } = &mut duplicate.kind {
            *row_id = own_id.raw();
        }
        store
            .insert_auto("snapshots", duplicate)
            .expect("legacy duplicate");
        assert_eq!(
            values(&runtime, "SELECT id FROM snapshots WHERE seq = 7", "id").len(),
            2,
            "two rows share the key"
        );

        // The statement leaves `id` as it is on every row it touches.
        let updated = runtime
            .execute_query(
                "UPDATE snapshots SET id = id, payload = NULL WHERE seq < 8 AND payload IS NOT NULL",
            )
            .expect("an unchanged key cannot newly violate its constraint");
        assert_eq!(updated.affected_rows, 2);
        assert!(values(
            &runtime,
            "SELECT payload FROM snapshots WHERE seq = 7",
            "payload"
        )
        .iter()
        .all(|payload| matches!(payload, Value::Null)),);

        // Moving a row onto a key another row holds is still refused,
        let error = runtime
            .execute_query("UPDATE snapshots SET id = '0008' WHERE seq = 7")
            .expect_err("an update must not take a key in use");
        assert!(error.to_string().contains("primary key"), "{error}");
        // and so is inserting the duplicate key again.
        let error = runtime
            .execute_query("INSERT INTO snapshots (id, seq, payload) VALUES ('0007', 7, 'again')")
            .expect_err("the key is taken");
        assert!(error.to_string().contains("primary key"), "{error}");
    }

    #[test]
    fn primary_key_still_rejects_duplicates_of_rows_on_disk() {
        let (_directory, runtime) = cold_table(&[
            "CREATE TABLE accounts (id TEXT PRIMARY KEY, v TEXT)",
            "INSERT INTO accounts (id, v) VALUES ('a', '1'), ('b', '2')",
        ]);
        let error = runtime
            .execute_query("INSERT INTO accounts (id, v) VALUES ('a', 'duplicate')")
            .expect_err("a primary key on disk must still reject its duplicate");
        assert!(error.to_string().contains("primary key"), "{error}");
        // An upsert must find the row on disk and update it, not append.
        runtime
            .execute_query(
                "INSERT INTO accounts (id, v) VALUES ('b', 'upserted') \
                 ON CONFLICT (id) DO UPDATE SET v = 'upserted'",
            )
            .expect("upsert over a row on disk");
        assert_eq!(
            values(&runtime, "SELECT v FROM accounts WHERE id = 'b'", "v"),
            vec![Value::text("upserted")]
        );
        // An UPDATE may not move a row onto a key held on disk either, but
        // rewriting a row under its own key stays legal.
        assert!(runtime
            .execute_query("UPDATE accounts SET id = 'a' WHERE id = 'b'")
            .is_err());
        runtime
            .execute_query("UPDATE accounts SET v = 'again' WHERE id = 'a'")
            .expect("update that keeps its key");
        // A key freed by a delete can be taken again.
        runtime
            .execute_query("DELETE FROM accounts WHERE id = 'a'")
            .expect("delete");
        runtime
            .execute_query("INSERT INTO accounts (id, v) VALUES ('a', 'reborn')")
            .expect("key freed by delete");
        assert_eq!(
            values(&runtime, "SELECT id FROM accounts ORDER BY id", "id"),
            vec![Value::text("a"), Value::text("b")]
        );
    }

    #[test]
    fn a_hash_index_on_the_key_serves_the_constraint_check_on_disk() {
        // The index is not unique: it only narrows the rows the constraint
        // has to look at. The constraint's own rule still decides.
        let (_directory, runtime) = cold_table(&[
            "CREATE TABLE accounts (id TEXT PRIMARY KEY, v TEXT)",
            "CREATE INDEX accounts_id ON accounts (id) USING HASH",
            "INSERT INTO accounts (id, v) VALUES ('a', '1'), ('b', '2')",
        ]);
        let error = runtime
            .execute_query("INSERT INTO accounts (id, v) VALUES ('a', 'duplicate')")
            .expect_err("duplicate primary key on disk");
        assert!(error.to_string().contains("primary key"), "{error}");
        runtime
            .execute_query(
                "INSERT INTO accounts (id, v) VALUES ('b', 'upserted') \
                 ON CONFLICT (id) DO UPDATE SET v = 'upserted'",
            )
            .expect("upsert over a row on disk");
        assert_eq!(
            values(&runtime, "SELECT v FROM accounts WHERE id = 'b'", "v"),
            vec![Value::text("upserted")]
        );
        assert!(runtime
            .execute_query("UPDATE accounts SET id = 'a' WHERE id = 'b'")
            .is_err());
        // Deleting and re-inserting a key inside one transaction, then
        // rolling back, leaves the original row holding it.
        for sql in [
            "BEGIN",
            "DELETE FROM accounts WHERE id = 'a'",
            "INSERT INTO accounts (id, v) VALUES ('a', 'replacement')",
            "ROLLBACK",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        assert_eq!(
            values(&runtime, "SELECT v FROM accounts WHERE id = 'a'", "v"),
            vec![Value::text("1")]
        );
        runtime
            .execute_query("INSERT INTO accounts (id, v) VALUES ('c', '3')")
            .expect("new key");
        assert_eq!(
            values(&runtime, "SELECT id FROM accounts ORDER BY id", "id").len(),
            3
        );
    }

    #[test]
    fn unique_column_still_rejects_duplicates_of_rows_on_disk() {
        let (_directory, runtime) = cold_table(&[
            "CREATE TABLE members (id INTEGER PRIMARY KEY, email TEXT UNIQUE, org TEXT)",
            "INSERT INTO members (id, email, org) VALUES (1, 'a@x', 'o'), (2, 'b@x', 'o')",
        ]);
        assert!(runtime
            .execute_query("INSERT INTO members (id, email, org) VALUES (3, 'a@x', 'o')")
            .is_err());
        runtime
            .execute_query("INSERT INTO members (id, email, org) VALUES (3, 'c@x', 'o')")
            .expect("a new key is admitted");
        assert_eq!(
            values(&runtime, "SELECT id FROM members ORDER BY id", "id").len(),
            3
        );
    }
}
