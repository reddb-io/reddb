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

#[cfg(test)]
thread_local! {
    static KEY_HOLDERS_FOUND: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    pub(crate) static KEY_IS_FREE: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    pub(crate) static SAVED_KEYS_READ: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    pub(crate) static ROWS_UNLOCKED: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

impl RedDBRuntime {
    fn index_key(&self, index: &RegisteredIndex, fields: &[(String, Value)]) -> Option<Vec<u8>> {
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

    pub(crate) fn unique_conflict_for_columnar_column(
        &self,
        collection: &str,
        column: &str,
        slot: usize,
        rows: &[Vec<Value>],
    ) -> RedDBResult<Option<EntityId>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let target = [column.to_string()];
        let indexes: Vec<RegisteredIndex> = self
            .index_store_ref()
            .unique_indexes(collection)
            .into_iter()
            .filter(|idx| matches_target(idx, Some(&target)))
            .collect();
        if indexes.is_empty() {
            return Ok(None);
        }
        let is_versioned = self.vcs_is_versioned(collection)?;
        let has_uuid = self.index_store_ref().has_uuid_columns(collection);
        let mut stack = [0u8; 16];
        for index in indexes {
            let pocket = index.hash_lookup_name();
            if !is_versioned
                && !has_uuid
                && !self.index_store_ref().hash.is_paged(collection, &pocket)
            {
                let mut conflict_keys: Vec<Vec<u8>> = Vec::new();
                self.index_store_ref()
                    .hash
                    .with_index(collection, &pocket, |opt_idx| {
                        if let Some(hash_idx) = opt_idx {
                            for row in rows {
                                let Some(val) = row.get(slot) else {
                                    continue;
                                };
                                if matches!(val, Value::Null) {
                                    continue;
                                }
                                let key = super::index_store::value_to_bytes_cow(val, &mut stack);
                                if hash_idx.contains_key(&key) {
                                    conflict_keys.push(key.into_owned());
                                }
                            }
                        }
                    });
                for key in conflict_keys {
                    if let Some(id) = self.unique_key_conflict(&index, &key, None)? {
                        return Ok(Some(id));
                    }
                }
            } else {
                for row in rows {
                    let Some(val) = row.get(slot) else {
                        continue;
                    };
                    if matches!(val, Value::Null) {
                        continue;
                    }
                    let bound = self
                        .index_store_ref()
                        .bind_column_value(collection, column, val);
                    let val_ref = bound.as_ref().unwrap_or(val);
                    let key = super::index_store::value_to_bytes_cow(val_ref, &mut stack);
                    if let Some(id) = self.unique_key_conflict(&index, &key, None)? {
                        return Ok(Some(id));
                    }
                }
            }
        }
        Ok(None)
    }

    pub(crate) fn try_unique_conflict_for_single_pk_pocket(
        &self,
        collection: &str,
        pocket: &str,
        column: &str,
        value: &Value,
    ) -> Option<RedDBResult<Option<EntityId>>> {
        if matches!(value, Value::Null) {
            return Some(Ok(None));
        }
        let idx_store = self.index_store_ref();
        let mut stack = [0u8; 16];
        let key = super::index_store::value_to_bytes_cow(value, &mut stack);
        let mut maybe_conflict: Option<bool> = None;
        idx_store.hash.with_index(collection, pocket, |opt_idx| {
            if let Some(hash_idx) = opt_idx {
                maybe_conflict = hash_idx.try_contains_key(&key);
            }
        });
        let maybe_conflict = maybe_conflict?;
        if !maybe_conflict {
            return Some(Ok(None));
        }
        let target = [column.to_string()];
        let index = idx_store
            .unique_indexes(collection)
            .into_iter()
            .find(|idx| matches_target(idx, Some(&target)))?;
        match self.unique_key_holder(&index, &key, None) {
            Ok((None, _)) => None,
            Ok((conflict, _)) => Some(Ok(conflict)),
            Err(err) => Some(Err(err)),
        }
    }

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

    fn unique_key_conflict(
        &self,
        index: &RegisteredIndex,
        key: &[u8],
        exclude: Option<EntityId>,
    ) -> RedDBResult<Option<EntityId>> {
        let (conflict, stale) = self.unique_key_holder(index, key, exclude)?;
        let pocket = index.hash_lookup_name();
        for id in stale {
            self.index_store_ref()
                .hash
                .remove(&index.collection, &pocket, key, id)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        }
        Ok(conflict)
    }

    fn unique_key_holder(
        &self,
        index: &RegisteredIndex,
        key: &[u8],
        exclude: Option<EntityId>,
    ) -> RedDBResult<(Option<EntityId>, Vec<EntityId>)> {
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
            return Ok((conflict, Vec::new()));
        }
        let pocket = index.hash_lookup_name();
        let holders = || {
            self.index_store_ref()
                .hash_lookup(&index.collection, &pocket, key)
                .map_err(RedDBError::Internal)
        };
        let mut candidates = holders()?;
        #[cfg(test)]
        if let Some(pause) = KEY_HOLDERS_FOUND.take() {
            pause();
        }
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
        let mut passed = Vec::new();
        let mut stale = Vec::new();
        loop {
            let mut gone = false;
            for &id in candidates.iter() {
                if exclude == Some(id) || passed.contains(&id) {
                    continue;
                }
                passed.push(id);
                if let Some(entity) = store.try_get(&index.collection, id, read_bytes_max)? {
                    if snapshots.row_reserves_unique_key(entity.xmin, entity.xmax, &own_xids) {
                        if snapshots.is_active(entity.xmin) && !own_xids.contains(&entity.xmin) {
                            return Err(crate::runtime::insert_wait::key_owned_by(entity.xmin, format!(
                                "serialization conflict: unique index '{}' is owned by active transaction {}; retry after it resolves",
                                index.name, entity.xmin
                            )));
                        }
                        if entity.xmax != 0 && self.inner.transaction_state.is_open(entity.xmax) {
                            return Err(RedDBError::Query(format!(
                                "serialization conflict: a key of unique index '{}' is being changed by active transaction {}; retry after it resolves",
                                index.name, entity.xmax
                            )));
                        }
                        return Ok((Some(id), stale));
                    }
                    if own_xids.contains(&entity.xmax) {
                        continue;
                    }
                } else {
                    gone = true;
                }
                stale.push(id);
            }
            if !gone {
                return Ok((None, stale));
            }
            let now = holders()?;
            if now == candidates {
                return Ok((None, stale));
            }
            candidates = now;
        }
    }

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
        let has_uuid = self.index_store_ref().has_uuid_columns(collection);
        for index in unique_indexes {
            if rows.len() == 1
                && !is_versioned
                && !has_uuid
                && index.columns.len() == 1
                && !index.columns[0].contains('.')
            {
                if !has_existing {
                    continue;
                }
                let pocket = index.hash_lookup_name();
                if !self.index_store_ref().hash.is_paged(collection, &pocket) {
                    let col = index.columns[0].as_str();
                    if let Some(val) = rows[0]
                        .fields
                        .iter()
                        .rev()
                        .find(|(name, _)| name == col)
                        .map(|(_, v)| v)
                        .filter(|v| !matches!(v, Value::Null))
                    {
                        let mut stack = [0u8; 16];
                        let key = super::index_store::value_to_bytes_cow(val, &mut stack);
                        let hit = self.index_store_ref().hash.with_index(
                            collection,
                            &pocket,
                            |opt_idx| opt_idx.is_some_and(|h| h.contains_key(&key)),
                        );
                        if hit && self.unique_key_conflict(&index, &key, None)?.is_some() {
                            return Err(duplicate_key_error(&index, collection));
                        }
                    }
                    continue;
                }
            }
            let mut proposed = if rows.len() > 1 {
                HashSet::with_capacity(rows.len())
            } else {
                HashSet::new()
            };
            for row in rows {
                let Some(key) = self.index_key(&index, &row.fields) else {
                    continue;
                };
                if has_existing && self.unique_key_conflict(&index, &key, None)?.is_some() {
                    return Err(duplicate_key_error(&index, collection));
                }
                if rows.len() > 1 && !proposed.insert(key) {
                    return Err(duplicate_key_error(&index, collection));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn enforce_unique_columnar_rows(
        &self,
        collection: &str,
        schema: &[String],
        rows: &[Vec<Value>],
    ) -> RedDBResult<()> {
        self.enforce_unique_columnar_rows_with_options(collection, schema, rows, false)
    }

    pub(crate) fn enforce_unique_columnar_rows_with_options(
        &self,
        collection: &str,
        schema: &[String],
        rows: &[Vec<Value>],
        skip_contract_rules: bool,
    ) -> RedDBResult<()> {
        let mut unique_indexes = self.index_store_ref().unique_indexes(collection);
        if unique_indexes.is_empty() || rows.is_empty() {
            return Ok(());
        }
        if skip_contract_rules {
            if let Some(contract) = self.db().collection_contract_arc(collection) {
                let rules =
                    reddb_engine::catalog::enforcement::resolved_uniqueness_rules(&contract);
                if !rules.is_empty() {
                    unique_indexes
                        .retain(|index| !rules.iter().any(|rule| rule.columns == index.columns));
                    if unique_indexes.is_empty() {
                        return Ok(());
                    }
                }
            }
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
                let is_paged = self.index_store_ref().hash.is_paged(collection, &pocket);
                if has_existing {
                    if !is_paged {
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
                    } else {
                        let mut stack = [0u8; 16];
                        for row in rows {
                            let Some(val) = row.get(slot) else {
                                continue;
                            };
                            if matches!(val, Value::Null) {
                                continue;
                            }
                            let key = super::index_store::value_to_bytes_cow(val, &mut stack);
                            if self.unique_key_conflict(&index, &key, None)?.is_some() {
                                return Err(duplicate_key_error(&index, collection));
                            }
                        }
                    }
                }
                if rows.len() > 1 {
                    enum IntraBatchState {
                        MonotonicI64(Option<i64>),
                        SetI64(HashSet<i64>),
                        SetBytes(HashSet<Vec<u8>>),
                    }
                    let mut state = IntraBatchState::MonotonicI64(None);
                    let mut stack = [0u8; 16];
                    for (row_idx, row) in rows.iter().enumerate() {
                        let Some(val) = row.get(slot) else {
                            continue;
                        };
                        if matches!(val, Value::Null) {
                            continue;
                        }
                        match &mut state {
                            IntraBatchState::MonotonicI64(max_seen) => match *val {
                                Value::BigInt(n) | Value::Integer(n) => {
                                    if max_seen.is_none_or(|prev| n > prev) {
                                        *max_seen = Some(n);
                                    } else if *max_seen == Some(n) {
                                        return Err(duplicate_key_error(&index, collection));
                                    } else {
                                        let mut set = HashSet::with_capacity(rows.len());
                                        for prior in &rows[..row_idx] {
                                            if let Some(Value::BigInt(p) | Value::Integer(p)) =
                                                prior.get(slot)
                                            {
                                                set.insert(*p);
                                            }
                                        }
                                        if !set.insert(n) {
                                            return Err(duplicate_key_error(&index, collection));
                                        }
                                        state = IntraBatchState::SetI64(set);
                                    }
                                }
                                _ => {
                                    let mut set = HashSet::with_capacity(rows.len());
                                    for prior in &rows[..row_idx] {
                                        if let Some(p) = prior.get(slot) {
                                            if !matches!(p, Value::Null) {
                                                let k = super::index_store::value_to_bytes_cow(
                                                    p, &mut stack,
                                                );
                                                set.insert(k.into_owned());
                                            }
                                        }
                                    }
                                    let key =
                                        super::index_store::value_to_bytes_cow(val, &mut stack);
                                    if !set.insert(key.into_owned()) {
                                        return Err(duplicate_key_error(&index, collection));
                                    }
                                    state = IntraBatchState::SetBytes(set);
                                }
                            },
                            IntraBatchState::SetI64(set_i64) => match *val {
                                Value::BigInt(n) | Value::Integer(n) => {
                                    if !set_i64.insert(n) {
                                        return Err(duplicate_key_error(&index, collection));
                                    }
                                }
                                _ => {
                                    let mut set =
                                        HashSet::with_capacity(set_i64.len() + rows.len());
                                    for &n in set_i64.iter() {
                                        set.insert(n.to_le_bytes().to_vec());
                                    }
                                    let key =
                                        super::index_store::value_to_bytes_cow(val, &mut stack);
                                    if !set.insert(key.into_owned()) {
                                        return Err(duplicate_key_error(&index, collection));
                                    }
                                    state = IntraBatchState::SetBytes(set);
                                }
                            },
                            IntraBatchState::SetBytes(seen_bytes) => {
                                let key = super::index_store::value_to_bytes_cow(val, &mut stack);
                                if !seen_bytes.insert(key.into_owned()) {
                                    return Err(duplicate_key_error(&index, collection));
                                }
                            }
                        }
                    }
                }
                continue;
            }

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
    use super::super::impl_dml_batch::UPDATE_COMMITTED;
    use super::{KEY_HOLDERS_FOUND, KEY_IS_FREE, SAVED_KEYS_READ};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::sync::{mpsc, Arc};
    use std::time::Duration;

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

        let error = runtime
            .execute_query("UPDATE snapshots SET id = '0008' WHERE seq = 7")
            .expect_err("an update must not take a key in use");
        assert!(error.to_string().contains("primary key"), "{error}");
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
        runtime
            .execute_query("UPDATE accounts SET v = 'again' WHERE id = 'a'")
            .expect("update that keeps its key");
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

    const INSERT_KEYED: &str = "INSERT INTO keyed (id, val, n) VALUES ($1, $2, $3)";
    const FAST_UPDATE: &str = "UPDATE keyed SET n = n + 1 WHERE id = 7";
    const NORMAL_UPDATE: &str = "UPDATE keyed SET n = 1 WHERE (id = 7)";

    fn open_keyed(directory: &tempfile::TempDir) -> RedDBRuntime {
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("keyed.rdb"))
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_auto_checkpoint(0),
        )
        .expect("open runtime");
        runtime.stop_background_tasks_for_test();
        runtime
    }

    fn keyed_table(saved: bool) -> (tempfile::TempDir, Arc<RedDBRuntime>) {
        let directory = tempfile::tempdir().expect("tempdir");
        let runtime = open_keyed(&directory);
        runtime
            .execute_query("CREATE TABLE keyed (id BIGINT PRIMARY KEY, val TEXT, n BIGINT)")
            .expect("create table");
        for id in 0..20 {
            let row = [Value::Integer(id), Value::text("first"), Value::Integer(0)];
            let result = runtime
                .execute_query_with_params(INSERT_KEYED, &row)
                .expect("row");
            assert_eq!(result.engine, "runtime-dml-fast");
        }
        if saved {
            runtime.checkpoint().expect("publish the table");
            runtime.checkpoint().expect("publish its index");
        }
        let store = runtime.db().store();
        let manager = store.get_collection("keyed").expect("collection");
        assert_eq!(manager.has_backing(), saved);
        (directory, Arc::new(runtime))
    }

    fn as_writer<T>(f: impl FnOnce() -> T) -> T {
        use crate::runtime::execution_context::{
            clear_current_auth_identity, set_current_auth_identity,
        };
        set_current_auth_identity("writer".to_string(), crate::auth::Role::Write);
        let result = f();
        clear_current_auth_identity();
        result
    }

    fn insert_ids(ids: std::ops::Range<i64>) -> String {
        let rows: Vec<_> = ids.map(|id| format!("({id}, 'batch', 0)")).collect();
        format!("INSERT INTO keyed (id, val, n) VALUES {}", rows.join(", "))
    }

    fn insert_seven(runtime: &RedDBRuntime) -> Result<(), String> {
        let row = [Value::Integer(7), Value::text("again"), Value::Integer(100)];
        runtime
            .execute_query_with_params(INSERT_KEYED, &row)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn wrong_with_seven(
        directory: &tempfile::TempDir,
        runtime: Arc<RedDBRuntime>,
        inserts: Vec<Result<(), String>>,
    ) -> Vec<String> {
        let mut wrong = Vec::new();
        for (number, insert) in inserts.into_iter().enumerate() {
            match insert {
                Err(error) if error.contains("duplicate") || error.contains("primary key") => {}
                other => wrong.push(format!("INSERT {}: {other:?}", number + 1)),
            }
        }
        let mut check = |runtime: &RedDBRuntime, when: &str| {
            for sql in [
                "SELECT id, n FROM keyed WHERE id = 7",
                "SELECT id, n FROM keyed",
            ] {
                let records = runtime.execute_query(sql).expect(sql).result.records;
                let found: Vec<_> = records
                    .iter()
                    .filter(|row| {
                        matches!(row.get("id"), Some(Value::Integer(7) | Value::BigInt(7)))
                    })
                    .map(|row| row.get("n").cloned())
                    .collect();
                if !matches!(
                    found.as_slice(),
                    [Some(Value::Integer(1) | Value::BigInt(1))]
                ) {
                    wrong.push(format!("{when}, {sql}: row 7 has n {found:?}"));
                }
            }
        };
        check(&runtime, "running");
        drop(runtime);
        check(&open_keyed(directory), "after a restart");
        wrong
    }

    fn insert_stops_for_an_update(saved: bool, login: bool, update: &'static str, engine: &str) {
        let (directory, runtime) = keyed_table(saved);
        let (to_test, from_pause) = mpsc::channel();
        let writer = Arc::clone(&runtime);
        KEY_HOLDERS_FOUND.set(Some(Box::new(move || {
            let (finished, is_finished) = mpsc::channel();
            let update = std::thread::spawn(move || {
                let result = writer.execute_query(update);
                let _ = finished.send(());
                result
            });
            let in_between = is_finished.recv_timeout(Duration::from_secs(3)).is_ok();
            to_test.send((update, in_between)).expect("test waits");
        })));
        let insert = if login {
            as_writer(|| insert_seven(&runtime))
        } else {
            insert_seven(&runtime)
        };
        let (update, in_between) = from_pause
            .try_recv()
            .expect("the INSERT did not stop where this test needs it");
        let updated = update.join().expect("update thread").expect("update");
        assert_eq!((updated.engine, updated.affected_rows), (engine, 1));
        assert!(in_between || saved, "the UPDATE had to wait");
        let wrong = wrong_with_seven(&directory, runtime, vec![insert]);
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    fn update_stops_for_two_inserts(saved: bool) {
        let (directory, runtime) = keyed_table(saved);
        let (committed, is_committed) = mpsc::channel();
        let (go_on, may_go_on) = mpsc::channel::<()>();
        let writer = Arc::clone(&runtime);
        let update = std::thread::spawn(move || {
            UPDATE_COMMITTED.set(Some(Box::new(move || {
                committed.send(()).expect("test waits");
                let _ = may_go_on.recv_timeout(Duration::from_secs(60));
            })));
            writer.execute_query(NORMAL_UPDATE)
        });
        is_committed
            .recv_timeout(Duration::from_secs(20))
            .expect("the UPDATE did not stop where this test needs it");
        let inserts: Vec<_> = (0..2)
            .map(|_| {
                let writer = Arc::clone(&runtime);
                let (finished, is_finished) = mpsc::channel();
                let insert = std::thread::spawn(move || {
                    let result = insert_seven(&writer);
                    let _ = finished.send(());
                    result
                });
                let _ = is_finished.recv_timeout(Duration::from_secs(3));
                insert
            })
            .collect();
        go_on.send(()).expect("the UPDATE waits");
        let updated = update.join().expect("update thread").expect("update");
        assert_eq!((updated.engine, updated.affected_rows), ("runtime-dml", 1));
        let inserts = inserts
            .into_iter()
            .map(|insert| insert.join().expect("insert thread"))
            .collect();
        let wrong = wrong_with_seven(&directory, runtime, inserts);
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn an_insert_beside_a_fast_update_of_its_key_is_refused() {
        insert_stops_for_an_update(false, false, FAST_UPDATE, "runtime-dml-fast");
    }

    #[test]
    fn an_insert_beside_a_normal_update_of_its_key_is_refused() {
        insert_stops_for_an_update(false, false, NORMAL_UPDATE, "runtime-dml");
    }

    #[test]
    fn two_inserts_beside_an_update_that_committed_are_refused() {
        update_stops_for_two_inserts(false);
    }

    #[test]
    fn an_insert_with_a_login_beside_an_update_of_its_key_is_refused() {
        insert_stops_for_an_update(false, true, FAST_UPDATE, "runtime-dml-fast");
        insert_stops_for_an_update(false, true, NORMAL_UPDATE, "runtime-dml");
    }

    #[test]
    fn a_literal_insert_with_a_login_keeps_its_rules() {
        let (_directory, runtime) = keyed_table(true);
        as_writer(|| {
            let run = |sql: &str| runtime.execute_query(sql);
            assert_eq!(
                run("INSERT INTO keyed (id, val, n) VALUES (100, 'new', -1)")
                    .expect("a new key")
                    .affected_rows,
                1
            );
            for refused in [
                "INSERT INTO keyed (id, val, n) VALUES (100, 'again', 0)",
                "INSERT INTO keyed (id, val, n) VALUES (7, 'again', 0)",
                "INSERT INTO keyed (id, val, n) VALUES (NULL, 'no key', 0)",
                "INSERT INTO keyed (id, val, n) VALUES (101, 'no number', 'x')",
            ] {
                assert!(run(refused).is_err(), "{refused}");
            }
            run("INSERT INTO keyed (id) VALUES (102)").expect("a key alone");
        });
        assert_eq!(
            values(&runtime, "SELECT id FROM keyed WHERE id >= 100", "id").len(),
            2
        );
    }

    #[test]
    fn batches_with_a_login_share_their_flushes() {
        const USERS: i64 = 8;
        const STATEMENTS: i64 = 12;
        let directory = tempfile::tempdir().expect("tempdir");
        let runtime = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(directory.path().join("batches.rdb"))
                    .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                    .with_group_commit_window_ms(5)
                    .with_group_commit_max_statements(32),
            )
            .expect("open runtime"),
        );
        runtime
            .execute_query("CREATE TABLE keyed (id BIGINT PRIMARY KEY, val TEXT, n BIGINT)")
            .expect("create table");
        let store = runtime.db().store();
        let before = store.wal_fsync_count();
        let start = Arc::new(std::sync::Barrier::new(USERS as usize));
        let users: Vec<_> = (0..USERS)
            .map(|user| {
                let (runtime, start) = (Arc::clone(&runtime), Arc::clone(&start));
                std::thread::spawn(move || {
                    start.wait();
                    for statement in 0..STATEMENTS {
                        let first = (user * STATEMENTS + statement) * 10;
                        let sql = insert_ids(first..first + 10);
                        let result = as_writer(|| runtime.execute_query(&sql)).expect("batch");
                        assert_eq!((result.engine, result.affected_rows), ("runtime-dml", 10));
                    }
                })
            })
            .collect();
        for user in users {
            user.join().expect("user");
        }
        let flushes = store.wal_fsync_count() - before;
        let statements = (USERS * STATEMENTS) as u64;
        assert!(flushes > 0, "nothing was flushed, so this shows nothing");
        assert!(
            flushes * 2 < statements,
            "{flushes} flushes, {statements} statements"
        );
        let ids = values(&runtime, "SELECT id FROM keyed", "id");
        assert_eq!(ids.len() as u64, statements * 10);
    }

    #[test]
    fn one_of_two_batches_with_the_same_keys_is_stored() {
        for saved in [false, true] {
            let (_directory, runtime) = keyed_table(saved);
            for round in 0..12 {
                let first = 1000 + round * 100;
                let start = Arc::new(std::sync::Barrier::new(2));
                let batches: Vec<_> = [first..first + 10, first + 5..first + 15]
                    .into_iter()
                    .map(|ids| {
                        let (runtime, start) = (Arc::clone(&runtime), Arc::clone(&start));
                        std::thread::spawn(move || {
                            start.wait();
                            as_writer(|| runtime.execute_query(&insert_ids(ids))).is_ok()
                        })
                    })
                    .collect();
                let stored = batches
                    .into_iter()
                    .map(|batch| batch.join().expect("batch"))
                    .filter(|stored| *stored)
                    .count();
                assert_eq!(stored, 1, "round {round}, saved {saved}");
                let sql = format!("SELECT id FROM keyed WHERE id >= {first}");
                assert_eq!(values(&runtime, &sql, "id").len(), 10, "round {round}");
            }
        }
    }

    #[test]
    fn an_insert_of_a_new_key_does_not_wait_for_an_update_of_a_saved_table() {
        for restart in [false, true] {
            insert_beside_an_update_of_a_saved_table(false, 1, restart);
            insert_beside_an_update_of_a_saved_table(false, 10, restart);
        }
    }

    #[test]
    fn an_insert_with_a_login_does_not_wait_for_an_update_of_a_saved_table() {
        for restart in [false, true] {
            insert_beside_an_update_of_a_saved_table(true, 1, restart);
            insert_beside_an_update_of_a_saved_table(true, 10, restart);
        }
    }

    fn insert_beside_an_update_of_a_saved_table(login: bool, rows: i64, restart: bool) {
        let (directory, mut runtime) = keyed_table(true);
        if restart {
            drop(runtime);
            runtime = Arc::new(open_keyed(&directory));
        }
        let (committed, is_committed) = mpsc::channel();
        let (go_on, may_go_on) = mpsc::channel::<()>();
        let writer = Arc::clone(&runtime);
        let update = std::thread::spawn(move || {
            UPDATE_COMMITTED.set(Some(Box::new(move || {
                committed.send(()).expect("test waits");
                let _ = may_go_on.recv_timeout(Duration::from_secs(60));
            })));
            writer.execute_query(NORMAL_UPDATE)
        });
        is_committed
            .recv_timeout(Duration::from_secs(20))
            .expect("the UPDATE did not stop where this test needs it");
        let writer = Arc::clone(&runtime);
        let (inserted, is_inserted) = mpsc::channel();
        let insert = std::thread::spawn(move || {
            let row = [Value::Integer(100), Value::text("new"), Value::Integer(0)];
            let insert = || match rows {
                1 if !login => writer.execute_query_with_params(INSERT_KEYED, &row),
                rows => writer.execute_query(&insert_ids(100..100 + rows)),
            };
            let result = if login { as_writer(insert) } else { insert() };
            let _ = inserted.send(());
            result.map(|result| (result.engine, result.affected_rows))
        });
        let in_between = is_inserted.recv_timeout(Duration::from_secs(5)).is_ok();
        go_on.send(()).expect("the UPDATE waits");
        update.join().expect("update thread").expect("update");
        let engine = if login {
            "runtime-dml"
        } else {
            "runtime-dml-fast"
        };
        assert_eq!(
            insert.join().expect("insert thread").expect("insert"),
            (engine, rows as u64)
        );
        assert!(
            in_between,
            "the INSERT waited for the UPDATE of another row, restart {restart}"
        );
        assert!(insert_seven(&runtime).is_err(), "restart {restart}");
        assert_eq!(
            values(&runtime, "SELECT id FROM keyed", "id").len() as i64,
            20 + rows
        );
    }

    #[test]
    fn inserts_beside_updates_of_a_saved_table_are_refused() {
        for login in [false, true] {
            insert_stops_for_an_update(true, login, FAST_UPDATE, "runtime-dml-fast");
            insert_stops_for_an_update(true, login, NORMAL_UPDATE, "runtime-dml");
        }
        update_stops_for_two_inserts(true);
    }

    #[test]
    fn an_insert_of_any_new_key_does_not_wait_for_an_update_of_a_saved_table() {
        fn uuid(n: usize) -> String {
            format!("00000000-0000-4000-8000-0000000000{n:02}")
        }
        for since in [
            Since::Save,
            Since::Restart,
            Since::NewColumn { named: true },
            Since::NewColumn { named: false },
        ] {
            any_key_beside_an_update(since, "TEXT", |n| Value::text(format!("k{n}")));
            any_key_beside_an_update(since, "UUID", |n| Value::text(uuid(n)));
            any_key_beside_an_update(since, "BIGINT", |n| Value::Integer((n as i64 * 7) % 25));
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Since {
        Save,
        Restart,
        NewColumn { named: bool },
    }

    fn any_key_beside_an_update(since: Since, kind: &str, key: fn(usize) -> Value) {
        let when = format!("{kind}, {since:?}");
        let directory = tempfile::tempdir().expect("tempdir");
        let mut runtime = Arc::new(open_keyed(&directory));
        runtime
            .execute_query(&format!(
                "CREATE TABLE named (name {kind} PRIMARY KEY, n BIGINT)"
            ))
            .expect("create table");
        let insert_into = move |runtime: &RedDBRuntime, n: usize, extra: bool| {
            let row = [key(n), Value::Integer(0)];
            let sql = if extra {
                "INSERT INTO named (name, n, extra) VALUES ($1, $2, 'x')"
            } else {
                "INSERT INTO named (name, n) VALUES ($1, $2)"
            };
            runtime
                .execute_query_with_params(sql, &row)
                .map(|result| result.affected_rows)
        };
        let named = matches!(since, Since::NewColumn { named: true });
        let insert = move |runtime: &RedDBRuntime, n: usize| insert_into(runtime, n, named);
        for n in 0..20 {
            assert_eq!(insert_into(&runtime, n, false).expect("row"), 1, "{when}");
        }
        runtime.checkpoint().expect("publish the table");
        runtime.checkpoint().expect("publish its index");
        match since {
            Since::Save => {}
            Since::Restart => {
                drop(runtime);
                runtime = Arc::new(open_keyed(&directory));
            }
            Since::NewColumn { .. } => {
                runtime
                    .execute_query("ALTER TABLE named ADD COLUMN extra TEXT")
                    .expect("add column");
            }
        }
        let lock = crate::application::collection_contract_enforcer::row_constraint_lock(
            &runtime, "named",
        )
        .expect("the key has a lock");
        let update = lock.lock_for_point_update().expect("no other lock");
        let writer = Arc::clone(&runtime);
        let (inserted, is_inserted) = mpsc::channel();
        let new = std::thread::spawn(move || {
            let result = insert(&writer, 20);
            let _ = inserted.send(());
            result
        });
        let in_between = is_inserted.recv_timeout(Duration::from_secs(5)).is_ok();
        drop(update);
        assert_eq!(new.join().expect("thread").expect("INSERT"), 1, "{when}");
        assert!(in_between, "{when}: the INSERT waited for the UPDATE");
        let check = |runtime: &RedDBRuntime| {
            for n in [3, 7, 20] {
                assert!(insert(runtime, n).is_err(), "{when}: key {n} again");
            }
            let all = values(runtime, "SELECT name FROM named", "name");
            assert_eq!(all.len(), 21, "{when}");
            if named {
                let new = "SELECT name FROM named WHERE extra = 'x'";
                assert_eq!(values(runtime, new, "name").len(), 1, "{when}");
            }
        };
        check(&runtime);
        drop(lock);
        drop(runtime);
        check(&open_keyed(&directory));
    }

    #[test]
    fn a_key_saved_between_the_look_and_the_lock_is_refused() {
        for rows in [1, 10] {
            let (directory, runtime) = keyed_table(true);
            drop(runtime);
            let runtime = Arc::new(open_keyed(&directory));
            let (to_test, from_pause) = mpsc::channel();
            let writer = Arc::clone(&runtime);
            SAVED_KEYS_READ.set(Some(Box::new(move || {
                let (finished, is_finished) = mpsc::channel();
                std::thread::spawn(move || {
                    let row = [Value::Integer(105), Value::text("won"), Value::Integer(1)];
                    let result = writer
                        .execute_query_with_params(INSERT_KEYED, &row)
                        .and_then(|_| writer.checkpoint())
                        .and_then(|()| writer.checkpoint())
                        .map_err(|error| error.to_string());
                    drop(writer);
                    let _ = finished.send(result);
                });
                let result = is_finished.recv_timeout(Duration::from_secs(60));
                to_test.send(result).expect("test waits");
            })));
            let first = if rows == 1 { 105 } else { 100 };
            let late = runtime.execute_query(&insert_ids(first..first + rows));
            from_pause
                .try_recv()
                .expect("the INSERT did not stop where this test needs it")
                .expect("the other INSERT and the checkpoint did not finish")
                .expect("the other INSERT and the checkpoint");
            assert!(late.is_err(), "{rows} rows: {late:?}");
            let check = |runtime: &RedDBRuntime| {
                let sql = "SELECT id, val FROM keyed WHERE id >= 100";
                assert_eq!(values(runtime, sql, "val"), [Value::text("won")], "{rows}");
            };
            check(&runtime);
            drop(runtime);
            check(&open_keyed(&directory));
        }
    }

    #[test]
    fn only_an_insert_of_the_same_key_waits_for_an_insert() {
        for saved in [false, true] {
            let (directory, runtime) = keyed_table(saved);
            let shared = Arc::clone(&runtime);
            let insert = move |id: i64| {
                let writer = Arc::clone(&shared);
                let (finished, is_finished) = mpsc::channel();
                let thread = std::thread::spawn(move || {
                    let row = [Value::Integer(id), Value::text("new"), Value::Integer(0)];
                    let result = writer.execute_query_with_params(INSERT_KEYED, &row).is_ok();
                    let _ = finished.send(());
                    result
                });
                (thread, is_finished)
            };
            let (to_test, from_pause) = mpsc::channel();
            KEY_IS_FREE.set(Some(Box::new(move || {
                let (same, same_is_finished) = insert(100);
                let others: Vec<_> = (101..109).map(insert).collect();
                let went_on = others
                    .iter()
                    .filter(|(_, finished)| finished.recv_timeout(Duration::from_secs(2)).is_ok())
                    .count();
                let waited = same_is_finished
                    .recv_timeout(Duration::from_millis(200))
                    .is_err();
                let others: Vec<_> = others.into_iter().map(|(thread, _)| thread).collect();
                to_test
                    .send((same, others, waited, went_on))
                    .expect("test waits");
            })));
            let row = [Value::Integer(100), Value::text("new"), Value::Integer(0)];
            runtime
                .execute_query_with_params(INSERT_KEYED, &row)
                .expect("the first INSERT");
            let (same, others, waited, went_on) = from_pause
                .try_recv()
                .expect("the INSERT did not stop where this test needs it");
            assert!(waited, "saved {saved}: two INSERTs had the same key");
            assert!(went_on >= 5, "saved {saved}: only {went_on} of 8 went on");
            assert!(
                !same.join().expect("same key"),
                "saved {saved}: stored twice"
            );
            assert!(others
                .into_iter()
                .all(|other| other.join().expect("other key")));
            let check = |runtime: &RedDBRuntime, when: &str| {
                let sql = "SELECT id FROM keyed WHERE id >= 100";
                assert_eq!(values(runtime, sql, "id").len(), 9, "saved {saved}, {when}");
            };
            check(&runtime, "running");
            drop(runtime);
            check(&open_keyed(&directory), "after a restart");
        }
    }

    #[cfg(target_os = "linux")]
    fn copy_files(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).expect("directory of the copy");
        for entry in std::fs::read_dir(from).expect("files of the database") {
            let entry = entry.expect("file");
            let to = to.join(entry.file_name());
            if entry.file_type().expect("type of the file").is_dir() {
                copy_files(&entry.path(), &to);
            } else {
                std::fs::copy(entry.path(), to).expect("copy of a file");
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_kill_beside_an_insert_leaves_its_key_free_or_taken() {
        for saved in [false, true] {
            let (directory, runtime) = keyed_table(saved);
            let before = tempfile::tempdir().expect("first copy");
            let (files, copy) = (directory.path().to_owned(), before.path().to_owned());
            let (copied, is_copied) = mpsc::channel();
            KEY_IS_FREE.set(Some(Box::new(move || {
                copy_files(&files, &copy);
                copied.send(()).expect("test waits");
            })));
            let row = [Value::Integer(100), Value::text("new"), Value::Integer(0)];
            runtime
                .execute_query_with_params(INSERT_KEYED, &row)
                .expect("INSERT");
            is_copied
                .try_recv()
                .expect("the INSERT did not stop where this test needs it");
            let after = tempfile::tempdir().expect("second copy");
            copy_files(directory.path(), after.path());
            for (copy, stored) in [(before, 0), (after, 1)] {
                let killed = open_keyed(&copy);
                let sql = "SELECT id FROM keyed";
                assert_eq!(
                    values(&killed, sql, "id").len(),
                    20 + stored,
                    "saved {saved}"
                );
                let again = killed.execute_query_with_params(INSERT_KEYED, &row);
                assert_eq!(again.is_ok(), stored == 0, "saved {saved}: {again:?}");
                assert_eq!(values(&killed, sql, "id").len(), 21, "saved {saved}");
            }
        }
    }

    #[test]
    fn mixed_writers_never_store_a_key_twice() {
        use crate::runtime::execution_context::{
            clear_current_connection_id, set_current_connection_id,
        };
        use std::sync::atomic::{AtomicI64, Ordering};
        const KEYS: usize = 12;
        for saved in [false, true] {
            let (directory, runtime) = keyed_table(saved);
            let first = 14;
            let rows: Arc<Vec<AtomicI64>> = Arc::new(
                (0..KEYS)
                    .map(|key| AtomicI64::from(i64::from(key < 6)))
                    .collect(),
            );
            let clients: Vec<_> = (0..8u64)
                .map(|client| {
                    let (runtime, rows) = (Arc::clone(&runtime), Arc::clone(&rows));
                    std::thread::spawn(move || {
                        set_current_connection_id(77_000 + client);
                        let mut state = 0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(client + 1);
                        let mut next = |below: u64| {
                            state ^= state << 13;
                            state ^= state >> 7;
                            state ^= state << 17;
                            state % below
                        };
                        for step in 0..250_u64 {
                            let key = next(KEYS as u64) as usize;
                            let id = first + key as i64;
                            let affected = |sql: &str| {
                                runtime
                                    .execute_query(sql)
                                    .map_or(0, |result| result.affected_rows as i64)
                            };
                            let insert =
                                format!("INSERT INTO keyed (id, val, n) VALUES ({id}, 'x', 0)");
                            match next(10) {
                                0..=2 => {
                                    let row =
                                        [Value::Integer(id), Value::text("p"), Value::Integer(0)];
                                    let stored = runtime
                                        .execute_query_with_params(INSERT_KEYED, &row)
                                        .map_or(0, |result| result.affected_rows as i64);
                                    rows[key].fetch_add(stored, Ordering::SeqCst);
                                }
                                3 | 4 => {
                                    let stored = as_writer(|| affected(&insert));
                                    rows[key].fetch_add(stored, Ordering::SeqCst);
                                }
                                5 | 6 => {
                                    let gone =
                                        affected(&format!("DELETE FROM keyed WHERE id = {id}"));
                                    rows[key].fetch_sub(gone, Ordering::SeqCst);
                                }
                                7 | 8 => {
                                    affected(&format!(
                                        "UPDATE keyed SET n = n + 1 WHERE id = {id}"
                                    ));
                                }
                                _ => {
                                    runtime.execute_query("BEGIN").expect("BEGIN");
                                    affected(&insert);
                                    runtime.execute_query("ROLLBACK").expect("ROLLBACK");
                                }
                            }
                            if client == 0 && step % 100 == 99 {
                                runtime.checkpoint().expect("checkpoint");
                            }
                        }
                        clear_current_connection_id();
                    })
                })
                .collect();
            for client in clients {
                client.join().expect("client");
            }
            let check = |runtime: &RedDBRuntime, when: &str| {
                let all = values(runtime, "SELECT id FROM keyed WHERE id >= 14", "id");
                for (key, expected) in rows.iter().enumerate() {
                    let id = first + key as i64;
                    let expected = expected.load(Ordering::SeqCst);
                    let by_key = format!("SELECT id FROM keyed WHERE id = {id}");
                    let in_all = all
                        .iter()
                        .filter(|value| {
                            matches!(value, Value::Integer(n) | Value::BigInt(n) if *n == id)
                        })
                        .count() as i64;
                    let found = values(runtime, &by_key, "id").len() as i64;
                    assert!(
                        (0..=1).contains(&expected) && found == expected && in_all == expected,
                        "saved {saved}, {when}, key {id}: {expected} stored, {found} by key, {in_all} in all rows"
                    );
                }
            };
            check(&runtime, "running");
            drop(runtime);
            check(&open_keyed(&directory), "after a restart");
        }
    }
}
