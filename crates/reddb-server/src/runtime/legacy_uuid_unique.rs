//! Startup-only physical repair. The writer owns the file and the runtime has
//! not admitted sessions yet. WAL replay precedes this pass. Reopening after
//! publication restores index overlays from the replayed rows in the usual way.
use crate::storage::unified::store::RowPublication;
use crate::storage::{EntityData, EntityId, SegmentManager, UnifiedEntity};
use crate::{RedDBError, RedDBResult, RedDBRuntime};
use reddb_engine::catalog::enforcement::resolved_uniqueness_rules;
use reddb_types::{DataType, Value};
use std::collections::{BTreeMap, HashMap};

impl RedDBRuntime {
    /// First unresolved diagnostic per table, for the local database operator.
    pub fn legacy_uuid_unique_diagnostic(&self, table: &str) -> Option<&str> {
        self.inner
            .legacy_uuid_conflicts
            .get()?
            .get(table)
            .map(String::as_str)
    }

    pub(crate) fn check_legacy_uuid_writable(&self, table: &str) -> RedDBResult<()> {
        if self.legacy_uuid_unique_diagnostic(table).is_some() {
            // A client may only be entitled to one tenant's rows.
            return Err(RedDBError::InvalidOperation(format!(
                "writes to '{table}' are blocked by legacy UUID UNIQUE repair; see the operator diagnostic"
            )));
        }
        Ok(())
    }

    pub(super) fn heal_legacy_uuid_unique(&self) -> RedDBResult<()> {
        let mut conflicts = BTreeMap::new();
        let mut publish_catalog = false;
        for contract in self.db().collection_contracts() {
            if contract.declared_model != crate::catalog::CollectionModel::TABLE
                || !contract
                    .declared_columns
                    .iter()
                    .any(|c| c.data_type.eq_ignore_ascii_case("uuid"))
            {
                continue;
            }
            let declared = resolved_uniqueness_rules(&contract);
            let indexes = self.index_store_ref().unique_indexes(&contract.name);
            let columns: Vec<_> = contract
                .declared_columns
                .iter()
                .enumerate()
                .filter(|(_, col)| {
                    col.data_type.eq_ignore_ascii_case("uuid")
                        && declared
                            .iter()
                            .map(|r| &r.columns)
                            .chain(indexes.iter().map(|i| &i.columns))
                            .any(|cols| cols.as_slice() == std::slice::from_ref(&col.name))
                })
                .map(|(offset, col)| (offset, col.name.as_str()))
                .collect();
            if columns.is_empty() {
                continue;
            }
            #[cfg(test)]
            let started = std::time::Instant::now();
            let Some(manager) = self.db().store().get_collection(&contract.name) else {
                continue;
            };
            let signature = verification_signature(
                &contract.name,
                contract.declared_columns.iter().map(|c| c.name.as_str()),
                &columns,
                &manager,
                self.db().is_paged(),
            );
            let already_verified = signature.is_some() && signature == manager.verified_uuid();
            let skip = already_verified;
            #[cfg(test)]
            let skip = skip && !tests::FORCE_SCAN.get();
            if skip {
                #[cfg(test)]
                tests::OBSERVATION.set(Some((true, started.elapsed())));
                continue;
            }
            let finding = self.heal_uuid_table(&manager, &columns, signature)?;
            publish_catalog |= self.db().is_paged()
                && !already_verified
                && signature.is_some()
                && manager.verified_uuid() == signature;
            #[cfg(test)]
            tests::OBSERVATION.set(Some((false, started.elapsed())));
            if let Some(reason) = finding {
                tracing::error!(collection = %contract.name, %reason, "legacy UUID UNIQUE repair requires operator intervention");
                conflicts.insert(contract.name.clone(), reason);
            }
        }
        if publish_catalog
            && !self.db().options().read_only
            && !self.write_gate().is_read_only()
            && self.db().options().replication.role
                == crate::replication::ReplicationRole::Standalone
        {
            // Persist the small updated catalog once for all freshly checked
            // immutable bases. No user rows or runtime indexes need rewriting.
            self.db().store().flush_paged_registry()?;
        }
        if !conflicts.is_empty() {
            self.inner
                .legacy_uuid_conflicts
                .set(conflicts)
                .expect("repair runs once before accepting writes");
        }
        Ok(())
    }

    fn heal_uuid_table(
        &self,
        manager: &SegmentManager,
        columns: &[(usize, &str)],
        signature: Option<[u8; 32]>,
    ) -> RedDBResult<Option<String>> {
        let store = self.db().store();
        let table = manager.collection();
        let snapshots = self.snapshot_manager();
        let own = Default::default();
        let (mut workspace, limit) = self.reserve_index_scan(manager)?;
        let mut plan = UuidRepairPlan::default();
        let mut finding = None;
        let mut hidden_legacy = false;
        manager
            .rows(crate::storage::Versions::All)
            .at_most_bytes(limit)
            .each(|entity| {
                if snapshots.row_reserves_unique_key(entity.xmin, entity.xmax, &own) {
                    finding = plan
                        .stage_legacy_row(table, columns, entity, &mut workspace)
                        .err();
                } else if let Some(row) = entity.data.as_row() {
                    hidden_legacy |= columns.iter().any(|&(offset, name)| {
                        !matches!(
                            field(row, offset, name),
                            None | Some(Value::Null | Value::Uuid(_))
                        )
                    });
                }
                finding.is_none()
            })?;
        if (finding.is_some() || !plan.replacements.is_empty())
            && !self.db().options().read_only
            && self.db().options().replication.role
                != crate::replication::ReplicationRole::Standalone
        {
            // Logical replication bypasses local DML fences and does not ship
            // physical replacements. Do not serve divergent keys on promotion.
            return Err(RedDBError::InvalidOperation(format!(
                "legacy UUID UNIQUE on '{table}' requires offline standalone repair before starting replication"
            )));
        }
        if finding.is_none() && plan.replacements.is_empty() && !hidden_legacy {
            if let Some(signature) = signature {
                manager.remember_verified_uuid(signature);
            }
        }
        if finding.is_some() || plan.replacements.is_empty() {
            return Ok(finding);
        }
        manager
            .rows(crate::storage::Versions::All)
            .at_most_bytes(limit)
            .each(|entity| {
                if !snapshots.row_reserves_unique_key(entity.xmin, entity.xmax, &own) {
                    return true;
                }
                let Some(row) = entity.data.as_row() else {
                    return true;
                };
                for &(offset, name) in columns {
                    let value = field(row, offset, name);
                    if let Some(Value::Uuid(bytes)) = value {
                        if let Some(&previous) = plan.legacy_keys.get(&(offset, *bytes)) {
                            finding = Some(collision(table, name, *bytes, previous, entity.id));
                            return false;
                        }
                    }
                }
                true
            })?;
        if finding.is_some() {
            return Ok(finding);
        }
        if self.db().options().read_only || self.write_gate().is_read_only() {
            return Ok(Some(format!(
                "legacy UUID values in '{table}' require a writable open"
            )));
        }
        if self.vcs_is_versioned(table)? {
            return Ok(Some(format!(
                "legacy UUID values in versioned table '{table}' require branch-aware repair"
            )));
        }
        let mut rows = RowPublication::default();
        drop(plan.legacy_keys);
        for entity in plan.replacements {
            let metadata = store.try_get_metadata(table, entity.id, limit)?;
            if let Some(metadata) = metadata.as_ref() {
                let encoded =
                    reddb_engine::storage::metadata_codec::serialize_metadata(Some(metadata));
                if !workspace.try_grow(encoded.len().saturating_mul(8)) {
                    return Ok(Some(format!(
                        "UUID repair of '{table}' exceeds the available memory budget"
                    )));
                }
            }
            rows.replacements.push((table.to_owned(), entity, metadata));
        }
        let repaired = rows.replacements.len();
        store.publish_rows(rows)?;
        #[cfg(test)]
        if std::env::var("REDDB_TEST_EXIT_AFTER_UUID_PUBLICATION").as_deref() == Ok(table) {
            std::process::exit(216);
        }
        drop(workspace);
        self.rebuild_runtime_indexes_for_table(table)?;
        // The old paged signature describes the pre-repair tree. The next
        // clean open can certify its replacement after publication.
        if !self.db().is_paged() && !hidden_legacy {
            if let Some(signature) = signature {
                manager.remember_verified_uuid(signature);
            }
        }
        self.checkpoint_local()?;
        tracing::info!(
            collection = table,
            repaired,
            "repaired legacy UUID UNIQUE rows"
        );
        Ok(None)
    }
}

/// Embedded marks belong to the checksummed row snapshot. A paged mark also
/// identifies the sealed primary tree and is unusable with a resident overlay.
fn verification_signature<'a>(
    table: &'a str,
    names: impl ExactSizeIterator<Item = &'a str>,
    columns: &[(usize, &str)],
    manager: &SegmentManager,
    paged: bool,
) -> Option<[u8; 32]> {
    let mut hash = blake3::Hasher::new_derive_key("RedDB legacy UUID UNIQUE check v1");
    hash.update(&(names.len() as u64).to_le_bytes());
    for name in std::iter::once(table).chain(names) {
        hash.update(&(name.len() as u64).to_le_bytes());
        hash.update(name.as_bytes());
    }
    hash.update(&(columns.len() as u64).to_le_bytes());
    for &(offset, _) in columns {
        hash.update(&(offset as u64).to_le_bytes());
    }
    if paged {
        manager
            .clean_backing_cut()?
            .sealed_primary_image()
            .map(|(root, digest)| {
                hash.update(b"paged");
                hash.update(&root.to_le_bytes());
                hash.update(&digest);
                *hash.finalize().as_bytes()
            })
    } else {
        hash.update(b"embedded");
        Some(*hash.finalize().as_bytes())
    }
}

#[derive(Default)]
struct UuidRepairPlan {
    legacy_keys: HashMap<(usize, [u8; 16]), EntityId>,
    replacements: Vec<UnifiedEntity>,
}

impl UuidRepairPlan {
    fn stage_legacy_row(
        &mut self,
        table: &str,
        columns: &[(usize, &str)],
        entity: &UnifiedEntity,
        workspace: &mut super::memory_admission::QueryBufferReservation,
    ) -> Result<(), String> {
        let Some(row) = entity.data.as_row() else {
            return Ok(());
        };
        let mut replacement = None;
        for &(offset, name) in columns {
            let value = field(row, offset, name);
            let text = match value {
                Some(Value::Text(text)) => text,
                Some(Value::Uuid(_) | Value::Null) | None => continue,
                _ => {
                    return Err(format!(
                        "unexpected stored type in {table}.{name}, entity {}",
                        entity.id.raw()
                    ))
                }
            };
            let Ok(Value::Uuid(bytes)) = reddb_types::coerce::coerce(text, DataType::Uuid, None)
            else {
                return Err(format!(
                    "invalid UUID in {table}.{name}, entity {}",
                    entity.id.raw()
                ));
            };
            // Publication holds both row images, WAL encoding and rollback
            // state until the whole table is durable. Charge before cloning.
            let row_bytes = if replacement.is_none() {
                crate::storage::unified::memory_size::entity_bytes(entity).saturating_mul(8)
            } else {
                0
            };
            if !workspace.try_grow(row_bytes.saturating_add(256)) {
                return Err(format!(
                    "UUID repair of '{table}' exceeds the available memory budget"
                ));
            }
            if let Some(previous) = self.legacy_keys.insert((offset, bytes), entity.id) {
                return Err(collision(table, name, bytes, previous, entity.id));
            }
            let new = replacement.get_or_insert_with(|| entity.clone());
            let EntityData::Row(new_row) = &mut new.data else {
                unreachable!()
            };
            if !new_row.columns.is_empty() {
                let position = row
                    .schema
                    .as_ref()
                    .and_then(|schema| schema.iter().position(|c| c == name))
                    .unwrap_or(offset);
                if new_row.columns.get(position) != value {
                    return Err(format!(
                        "ambiguous positional value in {table}.{name}, entity {}",
                        entity.id.raw()
                    ));
                }
                new_row.columns[position] = Value::Uuid(bytes);
            }
            if let Some(named) = &mut new_row.named {
                named.insert(name.to_string(), Value::Uuid(bytes));
            }
        }
        if let Some(replacement) = replacement {
            self.replacements.push(replacement);
        }
        Ok(())
    }
}

fn field<'r>(row: &'r crate::storage::RowData, offset: usize, name: &str) -> Option<&'r Value> {
    if row.named.is_none() && row.schema.is_none() {
        row.get(offset)
    } else {
        row.get_field(name)
    }
}

fn collision(
    table: &str,
    column: &str,
    bytes: [u8; 16],
    first: EntityId,
    second: EntityId,
) -> String {
    let (a, b) = (first.raw().min(second.raw()), first.raw().max(second.raw()));
    format!(
        "legacy UUID UNIQUE collision on {table}.{column}, canonical key {}, entities {a} and {b}",
        Value::Uuid(bytes).display_string()
    )
}

#[cfg(test)]
mod tests;
