//! Three-way merge over typed entity images. Presentation JSON never becomes
//! the storage representation of an automatically merged value.
use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::storage::unified::store::RowPublication;
use crate::storage::unified::{Metadata, MetadataValue};
use reddb_engine::storage::entity::compute_entity_field_bloom;
use reddb_engine::transaction::read::SnapshotContext;

#[derive(Clone)]
struct Image {
    entity: UnifiedEntity,
    metadata: HashMap<String, MetadataValue>,
}

impl PartialEq for Image {
    fn eq(&self, other: &Self) -> bool {
        semantic_kind(&self.entity.kind) == semantic_kind(&other.entity.kind)
            && self.entity.data == other.entity.data
            && self.entity.embeddings() == other.entity.embeddings()
            && self.entity.cross_refs() == other.entity.cross_refs()
            && self.metadata == other.metadata
    }
}

// A row's physical row_id is not user data and differs across versions.
fn semantic_kind(kind: &EntityKind) -> EntityKind {
    let mut kind = kind.clone();
    if let EntityKind::TableRow { row_id, .. } = &mut kind {
        *row_id = 0;
    }
    kind
}

fn choose<T: Clone + PartialEq>(base: &T, ours: &T, theirs: &T, path: &str) -> Result<T, String> {
    if ours == theirs || theirs == base {
        Ok(ours.clone())
    } else if ours == base {
        Ok(theirs.clone())
    } else {
        Err(path.into())
    }
}

fn merge_map<T: Clone + PartialEq>(
    base: &HashMap<String, T>,
    ours: &HashMap<String, T>,
    theirs: &HashMap<String, T>,
    path: &str,
) -> Result<HashMap<String, T>, String> {
    let keys: BTreeSet<_> = base
        .keys()
        .chain(ours.keys())
        .chain(theirs.keys())
        .collect();
    let mut merged = HashMap::new();
    for key in keys {
        let value = choose(
            &base.get(key),
            &ours.get(key),
            &theirs.get(key),
            &format!("{path}/{key}"),
        )?;
        if let Some(value) = value {
            merged.insert(key.clone(), value.clone());
        }
    }
    Ok(merged)
}

fn merge_values(
    base: &HashMap<String, Value>,
    ours: &HashMap<String, Value>,
    theirs: &HashMap<String, Value>,
    path: &str,
    depth: usize,
) -> Result<HashMap<String, Value>, String> {
    if depth > 64 {
        return Err(path.into());
    }
    let keys: BTreeSet<_> = base
        .keys()
        .chain(ours.keys())
        .chain(theirs.keys())
        .collect();
    let mut merged = HashMap::new();
    for key in keys {
        let path = format!("{path}/{key}");
        let (b, o, t) = (base.get(key), ours.get(key), theirs.get(key));
        let chosen = choose(&b, &o, &t, &path).map(|value| value.cloned());
        let value = match (chosen, b, o, t) {
            (Err(_), Some(Value::Json(b)), Some(Value::Json(o)), Some(Value::Json(t))) => {
                let decode = |bytes: &[u8]| {
                    reddb_types::document_body_codec::decode(bytes)
                        .map(|fields| fields.into_iter().collect::<HashMap<_, _>>())
                };
                let bytes =
                    if b.starts_with(b"RDOC") && o.starts_with(b"RDOC") && t.starts_with(b"RDOC") {
                        let fields = merge_values(
                            &decode(b).map_err(|_| path.clone())?,
                            &decode(o).map_err(|_| path.clone())?,
                            &decode(t).map_err(|_| path.clone())?,
                            &path,
                            depth + 1,
                        )?;
                        let mut fields: Vec<_> = fields
                            .iter()
                            .map(|(key, value)| (key.as_str(), value))
                            .collect();
                        fields.sort_by_key(|(key, _)| *key);
                        let mut bytes = Vec::new();
                        reddb_types::document_body_codec::encode(&fields, &mut bytes)
                            .map_err(|_| path.clone())?;
                        bytes
                    } else {
                        let decode = |bytes: &[u8]| {
                            crate::json::from_slice::<JsonValue>(bytes).map_err(|_| path.clone())
                        };
                        let merged = crate::application::merge_json::three_way_merge(
                            &decode(b)?,
                            &decode(o)?,
                            &decode(t)?,
                        );
                        if !merged.is_clean() {
                            return Err(path);
                        }
                        crate::json::to_vec(&merged.merged).map_err(|_| path.clone())?
                    };
                Some(Value::Json(bytes))
            }
            (chosen, _, _, _) => chosen?,
        };
        if let Some(value) = value {
            merged.insert(key.clone(), value);
        }
    }
    Ok(merged)
}

fn merge_image(
    base: &Image,
    ours: &Image,
    theirs: &Image,
    derived: &HashSet<String>,
) -> Result<Image, String> {
    let mut merged = ours.clone();
    merged.entity.kind = choose(
        &semantic_kind(&base.entity.kind),
        &semantic_kind(&ours.entity.kind),
        &semantic_kind(&theirs.entity.kind),
        "/kind",
    )?;
    if let (
        EntityKind::TableRow { row_id, .. },
        EntityKind::TableRow {
            row_id: previous, ..
        },
    ) = (&mut merged.entity.kind, &ours.entity.kind)
    {
        *row_id = *previous;
    }
    merged.metadata = merge_map(
        &base.metadata,
        &ours.metadata,
        &theirs.metadata,
        "/metadata",
    )?;
    *merged.entity.embeddings_mut() = choose(
        &base.entity.embeddings().to_vec(),
        &ours.entity.embeddings().to_vec(),
        &theirs.entity.embeddings().to_vec(),
        "/embeddings",
    )?;
    *merged.entity.cross_refs_mut() = choose(
        &base.entity.cross_refs().to_vec(),
        &ours.entity.cross_refs().to_vec(),
        &theirs.entity.cross_refs().to_vec(),
        "/cross_refs",
    )?;
    merged.entity.data = match (&base.entity.data, &ours.entity.data, &theirs.entity.data) {
        (EntityData::Node(b), EntityData::Node(o), EntityData::Node(t)) => {
            let mut value = o.clone();
            value.properties = merge_values(
                &b.properties,
                &o.properties,
                &t.properties,
                "/properties",
                0,
            )?;
            EntityData::Node(value)
        }
        (EntityData::Edge(b), EntityData::Edge(o), EntityData::Edge(t)) => {
            let mut value = o.clone();
            value.properties = merge_values(
                &b.properties,
                &o.properties,
                &t.properties,
                "/properties",
                0,
            )?;
            value.weight = choose(&b.weight, &o.weight, &t.weight, "/weight")?;
            EntityData::Edge(value)
        }
        (EntityData::Row(b), EntityData::Row(o), EntityData::Row(t))
            if b.named.is_some() && o.named.is_some() && t.named.is_some() =>
        {
            let mut value = o.clone();
            let fields = |row: &RowData| {
                row.iter_fields()
                    .filter(|(name, _)| !derived.contains(*name))
                    .map(|(name, value)| (name.to_string(), value.clone()))
                    .collect()
            };
            value.named = Some(Box::new(merge_values(
                &fields(b),
                &fields(o),
                &fields(t),
                "/row",
                0,
            )?));
            EntityData::Row(value)
        }
        (EntityData::Vector(b), EntityData::Vector(o), EntityData::Vector(t)) => {
            let mut value = o.clone();
            value.dense = choose(&b.dense, &o.dense, &t.dense, "/dense")?;
            value.sparse = choose(&b.sparse, &o.sparse, &t.sparse, "/sparse")?;
            value.content = choose(&b.content, &o.content, &t.content, "/content")?;
            EntityData::Vector(value)
        }
        (b, o, t) => choose(b, o, t, "/data")?,
    };
    Ok(merged)
}

struct Change {
    collection: String,
    before: Option<Image>,
    after: Option<Image>,
}

pub(super) struct Plan {
    changes: Vec<Change>,
    /// Rows of the same content that are another version where the head goes.
    /// Only a moving head has them.
    moved: Vec<Change>,
    pub conflicts: Vec<Conflict>,
}

impl Plan {
    /// Stores the changes on a branch. With `records`, the replicas get the
    /// same rows and removals.
    fn stage(
        self,
        runtime: &RedDBRuntime,
        publication: &mut RowPublication,
        epoch: u64,
        xid: Xid,
        mut records: Option<&mut Vec<ChangeRecord>>,
    ) -> RedDBResult<()> {
        assert!(self.conflicts.is_empty());
        let store = runtime.db().store();
        for change in self.changes {
            if let Some(before) = change.before {
                if let Some(records) = &mut records {
                    records.extend(removal(runtime, &change.collection, &before.entity)?);
                }
                // The plan was built while holding the publication fence, so
                // its preimage includes deletion stamps from every branch.
                let mut entity = before.entity;
                entity.set_branch_xmax(epoch, xid);
                publication.replacements.push((
                    change.collection.clone(),
                    entity,
                    Some(Metadata::with_fields(before.metadata)),
                ));
            }
            if let Some(after) = change.after {
                let (entity, metadata) = new_version(&store, after, epoch, xid);
                if let Some(records) = &mut records {
                    records.push(addition(runtime, &change.collection, &entity, &metadata)?);
                }
                publication
                    .inserts
                    .push((change.collection, entity, Some(metadata)));
            }
        }
        Ok(())
    }

    /// What replicas need when the head of `main` moves (B-576). They have only
    /// the versions of rows that `main` had, so each row that is another
    /// version now gets a new one, here and there. Without replicas the head
    /// moves alone and `main` reads the versions that the commit has.
    fn stage_moved_head(
        self,
        runtime: &RedDBRuntime,
        publication: &mut RowPublication,
        epoch: u64,
        xid: Xid,
    ) -> RedDBResult<Vec<ChangeRecord>> {
        assert!(self.conflicts.is_empty());
        let store = runtime.db().store();
        let mut records = Vec::new();
        for change in self.changes.into_iter().chain(self.moved) {
            if let Some(before) = change.before {
                records.extend(removal(runtime, &change.collection, &before.entity)?);
            }
            if let Some(after) = change.after {
                let mut replaced = after.entity.clone();
                replaced.set_branch_xmax(epoch, xid);
                publication.replacements.push((
                    change.collection.clone(),
                    replaced,
                    Some(Metadata::with_fields(after.metadata.clone())),
                ));
                let (entity, metadata) = new_version(&store, after, epoch, xid);
                records.push(addition(runtime, &change.collection, &entity, &metadata)?);
                publication
                    .inserts
                    .push((change.collection, entity, Some(metadata)));
            }
        }
        Ok(records)
    }

    /// Whether the replicas get this change. A server that never had one goes on
    /// without when the change is too large to be sent; any other refuses it.
    fn is_sent(&self, runtime: &RedDBRuntime, branch: &str) -> RedDBResult<bool> {
        if branch != vc::DEFAULT_BRANCH_REF || runtime.primary_replication().is_none() {
            return Ok(false);
        }
        let versions = |change: &Change| {
            usize::from(change.before.is_some()) + usize::from(change.after.is_some())
        };
        let changes = self.changes.iter().chain(&self.moved);
        runtime.change_of_main_fits(changes.map(versions).sum(), None)
    }
}

fn new_version(
    store: &UnifiedStore,
    image: Image,
    epoch: u64,
    xid: Xid,
) -> (UnifiedEntity, Metadata) {
    let mut entity = image.entity;
    let logical_id = entity.logical_id();
    entity.id = store.next_entity_id();
    entity.set_logical_id(logical_id);
    entity.xmin = xid;
    entity.xmax = 0;
    entity.set_branch_origin(epoch);
    entity.field_bloom = compute_entity_field_bloom(&entity.data);
    (entity, Metadata::with_fields(image.metadata))
}

/// The record that removes a version on the replicas.
fn removal(
    runtime: &RedDBRuntime,
    collection: &str,
    entity: &UnifiedEntity,
) -> RedDBResult<Vec<ChangeRecord>> {
    let fields = crate::application::ports::entity_row_fields_snapshot(entity);
    let old_key = runtime.published_old_key(collection, &fields)?;
    let old_keys = old_key.map(|key| (entity.id, key)).into_iter().collect();
    Ok(runtime.deletion_records(collection, &[entity.id], &old_keys))
}

/// The record that adds a version on the replicas.
fn addition(
    runtime: &RedDBRuntime,
    collection: &str,
    entity: &UnifiedEntity,
    metadata: &Metadata,
) -> RedDBResult<ChangeRecord> {
    let kind = match &entity.kind {
        EntityKind::QueueMessage { .. } => "queue_message",
        kind => kind.storage_type(),
    };
    let mut record = runtime.prebuilt_record(
        0,
        ChangeOperation::Insert,
        collection,
        entity,
        kind,
        Some(metadata),
        &[],
    )?;
    runtime.capture_publication(&mut record);
    Ok(record)
}

/// The three-way merge of `theirs` into the branch of the connection. Its head
/// is `ours` and has no changes after it, but its rows can be other versions
/// than those of the commit, and those are the ones to replace.
pub(super) fn plan(
    runtime: &RedDBRuntime,
    connection: u64,
    base: &str,
    ours: &str,
    theirs: &str,
    state: &str,
) -> RedDBResult<Plan> {
    let ours = runtime.vcs_commit_read_context(ours)?;
    let contexts = [
        runtime.vcs_commit_read_context(base)?,
        live_context(runtime, connection, &ours)?,
        runtime.vcs_commit_read_context(theirs)?,
    ];
    plan_contexts(runtime, contexts, state, true)
}

/// What the branch of the connection shows now.
fn live_context(
    runtime: &RedDBRuntime,
    connection: u64,
    commit: &SnapshotContext,
) -> RedDBResult<SnapshotContext> {
    let mut live = commit.clone();
    live.snapshot = runtime.snapshot_manager().fresh_read_snapshot();
    live.branch = Some(Arc::new(branches::live_view(
        runtime,
        connection,
        &live.snapshot,
    )?));
    Ok(live)
}

pub(super) fn read_conflicts(runtime: &RedDBRuntime, state: &str) -> RedDBResult<Vec<Conflict>> {
    let Some(row) = metadata_row(&runtime.db().store(), vc::MERGE_STATE, state)? else {
        return Ok(Vec::new());
    };
    let hash = |name| {
        row_text(&row, name)
            .ok_or_else(|| RedDBError::Internal(format!("merge state missing {name}")))
    };
    let contexts = [
        runtime.vcs_commit_read_context(&hash("base")?)?,
        runtime.vcs_commit_read_context(&hash("ours")?)?,
        runtime.vcs_commit_read_context(&hash("theirs")?)?,
    ];
    Ok(plan_contexts(runtime, contexts, state, false)?.conflicts)
}

/// What changes on the branch of the connection when its head goes to `target`.
pub(super) fn plan_head_change(
    runtime: &RedDBRuntime,
    connection: u64,
    target: &str,
) -> RedDBResult<Plan> {
    let target = runtime.vcs_commit_read_context(target)?;
    let live = live_context(runtime, connection, &target)?;
    plan_contexts(runtime, [live.clone(), live, target], "head-change", true)
}

/// Whether both read the same content, no matter which versions of the rows.
pub(super) fn same_content(
    runtime: &RedDBRuntime,
    collection: &str,
    contexts: [&SnapshotContext; 2],
) -> RedDBResult<bool> {
    let [left, right] = collection_images(runtime, collection, contexts)?;
    Ok(left == right)
}

/// The rows that each context sees, by their logical id.
fn collection_images<const N: usize>(
    runtime: &RedDBRuntime,
    collection: &str,
    contexts: [&SnapshotContext; N],
) -> RedDBResult<[HashMap<u64, Image>; N]> {
    let store = runtime.db().store();
    let mut images: [HashMap<u64, Image>; N] = std::array::from_fn(|_| HashMap::new());
    let Some(manager) = store.get_collection(collection) else {
        return Ok(images);
    };
    let mut visible = Vec::new();
    manager.try_for_each_entity(usize::MAX, |entity| {
        if contexts
            .iter()
            .any(|context| snapshot_sees_entity(context, entity))
        {
            visible.push(entity.clone());
        }
        true
    })?;
    for mut entity in visible {
        let metadata = store
            .try_get_metadata(collection, entity.id, usize::MAX)?
            .unwrap_or_default()
            .fields;
        // Normalize schema-backed and named row representations before
        // comparison, retaining the original native Value variants.
        if let EntityData::Row(row) = &mut entity.data {
            if row.named.is_some() || row.schema.is_some() {
                row.named = Some(Box::new(
                    row.iter_fields()
                        .map(|(name, value)| (name.into(), value.clone()))
                        .collect(),
                ));
                row.columns.clear();
                row.schema = None;
            }
        }
        for (context, images) in contexts.iter().zip(&mut images) {
            if snapshot_sees_entity(context, &entity)
                && images
                    .insert(
                        entity.logical_id().raw(),
                        Image {
                            entity: entity.clone(),
                            metadata: metadata.clone(),
                        },
                    )
                    .is_some()
            {
                return Err(RedDBError::Internal(
                    "vcs: multiple visible physical versions".into(),
                ));
            }
        }
    }
    if runtime
        .db()
        .collection_contract(collection)
        .is_some_and(|contract| {
            matches!(
                contract.declared_model,
                crate::catalog::CollectionModel::KV
                    | crate::catalog::CollectionModel::CONFIG
                    | crate::catalog::CollectionModel::VAULT
            )
        })
    {
        // Independently created keys have different physical/logical IDs.
        // They still address the same user key and must conflict together.
        let key = |image: &Image| {
            image.entity.data.as_row().and_then(|row| {
                Some((
                    row_text(row, "_vault_tenant").unwrap_or_default(),
                    row_text(row, "key")?,
                ))
            })
        };
        let mut identities = HashMap::new();
        for image in images.iter().flat_map(|images| images.values()) {
            if let Some(key) = key(image) {
                identities
                    .entry(key)
                    .and_modify(|id: &mut u64| *id = (*id).min(image.entity.logical_id().raw()))
                    .or_insert(image.entity.logical_id().raw());
            }
        }
        for images in &mut images {
            let mut keyed: HashMap<u64, Image> = HashMap::new();
            for (id, image) in std::mem::take(images) {
                let id = key(&image)
                    .and_then(|key| identities.get(&key).copied())
                    .unwrap_or(id);
                let rank = |image: &Image| {
                    (
                        image.entity.xmin,
                        image
                            .entity
                            .data
                            .as_row()
                            .and_then(|row| row_i64(row, "version"))
                            .unwrap_or(0),
                        image.entity.id,
                    )
                };
                if keyed
                    .get(&id)
                    .is_none_or(|previous| rank(&image) > rank(previous))
                {
                    keyed.insert(id, image);
                }
            }
            *images = keyed;
        }
    }
    Ok(images)
}

fn plan_contexts(
    runtime: &RedDBRuntime,
    contexts: [SnapshotContext; 3],
    state: &str,
    authorize_changes: bool,
) -> RedDBResult<Plan> {
    let _row_policies = runtime.row_policy_scope();
    let store = runtime.db().store();
    let moving_head = state == "head-change";
    let mut plan = Plan {
        changes: Vec::new(),
        moved: Vec::new(),
        conflicts: Vec::new(),
    };
    for collection in versioned_collections(&store)? {
        if store.get_collection(&collection).is_none() {
            continue;
        }
        let [base, ours, theirs] = collection_images(runtime, &collection, contexts.each_ref())?;
        let contract = runtime.db().collection_contract(&collection);
        let derived: HashSet<_> = contract
            .as_ref()
            .into_iter()
            .flat_map(|contract| &contract.declared_columns)
            .filter(|column| column.generated.is_some())
            .map(|column| column.name.clone())
            .collect();
        let changes_start = plan.changes.len();
        let conflicts_start = plan.conflicts.len();
        let ids: BTreeSet<_> = base
            .keys()
            .chain(ours.keys())
            .chain(theirs.keys())
            .copied()
            .collect();
        for id in ids {
            let b = base.get(&id).cloned();
            let o = ours.get(&id).cloned();
            let t = theirs.get(&id).cloned();
            if let (true, Some(o), Some(t)) = (moving_head, &o, &t) {
                if o.entity.id != t.entity.id && o == t {
                    plan.moved.push(Change {
                        collection: collection.clone(),
                        before: Some(o.clone()),
                        after: Some(t.clone()),
                    });
                    continue;
                }
            }
            let merged = choose(&b, &o, &t, "*").or_else(|path| match (&b, &o, &t) {
                (Some(b), Some(o), Some(t)) => merge_image(b, o, t, &derived).map(Some),
                _ => Err(path),
            });
            let conflict_id = format!("{state}:{collection}/{id}");
            let merged = if merged.is_err() {
                match metadata_row(&store, vc::CONFLICTS, &conflict_id)?
                    .as_ref()
                    .and_then(|row| row_text(row, "resolution"))
                    .as_deref()
                {
                    Some("ours") => Ok(o.clone()),
                    Some("theirs") => Ok(t.clone()),
                    Some("base") => Ok(b.clone()),
                    Some("delete") => Ok(None),
                    _ => merged,
                }
            } else {
                merged
            };
            match merged {
                Ok(after) if after != o => {
                    use reddb_rql::ast::PolicyAction;
                    let action = if !authorize_changes {
                        PolicyAction::Select
                    } else {
                        match (&o, &after) {
                            (None, _) => PolicyAction::Insert,
                            (_, None) => PolicyAction::Delete,
                            _ => PolicyAction::Update,
                        }
                    };
                    for image in o.iter().chain(after.iter()) {
                        ensure_vcs_entity_access(runtime, &collection, &image.entity, action)?;
                    }
                    plan.changes.push(Change {
                        collection: collection.clone(),
                        before: o,
                        after,
                    });
                }
                Ok(_) => {}
                Err(path) => {
                    for image in b.iter().chain(o.iter()).chain(t.iter()) {
                        ensure_vcs_entity_access(
                            runtime,
                            &collection,
                            &image.entity,
                            reddb_rql::ast::PolicyAction::Select,
                        )?;
                    }
                    let body = |image: &Option<Image>| {
                        image
                            .as_ref()
                            .map(|image| vcs_entity_body(runtime, &collection, &image.entity))
                            .unwrap_or(JsonValue::Null)
                    };
                    let (base_body, ours_body, theirs_body) = (body(&b), body(&o), body(&t));
                    let display = crate::application::merge_json::three_way_merge(
                        &base_body,
                        &ours_body,
                        &theirs_body,
                    );
                    let paths = if display.conflicts.is_empty() {
                        vec![path]
                    } else {
                        display
                            .conflicts
                            .into_iter()
                            .map(|conflict| {
                                if conflict.path.is_empty() {
                                    "*".into()
                                } else {
                                    conflict.path
                                }
                            })
                            .collect()
                    };
                    plan.conflicts.push(Conflict {
                        id: conflict_id,
                        collection: collection.clone(),
                        entity_id: id.to_string(),
                        base: base_body,
                        ours: ours_body,
                        theirs: theirs_body,
                        conflicting_paths: paths,
                        merge_state_id: state.into(),
                    });
                }
            }
        }
        if authorize_changes && plan.conflicts.len() == conflicts_start {
            validate_collection_result(
                runtime,
                &collection,
                &ours,
                &mut plan.changes[changes_start..],
                moving_head,
            )?;
        }
    }
    Ok(plan)
}

fn validate_collection_result(
    runtime: &RedDBRuntime,
    collection: &str,
    ours: &HashMap<u64, Image>,
    changes: &mut [Change],
    moving_head: bool,
) -> RedDBResult<()> {
    use reddb_engine::catalog::enforcement::CollectionContractEnforcer;
    let Some(mut contract) = runtime.db().collection_contract(collection) else {
        return Ok(());
    };
    let native_retirement = matches!(
        contract.declared_model,
        crate::catalog::CollectionModel::Queue
            | crate::catalog::CollectionModel::METRICS
            | crate::catalog::CollectionModel::TIME_SERIES
    );
    if contract.append_only
        && !moving_head
        && changes
            .iter()
            .any(|change| change.before.is_some() && (change.after.is_some() || !native_retirement))
    {
        return Err(RedDBError::InvalidOperation(format!(
            "collection '{collection}' is append-only"
        )));
    }
    // Restore authored timestamps; schema admission must not manufacture a new
    // update time merely because an existing version is merged or checked out.
    contract.timestamps_enabled = false;
    let enforcer = CollectionContractEnforcer::new(&contract);
    for change in changes.iter_mut() {
        let Some(after) = &mut change.after else {
            continue;
        };
        if let EntityData::Vector(vector) = &after.entity.data {
            enforcer.ensure_vector_dimension(vector.dense.len())?;
        }
        if let EntityData::Row(row) = &mut after.entity.data {
            let fields = row
                .iter_fields()
                .map(|(name, value)| (name.to_string(), value.clone()))
                .collect();
            let normalized: HashMap<_, _> = enforcer
                .normalize_update_at(fields, 0)?
                .into_iter()
                .collect();
            if moving_head && row.named.as_deref() != Some(&normalized) {
                return Err(RedDBError::InvalidOperation(format!(
                    "historical rows in '{collection}' require migration under the current contract; use a data merge"
                )));
            }
            row.named = Some(Box::new(normalized));
            row.schema = None;
            row.columns.clear();
        }
        // Recomputed derived values must also pass the caller's row policy.
        ensure_vcs_entity_access(
            runtime,
            collection,
            &after.entity,
            if change.before.is_some() {
                reddb_rql::ast::PolicyAction::Update
            } else {
                reddb_rql::ast::PolicyAction::Insert
            },
        )?;
    }
    let removed: HashSet<_> = changes
        .iter()
        .filter_map(|change| change.before.as_ref())
        .map(|image| image.entity.id)
        .collect();
    let final_images = ours
        .values()
        .filter(|image| !removed.contains(&image.entity.id))
        .chain(changes.iter().filter_map(|change| change.after.as_ref()));
    let final_images: Vec<_> = final_images.collect();
    if let Some(graph) = &contract.graph_contract {
        runtime.validate_graph_entities(
            collection,
            graph,
            &final_images
                .iter()
                .map(|image| &image.entity)
                .collect::<Vec<_>>(),
        )?;
    }
    let rows: Vec<Vec<(String, Value)>> = final_images
        .into_iter()
        .filter_map(|image| image.entity.data.as_row())
        .map(|row| {
            row.iter_fields()
                .map(|(name, value)| (name.to_string(), value.clone()))
                .collect()
        })
        .collect();
    enforcer.enforce_batch_uniqueness(&rows)?;
    for index in runtime.index_store_ref().unique_indexes(collection) {
        let mut keys = HashSet::new();
        for row in &rows {
            if let Some(key) = super::super::index_store::unique_index_key(&index.columns, row) {
                if !keys.insert(key) {
                    return Err(RedDBError::Query(format!(
                        "duplicate key violates unique index '{}' on collection '{collection}'",
                        index.name
                    )));
                }
            }
        }
    }
    Ok(())
}

pub(super) fn publish_commit(
    runtime: &RedDBRuntime,
    connection: u64,
    branch: &str,
    commit: &Commit,
    snapshot: &Snapshot,
    plan: Option<Plan>,
) -> RedDBResult<()> {
    let store = runtime.db().store();
    let view = branches::live_view(runtime, connection, snapshot)?;
    let mut publication = RowPublication::default();
    let mut for_replicas = None;
    if let Some(plan) = plan {
        let mut records = plan.is_sent(runtime, branch)?.then(Vec::new);
        plan.stage(
            runtime,
            &mut publication,
            view.writer_epoch,
            snapshot.xid,
            records.as_mut(),
        )?;
        for_replicas = runtime.change_of_main(records.unwrap_or_default())?;
    }
    branches::stage_metadata(
        &store,
        &mut publication,
        vc::COMMITS,
        "id",
        &commit.hash,
        commit_fields(commit, snapshot, &view),
    )?;
    branches::stage_head(&store, &mut publication, connection, branch, commit, None)?;
    if let Some((_, _, Some(state))) = load_workset_state(&store, connection)? {
        stage_end(&store, &mut publication, &state)?;
    }
    runtime.publish_change_of_main(publication, for_replicas)?;
    runtime.invalidate_result_cache();
    Ok(())
}

/// Moves a branch to `commit`: its view and its head in one WAL batch, and with
/// them what the replicas need when it is `main`. The caller holds the same
/// publication fence used by readers when capturing a branch view.
pub(super) fn publish_head(
    runtime: &RedDBRuntime,
    connection: u64,
    branch: &str,
    commit: &Commit,
    plan: Plan,
) -> RedDBResult<()> {
    let store = runtime.db().store();
    let mut view = branches::commit_view(&store, &commit.hash)?;
    // Later writes on the source cannot enter the adopted branch.
    view.writer_epoch = store.next_entity_id().raw();
    let mut publication = RowPublication::default();
    let mut for_replicas = None;
    let snapshot_manager = runtime.snapshot_manager();
    // Until the rows are stored, no reader's view has their transaction.
    let _snapshot;
    if plan.is_sent(runtime, branch)? {
        let snapshot = capture_commit_snapshot(&snapshot_manager);
        let mut rows = RowPublication::default();
        let records =
            plan.stage_moved_head(runtime, &mut rows, view.writer_epoch, snapshot.snapshot.xid)?;
        for_replicas = runtime.change_of_main(records)?;
        if for_replicas.is_some() {
            publication = rows;
        }
        _snapshot = snapshot;
    }
    branches::stage_head(
        &store,
        &mut publication,
        connection,
        branch,
        commit,
        Some(&view),
    )?;
    runtime.publish_change_of_main(publication, for_replicas)?;
    runtime.invalidate_result_cache();
    Ok(())
}

/// Remove a waiting merge and its conflicts.
pub(super) fn stage_end(
    store: &UnifiedStore,
    publication: &mut RowPublication,
    state: &str,
) -> RedDBResult<()> {
    for collection in [vc::CONFLICTS, vc::MERGE_STATE] {
        if let Some(manager) = store.get_collection(collection) {
            manager.try_for_each_entity(usize::MAX, |entity| {
                if entity.data.as_row().is_some_and(|row| {
                    row_text(
                        row,
                        if collection == vc::CONFLICTS {
                            "merge_state_id"
                        } else {
                            "id"
                        },
                    )
                    .as_deref()
                        == Some(state)
                }) {
                    publication.deletes.push((collection.into(), entity.id));
                }
                true
            })?;
        }
    }
    Ok(())
}

pub(super) fn metadata_row(
    store: &UnifiedStore,
    collection: &str,
    id: &str,
) -> RedDBResult<Option<RowData>> {
    let mut result = None;
    if let Some(manager) = store.get_collection(collection) {
        manager.try_for_each_entity(usize::MAX, |entity| {
            if let Some(row) = entity
                .data
                .as_row()
                .filter(|row| row_text(row, "id").as_deref() == Some(id))
            {
                result = Some(row.clone());
                return false;
            }
            true
        })?;
    }
    Ok(result)
}

pub(super) fn finish_pending(
    runtime: &RedDBRuntime,
    input: CreateCommitInput,
    state: &str,
) -> RedDBResult<Commit> {
    let store = runtime.db().store();
    let row = metadata_row(&store, vc::MERGE_STATE, state)?
        .ok_or_else(|| RedDBError::Internal("missing pending merge state".into()))?;
    let field = |name: &str| {
        row_text(&row, name).ok_or_else(|| RedDBError::Internal(format!("missing merge {name}")))
    };
    let (branch, base, ours, theirs) = (
        field("branch")?,
        field("base")?,
        field("ours")?,
        field("theirs")?,
    );
    if load_ref(&store, &branch)?
        .map(|reference| reference.target)
        .as_deref()
        != Some(&ours)
    {
        return Err(RedDBError::InvalidOperation(
            "branch HEAD changed during pending merge".into(),
        ));
    }
    branches::ensure_clean(runtime, input.connection_id, &ours)?;
    let plan = plan(runtime, input.connection_id, &base, &ours, &theirs, state)?;
    if !plan.conflicts.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "resolve all pending merge conflicts before committing".into(),
        ));
    }
    let snapshot_manager = runtime.snapshot_manager();
    let mut snapshot = capture_commit_snapshot(&snapshot_manager);
    let parents = vec![ours, theirs];
    let mut parent_height = 0;
    for parent in &parents {
        let commit = load_commit(&store, parent)?
            .ok_or_else(|| RedDBError::Internal("vcs: missing merge parent".into()))?;
        parent_height = parent_height.max(commit.height);
    }
    let timestamp_ms = now_ms();
    let commit = Commit {
        hash: compute_commit_hash(
            snapshot.xid,
            &parents,
            &input.author,
            &input.message,
            timestamp_ms,
        ),
        root_xid: snapshot.xid,
        height: parent_height + 1,
        parents,
        committer: input.committer.unwrap_or_else(|| input.author.clone()),
        author: input.author,
        message: input.message,
        timestamp_ms,
        signature: None,
    };
    let result = publish_commit(
        runtime,
        input.connection_id,
        &branch,
        &commit,
        &snapshot,
        Some(plan),
    );
    result?;
    snapshot.retained = true;
    Ok(commit)
}

pub(super) fn apply_delta(
    runtime: &RedDBRuntime,
    connection: u64,
    base: &str,
    source: &str,
    author: Author,
    message: String,
) -> RedDBResult<Commit> {
    branches::ensure_entity_history_supported(runtime)?;
    let store = runtime.db().store();
    let (branch, workset_head) =
        load_workset(&store, connection)?.unwrap_or_else(|| (vc::DEFAULT_BRANCH_REF.into(), None));
    if !branch.starts_with(vc::BRANCH_REF_PREFIX) {
        return Err(RedDBError::InvalidOperation(
            "cannot apply history to a detached or tag checkout".into(),
        ));
    }
    let head = load_ref(&store, &branch)?
        .map(|reference| reference.target)
        .or(workset_head)
        .filter(|hash| !hash.is_empty())
        .ok_or_else(|| {
            RedDBError::InvalidOperation("cannot apply history to an empty HEAD".into())
        })?;
    branches::ensure_clean(runtime, connection, &head)?;
    let plan = plan(runtime, connection, base, &head, source, "delta")?;
    if !plan.conflicts.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "history change conflicts with HEAD; data and HEAD are unchanged".into(),
        ));
    }
    let snapshot_manager = runtime.snapshot_manager();
    let mut snapshot = capture_commit_snapshot(&snapshot_manager);
    let parents = vec![head.clone()];
    let timestamp_ms = now_ms();
    let commit = Commit {
        hash: compute_commit_hash(snapshot.xid, &parents, &author, &message, timestamp_ms),
        root_xid: snapshot.xid,
        height: load_commit(&store, &head)?.expect("resolved head").height + 1,
        parents,
        author: author.clone(),
        committer: author,
        message,
        timestamp_ms,
        signature: None,
    };
    let result = publish_commit(runtime, connection, &branch, &commit, &snapshot, Some(plan));
    result?;
    snapshot.retained = true;
    Ok(commit)
}
