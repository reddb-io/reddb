//! Tree management over graph collections.

use crate::application::entity::json_to_metadata_value;
use crate::application::ports::RuntimeEntityPort;
use crate::storage::unified::{Metadata, MetadataValue};
use reddb_rql::ast::{
    CreateTreeQuery, DropTreeQuery, PolicyAction, TreeCommand, TreeNodeSpec, TreePosition,
};

use super::tree_writer::{step, TreeWriter};
use super::*;

const TREE_CHILD_EDGE_LABEL: &str = "TREE_CHILD";
const TREE_METADATA_PREFIX: &str = "red.tree.";
const TREE_METADATA_NAME: &str = "red.tree.name";
const TREE_METADATA_MAX_CHILDREN: &str = "red.tree.max_children";
const TREE_METADATA_CHILD_INDEX: &str = "red.tree.child_index";
const TREE_OWNERSHIP_OWNED: &str = "owned";
const TREE_AUTO_FIX_CONSERVATIVE: &str = "conservative";

#[derive(Debug, Clone)]
struct TreeIssue {
    code: &'static str,
    message: String,
    entity_id: Option<EntityId>,
}

#[derive(Debug, Clone)]
struct TreeNodeState {
    metadata: Metadata,
    max_children_override: Option<usize>,
}

#[derive(Debug, Clone)]
struct TreeChildLink {
    edge_id: EntityId,
    parent_id: EntityId,
    child_id: EntityId,
    child_index: usize,
    /// The index in the stored edge. Deleted siblings can leave gaps in it.
    stored_index: usize,
}

#[derive(Debug, Clone)]
struct TreeState {
    nodes: BTreeMap<EntityId, TreeNodeState>,
    structural_edges: BTreeMap<EntityId, TreeChildLink>,
    children_by_parent: BTreeMap<EntityId, Vec<TreeChildLink>>,
    parent_by_child: BTreeMap<EntityId, TreeChildLink>,
}

#[derive(Debug, Clone)]
struct TreeValidation {
    issues: Vec<TreeIssue>,
    depths: BTreeMap<EntityId, usize>,
}

/// What one command changes in the edges of a tree, besides the rows that it
/// removes.
#[derive(Debug, Default)]
struct TreeEdgeChanges {
    /// Edges that a new one takes the place of.
    replaced: Vec<EntityId>,
    edges: Vec<crate::application::CreateEdgeInput>,
    /// Edges that get another place below the same parent.
    places: Vec<(EntityId, usize)>,
}

#[derive(Debug, Clone)]
struct TreeRebalancePlanRow {
    node_id: EntityId,
    old_parent_id: EntityId,
    new_parent_id: EntityId,
    old_index: usize,
    new_index: usize,
    old_depth: usize,
    new_depth: usize,
    changed: bool,
}

impl RedDBRuntime {
    pub fn execute_create_tree(
        &self,
        raw_query: &str,
        query: &CreateTreeQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let _write = self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if query.default_max_children == 0 {
            return Err(RedDBError::Query(
                "tree default max children must be positive".to_string(),
            ));
        }

        let created = self.change_tree(&query.collection, &query.name, |_| {
            // Only when its turn has come: another client may just have made it.
            if self.find_tree(&query.collection, &query.name)?.is_some() {
                return Ok(None);
            }
            self.free_tree_name(&query.collection, &query.name)?;
            let root = self.create_node_unchecked(self.build_tree_create_node_input(
                &query.collection,
                &query.name,
                &query.root,
                false,
            )?)?;
            step();
            self.ensure_tree_root_metadata(
                &query.collection,
                root.id,
                &query.name,
                query.root.max_children,
            )?;
            step();
            let now = current_tree_unix_ms();
            let definition = crate::physical::PhysicalTreeDefinition {
                collection: query.collection.clone(),
                name: query.name.clone(),
                root_id: root.id.raw(),
                default_max_children: query.default_max_children,
                ordered_children: true,
                ownership: TREE_OWNERSHIP_OWNED.to_string(),
                auto_fix_mode: TREE_AUTO_FIX_CONSERVATIVE.to_string(),
                created_at_unix_ms: now,
                updated_at_unix_ms: now,
            };
            // Before the root is in the log: a definition without its root is
            // no tree, but a root without a definition would stay for good.
            let db = self.inner.db.snapshot();
            db.save_tree_definition(definition)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            step();
            db.persist_metadata()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            step();
            Ok(Some(root.id))
        })?;
        let Some(root_id) = created else {
            let exists = format!("tree '{}.{}' already exists", query.collection, query.name);
            if query.if_not_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &exists,
                    "create",
                ));
            }
            return Err(RedDBError::Query(exists));
        };
        self.note_table_write(&query.collection);
        // Issue #120 — surface the tree name in the schema-vocabulary,
        // scoped to its parent collection. Trees behave like an
        // index in the lookup model.
        self.schema_vocabulary_apply(crate::runtime::schema_vocabulary::DdlEvent::CreateIndex {
            collection: query.collection.clone(),
            index: query.name.clone(),
            columns: Vec::new(),
        });

        Ok(RuntimeQueryResult::ok_records(
            raw_query.to_string(),
            vec![
                "collection".to_string(),
                "tree_name".to_string(),
                "root_id".to_string(),
                "default_max_children".to_string(),
            ],
            vec![vec![
                (
                    "collection".to_string(),
                    Value::text(query.collection.clone()),
                ),
                ("tree_name".to_string(), Value::text(query.name.clone())),
                ("root_id".to_string(), Value::UnsignedInteger(root_id.raw())),
                (
                    "default_max_children".to_string(),
                    Value::UnsignedInteger(query.default_max_children as u64),
                ),
            ]],
            "create",
        ))
    }

    pub fn execute_drop_tree(
        &self,
        raw_query: &str,
        query: &DropTreeQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let _write = self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        let dropped = self.change_tree(&query.collection, &query.name, |writer| {
            let Some((definition, state)) = self.find_tree(&query.collection, &query.name)? else {
                return Ok(None);
            };
            let node_ids: BTreeSet<EntityId> = state.nodes.keys().copied().collect();
            let edge_ids = self.graph_edges_touching_nodes(&definition.collection, &node_ids)?;
            self.store_tree_changes(
                writer,
                edge_ids.into_iter().chain(node_ids),
                TreeEdgeChanges::default(),
            )?;
            Ok(Some(definition))
        })?;
        let Some(definition) = dropped else {
            if query.if_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("tree '{}.{}' does not exist", query.collection, query.name),
                    "drop",
                ));
            }
            return Err(RedDBError::NotFound(format!(
                "tree '{}.{}' not found",
                query.collection, query.name
            )));
        };

        // A ROLLBACK brings the nodes back, and the tree needs its definition
        // then. Without its nodes, the definition is not a tree.
        if self.current_xid().is_none() {
            self.remove_tree_definition(&definition)?;
        }
        self.note_table_write(&query.collection);
        // Issue #120 — invalidate the schema-vocabulary tree entry.
        self.schema_vocabulary_apply(crate::runtime::schema_vocabulary::DdlEvent::DropIndex {
            collection: query.collection.clone(),
            index: query.name.clone(),
        });

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("tree '{}.{}' dropped", query.collection, query.name),
            "drop",
        ))
    }

    pub fn execute_tree_command(
        &self,
        raw_query: &str,
        command: &TreeCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        let _write = self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        let (TreeCommand::Insert { collection, .. }
        | TreeCommand::Move { collection, .. }
        | TreeCommand::Delete { collection, .. }
        | TreeCommand::Validate { collection, .. }
        | TreeCommand::Rebalance { collection, .. }) = command;
        let _row_policies = self.prepare_entity_policies(
            collection,
            &[
                PolicyAction::Select,
                PolicyAction::Insert,
                PolicyAction::Update,
                PolicyAction::Delete,
            ],
        )?;
        match command {
            TreeCommand::Insert {
                collection,
                tree_name,
                parent_id,
                node,
                position,
            } => self.execute_tree_insert(
                raw_query,
                collection,
                tree_name,
                EntityId::new(*parent_id),
                node,
                *position,
            ),
            TreeCommand::Move {
                collection,
                tree_name,
                node_id,
                parent_id,
                position,
            } => self.execute_tree_move(
                raw_query,
                collection,
                tree_name,
                EntityId::new(*node_id),
                EntityId::new(*parent_id),
                *position,
            ),
            TreeCommand::Delete {
                collection,
                tree_name,
                node_id,
            } => {
                self.execute_tree_delete(raw_query, collection, tree_name, EntityId::new(*node_id))
            }
            TreeCommand::Validate {
                collection,
                tree_name,
            } => self.execute_tree_validate(raw_query, collection, tree_name),
            TreeCommand::Rebalance {
                collection,
                tree_name,
                dry_run,
            } => self.execute_tree_rebalance(raw_query, collection, tree_name, *dry_run),
        }
    }

    fn execute_tree_insert(
        &self,
        raw_query: &str,
        collection: &str,
        tree_name: &str,
        parent_id: EntityId,
        node: &TreeNodeSpec,
        position: TreePosition,
    ) -> RedDBResult<RuntimeQueryResult> {
        let (definition, node_id, shown_index) =
            self.change_tree(collection, tree_name, |writer| {
                let (definition, state) = self.require_tree(collection, tree_name)?;
                let validation = self.ensure_tree_operable(&definition, &state)?;
                self.require_tree_parent(&definition, &state, &validation, parent_id)?;

                let mut children = child_id_list(&state.children_by_parent, parent_id);
                let (insert_index, shown_index) =
                    self.resolve_shown_tree_position(collection, &children, position)?;
                let parent_limit = effective_max_children(&definition, &state, parent_id)?;
                if children.len() >= parent_limit {
                    return Err(RedDBError::Query(format!(
                        "parent node '{}' is at capacity ({}) in tree '{}.{}'",
                        parent_id.raw(),
                        parent_limit,
                        collection,
                        tree_name
                    )));
                }

                let node = self.build_tree_create_node_input(collection, tree_name, node, true)?;
                // Refuse the edge before the node is stored.
                let mut edge = self.build_tree_structural_edge_input(
                    collection,
                    tree_name,
                    parent_id,
                    EntityId::new(0),
                    insert_index,
                );
                self.check_edge_insert(&mut edge)?;
                let created = self.create_node_unchecked(node)?;
                step();
                edge.to = created.id;
                children.insert(insert_index, created.id);
                let mut changes = TreeEdgeChanges {
                    edges: vec![edge],
                    ..TreeEdgeChanges::default()
                };
                self.place_tree_children(writer, parent_id, &children, &state, &mut changes)?;
                self.store_tree_changes(writer, [], changes)?;
                Ok((definition, created.id, shown_index))
            })?;
        self.note_tree_change(&definition);

        Ok(RuntimeQueryResult::ok_records(
            raw_query.to_string(),
            vec![
                "collection".to_string(),
                "tree_name".to_string(),
                "node_id".to_string(),
                "parent_id".to_string(),
                "child_index".to_string(),
            ],
            vec![vec![
                (
                    "collection".to_string(),
                    Value::text(collection.to_string()),
                ),
                ("tree_name".to_string(), Value::text(tree_name.to_string())),
                ("node_id".to_string(), Value::UnsignedInteger(node_id.raw())),
                (
                    "parent_id".to_string(),
                    Value::UnsignedInteger(parent_id.raw()),
                ),
                (
                    "child_index".to_string(),
                    Value::UnsignedInteger(shown_index as u64),
                ),
            ]],
            "insert",
        ))
    }

    fn execute_tree_move(
        &self,
        raw_query: &str,
        collection: &str,
        tree_name: &str,
        node_id: EntityId,
        new_parent_id: EntityId,
        position: TreePosition,
    ) -> RedDBResult<RuntimeQueryResult> {
        let (definition, old_parent, shown_index) =
            self.change_tree(collection, tree_name, |writer| {
                let (definition, state) = self.require_tree(collection, tree_name)?;
                let validation = self.ensure_tree_operable(&definition, &state)?;

                if node_id.raw() == definition.root_id {
                    return Err(RedDBError::Query("cannot move the tree root".to_string()));
                }
                self.require_tree_subtree(&definition, &state, PolicyAction::Update, node_id)?;
                if node_id == new_parent_id {
                    return Err(RedDBError::Query(
                        "node cannot be moved under itself".to_string(),
                    ));
                }
                if subtree_ids(&state, node_id).contains(&new_parent_id) {
                    return Err(RedDBError::Query(
                        "node cannot be moved under one of its descendants".to_string(),
                    ));
                }
                self.require_tree_parent(&definition, &state, &validation, new_parent_id)?;

                // None for a node that a crash of an older version cut off.
                let old_parent = state
                    .parent_by_child
                    .get(&node_id)
                    .map(|link| link.parent_id);
                let mut new_children = child_id_list(&state.children_by_parent, new_parent_id);
                new_children.retain(|child| *child != node_id);
                let (insert_index, shown_index) =
                    self.resolve_shown_tree_position(collection, &new_children, position)?;
                let new_parent_limit = effective_max_children(&definition, &state, new_parent_id)?;
                if old_parent != Some(new_parent_id) && new_children.len() >= new_parent_limit {
                    return Err(RedDBError::Query(format!(
                        "parent node '{}' is at capacity ({}) in tree '{}.{}'",
                        new_parent_id.raw(),
                        new_parent_limit,
                        collection,
                        tree_name
                    )));
                }
                new_children.insert(insert_index, node_id);

                let mut changes = TreeEdgeChanges::default();
                match old_parent {
                    Some(old_parent) if old_parent != new_parent_id => {
                        let mut children = child_id_list(&state.children_by_parent, old_parent);
                        children.retain(|child| *child != node_id);
                        self.place_tree_children(
                            writer,
                            old_parent,
                            &children,
                            &state,
                            &mut changes,
                        )?;
                    }
                    Some(_) => {}
                    None => {
                        let mut edge = self.build_tree_structural_edge_input(
                            collection,
                            tree_name,
                            new_parent_id,
                            node_id,
                            insert_index,
                        );
                        self.check_edge_insert(&mut edge)?;
                        changes.edges.push(edge);
                    }
                }
                self.place_tree_children(
                    writer,
                    new_parent_id,
                    &new_children,
                    &state,
                    &mut changes,
                )?;
                self.store_tree_changes(writer, [], changes)?;
                Ok((definition, old_parent, shown_index))
            })?;
        self.note_tree_change(&definition);

        Ok(RuntimeQueryResult::ok_records(
            raw_query.to_string(),
            vec![
                "collection".to_string(),
                "tree_name".to_string(),
                "node_id".to_string(),
                "old_parent_id".to_string(),
                "new_parent_id".to_string(),
                "child_index".to_string(),
            ],
            vec![vec![
                (
                    "collection".to_string(),
                    Value::text(collection.to_string()),
                ),
                ("tree_name".to_string(), Value::text(tree_name.to_string())),
                ("node_id".to_string(), Value::UnsignedInteger(node_id.raw())),
                (
                    "old_parent_id".to_string(),
                    old_parent.map_or(Value::Null, |id| Value::UnsignedInteger(id.raw())),
                ),
                (
                    "new_parent_id".to_string(),
                    Value::UnsignedInteger(new_parent_id.raw()),
                ),
                (
                    "child_index".to_string(),
                    Value::UnsignedInteger(shown_index as u64),
                ),
            ]],
            "update",
        ))
    }

    fn execute_tree_delete(
        &self,
        raw_query: &str,
        collection: &str,
        tree_name: &str,
        node_id: EntityId,
    ) -> RedDBResult<RuntimeQueryResult> {
        let deleted = self.change_tree(collection, tree_name, |writer| {
            let (definition, state) = self.require_tree(collection, tree_name)?;
            self.ensure_tree_operable(&definition, &state)?;

            let subtree =
                self.require_tree_subtree(&definition, &state, PolicyAction::Delete, node_id)?;
            let edge_ids = self.graph_edges_touching_nodes(collection, &subtree)?;
            let others = edge_ids
                .iter()
                .filter(|edge_id| !state.structural_edges.contains_key(*edge_id));
            if !self.tree_rows_allowed(collection, PolicyAction::Delete, others)? {
                return Err(tree_node_refused(&definition, node_id));
            }
            if node_id.raw() == definition.root_id {
                return Ok(None);
            }

            let mut changes = TreeEdgeChanges::default();
            // A node that a crash of an older version cut off has no parent.
            if let Some(link) = state.parent_by_child.get(&node_id) {
                let mut children = child_id_list(&state.children_by_parent, link.parent_id);
                children.retain(|child| *child != node_id);
                self.place_tree_children(writer, link.parent_id, &children, &state, &mut changes)?;
            }
            let nodes = subtree.len();
            self.store_tree_changes(writer, edge_ids.into_iter().chain(subtree), changes)?;
            Ok(Some((definition, nodes)))
        })?;
        let Some((definition, nodes)) = deleted else {
            return self.execute_drop_tree(
                raw_query,
                &DropTreeQuery {
                    collection: collection.to_string(),
                    name: tree_name.to_string(),
                    if_exists: false,
                },
            );
        };
        self.note_tree_change(&definition);

        Ok(RuntimeQueryResult::ok_records(
            raw_query.to_string(),
            vec![
                "collection".to_string(),
                "tree_name".to_string(),
                "deleted_root_id".to_string(),
                "deleted_node_count".to_string(),
            ],
            vec![vec![
                (
                    "collection".to_string(),
                    Value::text(collection.to_string()),
                ),
                ("tree_name".to_string(), Value::text(tree_name.to_string())),
                (
                    "deleted_root_id".to_string(),
                    Value::UnsignedInteger(node_id.raw()),
                ),
                (
                    "deleted_node_count".to_string(),
                    Value::UnsignedInteger(nodes as u64),
                ),
            ]],
            "delete",
        ))
    }

    fn execute_tree_validate(
        &self,
        raw_query: &str,
        collection: &str,
        tree_name: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        let (definition, state) = self.require_tree(collection, tree_name)?;
        let mut validation = self.validate_tree_state(&definition, &state);
        self.hide_tree_issues(&definition, &state, &mut validation.issues)?;

        if validation.issues.is_empty() {
            return Ok(RuntimeQueryResult::ok_records(
                raw_query.to_string(),
                vec![
                    "ok".to_string(),
                    "code".to_string(),
                    "message".to_string(),
                    "entity_id".to_string(),
                ],
                vec![vec![
                    ("ok".to_string(), Value::Boolean(true)),
                    ("code".to_string(), Value::text("ok".to_string())),
                    (
                        "message".to_string(),
                        Value::text("tree is valid".to_string()),
                    ),
                    ("entity_id".to_string(), Value::Null),
                ]],
                "select",
            ));
        }

        let rows = validation
            .issues
            .iter()
            .map(|issue| {
                vec![
                    ("ok".to_string(), Value::Boolean(false)),
                    ("code".to_string(), Value::text(issue.code.to_string())),
                    ("message".to_string(), Value::text(issue.message.clone())),
                    (
                        "entity_id".to_string(),
                        issue
                            .entity_id
                            .map(|entity_id| Value::UnsignedInteger(entity_id.raw()))
                            .unwrap_or(Value::Null),
                    ),
                ]
            })
            .collect();
        Ok(RuntimeQueryResult::ok_records(
            raw_query.to_string(),
            vec![
                "ok".to_string(),
                "code".to_string(),
                "message".to_string(),
                "entity_id".to_string(),
            ],
            rows,
            "select",
        ))
    }

    fn execute_tree_rebalance(
        &self,
        raw_query: &str,
        collection: &str,
        tree_name: &str,
        dry_run: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        let plan = || {
            let (definition, state) = self.require_tree(collection, tree_name)?;
            self.ensure_tree_operable(&definition, &state)?;
            let plan = self.plan_tree_rebalance(&definition, &state)?;
            Ok::<_, RedDBError>((definition, state, plan))
        };
        let (definition, mut plan) = if dry_run {
            let (definition, _, plan) = plan()?;
            (definition, plan)
        } else {
            let (definition, plan) = self.change_tree(collection, tree_name, |writer| {
                let (definition, state, plan) = plan()?;
                let moved = plan
                    .iter()
                    .filter(|row| row.changed)
                    .map(|row| &row.node_id);
                if !self.tree_rows_allowed(collection, PolicyAction::Update, moved)? {
                    return Err(RedDBError::Query(format!(
                        "tree '{collection}.{tree_name}' has nodes that you may not move"
                    )));
                }
                let mut changes = TreeEdgeChanges::default();
                for row in &plan {
                    self.place_tree_child(
                        writer,
                        row.new_parent_id,
                        row.node_id,
                        row.new_index,
                        &state,
                        &mut changes,
                    )?;
                }
                self.store_tree_changes(writer, [], changes)?;
                Ok((definition, plan))
            })?;
            self.note_tree_change(&definition);
            (definition, plan)
        };

        if self.tree_caller_is_limited(collection) {
            let root_id = EntityId::new(definition.root_id);
            let mut visible = Vec::with_capacity(plan.len());
            for row in plan {
                let ids = [row.node_id, row.old_parent_id, row.new_parent_id];
                let ids = ids.iter().filter(|id| **id != root_id);
                if self.tree_rows_allowed(collection, PolicyAction::Select, ids)? {
                    visible.push(row);
                }
            }
            count_shown_siblings(&mut visible);
            plan = visible;
        }

        let rows = plan
            .iter()
            .map(|row| {
                vec![
                    (
                        "node_id".to_string(),
                        Value::UnsignedInteger(row.node_id.raw()),
                    ),
                    (
                        "old_parent_id".to_string(),
                        Value::UnsignedInteger(row.old_parent_id.raw()),
                    ),
                    (
                        "new_parent_id".to_string(),
                        Value::UnsignedInteger(row.new_parent_id.raw()),
                    ),
                    (
                        "old_index".to_string(),
                        Value::UnsignedInteger(row.old_index as u64),
                    ),
                    (
                        "new_index".to_string(),
                        Value::UnsignedInteger(row.new_index as u64),
                    ),
                    (
                        "old_depth".to_string(),
                        Value::UnsignedInteger(row.old_depth as u64),
                    ),
                    (
                        "new_depth".to_string(),
                        Value::UnsignedInteger(row.new_depth as u64),
                    ),
                    ("changed".to_string(), Value::Boolean(row.changed)),
                ]
            })
            .collect();

        Ok(RuntimeQueryResult::ok_records(
            raw_query.to_string(),
            vec![
                "node_id".to_string(),
                "old_parent_id".to_string(),
                "new_parent_id".to_string(),
                "old_index".to_string(),
                "new_index".to_string(),
                "old_depth".to_string(),
                "new_depth".to_string(),
                "changed".to_string(),
            ],
            rows,
            "select",
        ))
    }

    fn build_tree_create_node_input(
        &self,
        collection: &str,
        tree_name: &str,
        node: &TreeNodeSpec,
        allow_max_children: bool,
    ) -> RedDBResult<crate::application::CreateNodeInput> {
        if allow_max_children && node.max_children == Some(0) {
            return Err(RedDBError::Query(
                "node max children must be positive".to_string(),
            ));
        }
        self.ensure_tree_spec_is_user_safe(node)?;
        let mut metadata = build_tree_node_metadata(tree_name, &node.metadata)?;
        if allow_max_children {
            if let Some(max_children) = node.max_children {
                metadata.push((
                    TREE_METADATA_MAX_CHILDREN.to_string(),
                    MetadataValue::Int(max_children as i64),
                ));
            }
        }
        Ok(crate::application::CreateNodeInput {
            collection: collection.to_string(),
            label: node.label.clone(),
            node_type: node.node_type.clone(),
            properties: node.properties.clone(),
            metadata,
            embeddings: Vec::new(),
            table_links: Vec::new(),
            node_links: Vec::new(),
        })
    }

    fn build_tree_structural_edge_input(
        &self,
        collection: &str,
        tree_name: &str,
        parent_id: EntityId,
        child_id: EntityId,
        child_index: usize,
    ) -> crate::application::CreateEdgeInput {
        crate::application::CreateEdgeInput {
            collection: collection.to_string(),
            label: TREE_CHILD_EDGE_LABEL.to_string(),
            from: parent_id,
            to: child_id,
            weight: Some(1.0),
            properties: Vec::new(),
            metadata: vec![
                (
                    TREE_METADATA_NAME.to_string(),
                    MetadataValue::String(tree_name.to_string()),
                ),
                (
                    TREE_METADATA_CHILD_INDEX.to_string(),
                    MetadataValue::Int(child_index as i64),
                ),
            ],
        }
    }

    fn ensure_tree_spec_is_user_safe(&self, node: &TreeNodeSpec) -> RedDBResult<()> {
        for (key, _) in &node.metadata {
            if key.starts_with(TREE_METADATA_PREFIX) {
                return Err(RedDBError::Query(format!(
                    "metadata key '{}' is reserved for managed trees",
                    key
                )));
            }
        }
        Ok(())
    }

    /// The tree that this statement can see under the name. A definition alone
    /// is not a tree: it stays when a transaction drops the tree, when one that
    /// made the tree is rolled back, and when the server stops before the root
    /// is stored. Another node can have the number of that root later.
    fn find_tree(
        &self,
        collection: &str,
        tree_name: &str,
    ) -> RedDBResult<Option<(crate::physical::PhysicalTreeDefinition, TreeState)>> {
        let mut without_root = None;
        let definitions = self
            .inner
            .db
            .snapshot()
            .tree_definitions_named(collection, tree_name);
        for definition in definitions {
            let mut state = self.load_tree_state(&definition)?;
            let root_id = EntityId::new(definition.root_id);
            if let Some(root) = state.nodes.get(&root_id) {
                if metadata_tree_name(&root.metadata) == Some(tree_name)
                    || state.children_by_parent.contains_key(&root_id)
                {
                    return Ok(Some((definition, state)));
                }
                state.nodes.remove(&root_id);
            }
            if !state.nodes.is_empty() {
                without_root = Some((definition, state));
            }
        }
        Ok(without_root)
    }

    fn require_tree(
        &self,
        collection: &str,
        tree_name: &str,
    ) -> RedDBResult<(crate::physical::PhysicalTreeDefinition, TreeState)> {
        self.find_tree(collection, tree_name)?.ok_or_else(|| {
            RedDBError::NotFound(format!("tree '{}.{}' not found", collection, tree_name))
        })
    }

    /// Before a new tree gets the name: forget definitions whose tree is gone
    /// for good, and refuse the name while another transaction decides on it.
    fn free_tree_name(&self, collection: &str, tree_name: &str) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        let store = db.store();
        let snapshots = self.snapshot_manager();
        let own = crate::runtime::impl_core::capture_current_snapshot()
            .map(|context| context.own_xids)
            .unwrap_or_default();
        for definition in db.tree_definitions_named(collection, tree_name) {
            let root_id = EntityId::new(definition.root_id);
            let root = store.try_get(collection, root_id, usize::MAX)?;
            let metadata = store.try_get_metadata(collection, root_id, usize::MAX)?;
            let is_root = metadata.is_some_and(|data| metadata_tree_name(&data) == Some(tree_name));
            let Some(root) = root.filter(|root| {
                is_root && !snapshots.is_aborted(root.xmin) && !self.xid_is_committed(root.xmax)
            }) else {
                self.remove_tree_definition(&definition)?;
                continue;
            };
            if root.branch_version().is_none() && !own.contains(&root.xmax) {
                return Err(RedDBError::Query(format!(
                    "another transaction is creating the tree '{collection}.{tree_name}'"
                )));
            }
        }
        Ok(())
    }

    fn remove_tree_definition(
        &self,
        definition: &crate::physical::PhysicalTreeDefinition,
    ) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        db.remove_tree_definition(definition)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        db.persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    /// Visit the nodes and edges that this statement can see.
    fn for_each_tree_row(
        &self,
        manager: &crate::storage::SegmentManager,
        mut visit: impl FnMut(&UnifiedEntity, Option<Metadata>),
    ) -> RedDBResult<()> {
        let snapshot = crate::runtime::impl_core::capture_current_snapshot();
        let store = self.inner.db.snapshot().store();
        store.for_each_stored_row(manager, |entity, metadata| {
            if crate::storage::SegmentManager::scan_entity_visible(snapshot.as_ref(), entity) {
                visit(entity, metadata);
            }
            true
        })?;
        Ok(())
    }

    fn touch_tree_definition_timestamp(
        &self,
        definition: &crate::physical::PhysicalTreeDefinition,
    ) -> RedDBResult<()> {
        let mut updated = definition.clone();
        updated.updated_at_unix_ms = current_tree_unix_ms();
        self.inner
            .db
            .snapshot()
            .save_tree_definition(updated)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        Ok(())
    }

    /// After a command has changed the tree. Its rows are stored, so nothing
    /// here may make the answer an error.
    fn note_tree_change(&self, definition: &crate::physical::PhysicalTreeDefinition) {
        if let Err(error) = self.touch_tree_definition_timestamp(definition) {
            tracing::warn!(%error, "the time of the last change of a tree was not saved");
        }
        self.note_table_write(&definition.collection);
    }

    fn ensure_tree_root_metadata(
        &self,
        collection: &str,
        root_id: EntityId,
        tree_name: &str,
        max_children_override: Option<usize>,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let mut metadata = store.get_metadata(collection, root_id).unwrap_or_default();
        metadata.set(
            TREE_METADATA_NAME.to_string(),
            MetadataValue::String(tree_name.to_string()),
        );
        match max_children_override {
            Some(value) => metadata.set(
                TREE_METADATA_MAX_CHILDREN.to_string(),
                MetadataValue::Int(value as i64),
            ),
            None => {
                metadata.remove(TREE_METADATA_MAX_CHILDREN);
            }
        }
        store
            .set_metadata(collection, root_id, metadata)
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    fn load_tree_state(
        &self,
        definition: &crate::physical::PhysicalTreeDefinition,
    ) -> RedDBResult<TreeState> {
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(&definition.collection) else {
            return Ok(TreeState {
                nodes: BTreeMap::new(),
                structural_edges: BTreeMap::new(),
                children_by_parent: BTreeMap::new(),
                parent_by_child: BTreeMap::new(),
            });
        };

        let mut all_nodes = BTreeMap::new();
        let mut candidate_links = Vec::new();
        let mut member_node_ids = BTreeSet::new();
        let root_id = EntityId::new(definition.root_id);

        // After a restart the rows are on disk, so this must not read only what
        // is in memory.
        self.for_each_tree_row(&manager, |entity, metadata| {
            let metadata = metadata.unwrap_or_default();
            match &entity.kind {
                EntityKind::GraphNode(_) => {
                    if metadata_tree_name(&metadata) == Some(definition.name.as_str()) {
                        member_node_ids.insert(entity.id);
                    }
                    all_nodes.insert(
                        entity.id,
                        TreeNodeState {
                            max_children_override: metadata_usize(
                                &metadata,
                                TREE_METADATA_MAX_CHILDREN,
                            ),
                            metadata,
                        },
                    );
                }
                EntityKind::GraphEdge(edge_kind) if edge_kind.label == TREE_CHILD_EDGE_LABEL => {
                    let (Some(parent_id), Some(child_id)) = (
                        parse_tree_entity_id_text(&edge_kind.from_node),
                        parse_tree_entity_id_text(&edge_kind.to_node),
                    ) else {
                        return;
                    };
                    if metadata_tree_name(&metadata) == Some(definition.name.as_str()) {
                        member_node_ids.insert(parent_id);
                        member_node_ids.insert(child_id);
                    }
                    let child_index =
                        metadata_usize(&metadata, TREE_METADATA_CHILD_INDEX).unwrap_or(usize::MAX);
                    candidate_links.push(TreeChildLink {
                        edge_id: entity.id,
                        parent_id,
                        child_id,
                        child_index,
                        stored_index: child_index,
                    });
                }
                _ => {}
            }
        })?;

        let mut candidate_children_by_parent: BTreeMap<EntityId, Vec<TreeChildLink>> =
            BTreeMap::new();
        for link in &candidate_links {
            candidate_children_by_parent
                .entry(link.parent_id)
                .or_default()
                .push(link.clone());
        }

        for links in candidate_children_by_parent.values_mut() {
            links.sort_by(|left, right| {
                left.child_index
                    .cmp(&right.child_index)
                    .then_with(|| left.edge_id.cmp(&right.edge_id))
                    .then_with(|| left.child_id.cmp(&right.child_id))
            });
            for (derived_index, link) in links.iter_mut().enumerate() {
                link.child_index = derived_index;
            }
        }

        let mut queue = VecDeque::new();
        queue.push_back(root_id);
        while let Some(node_id) = queue.pop_front() {
            if !member_node_ids.insert(node_id) {
                continue;
            }
            if let Some(children) = candidate_children_by_parent.get(&node_id) {
                for child in children {
                    member_node_ids.insert(child.parent_id);
                    member_node_ids.insert(child.child_id);
                    queue.push_back(child.child_id);
                }
            }
        }

        let mut nodes = BTreeMap::new();
        for node_id in &member_node_ids {
            if let Some(node) = all_nodes.get(node_id) {
                nodes.insert(*node_id, node.clone());
            }
        }

        let mut structural_edges = BTreeMap::new();
        let mut children_by_parent: BTreeMap<EntityId, Vec<TreeChildLink>> = BTreeMap::new();
        let mut parent_by_child = BTreeMap::new();
        for links in candidate_children_by_parent.values() {
            for link in links {
                if !(member_node_ids.contains(&link.parent_id)
                    && member_node_ids.contains(&link.child_id))
                {
                    continue;
                }
                structural_edges.insert(link.edge_id, link.clone());
                children_by_parent
                    .entry(link.parent_id)
                    .or_default()
                    .push(link.clone());
                parent_by_child.insert(link.child_id, link.clone());
            }
        }

        for links in children_by_parent.values_mut() {
            links.sort_by(|left, right| {
                left.child_index
                    .cmp(&right.child_index)
                    .then_with(|| left.child_id.cmp(&right.child_id))
            });
        }

        Ok(TreeState {
            nodes,
            structural_edges,
            children_by_parent,
            parent_by_child,
        })
    }

    fn validate_tree_state(
        &self,
        definition: &crate::physical::PhysicalTreeDefinition,
        state: &TreeState,
    ) -> TreeValidation {
        let mut issues = Vec::new();
        let root_id = EntityId::new(definition.root_id);
        if !state.nodes.contains_key(&root_id) {
            issues.push(TreeIssue {
                code: "missing_root",
                message: format!(
                    "root node '{}' is missing from tree '{}.{}'",
                    definition.root_id, definition.collection, definition.name
                ),
                entity_id: Some(root_id),
            });
        }

        for (node_id, node) in &state.nodes {
            match metadata_tree_name(&node.metadata) {
                Some(name) if name == definition.name => {}
                Some(_) => issues.push(TreeIssue {
                    code: "node_tree_name_mismatch",
                    message: format!(
                        "node '{}' is part of tree '{}.{}' but is missing '{}' metadata",
                        node_id.raw(),
                        definition.collection,
                        definition.name,
                        TREE_METADATA_NAME
                    ),
                    entity_id: Some(*node_id),
                }),
                None => {}
            }
            if metadata_invalid_max_children(&node.metadata) {
                issues.push(TreeIssue {
                    code: "invalid_max_children",
                    message: format!(
                        "node '{}' has invalid '{}' metadata",
                        node_id.raw(),
                        TREE_METADATA_MAX_CHILDREN
                    ),
                    entity_id: Some(*node_id),
                });
            }
        }

        let mut parent_counts: BTreeMap<EntityId, usize> = BTreeMap::new();
        for link in state.structural_edges.values() {
            parent_counts
                .entry(link.child_id)
                .and_modify(|count| *count += 1)
                .or_insert(1);
            if !state.nodes.contains_key(&link.parent_id) {
                issues.push(TreeIssue {
                    code: "missing_parent_node",
                    message: format!(
                        "structural edge '{}' references missing parent node '{}'",
                        link.edge_id.raw(),
                        link.parent_id.raw()
                    ),
                    entity_id: Some(link.edge_id),
                });
            }
            if !state.nodes.contains_key(&link.child_id) {
                issues.push(TreeIssue {
                    code: "missing_child_node",
                    message: format!(
                        "structural edge '{}' references missing child node '{}'",
                        link.edge_id.raw(),
                        link.child_id.raw()
                    ),
                    entity_id: Some(link.edge_id),
                });
            }
        }

        for (child_id, count) in parent_counts {
            if count > 1 {
                issues.push(TreeIssue {
                    code: "multiple_parents",
                    message: format!("node '{}' has multiple structural parents", child_id.raw()),
                    entity_id: Some(child_id),
                });
            }
        }

        if let Some(link) = state.parent_by_child.get(&root_id) {
            issues.push(TreeIssue {
                code: "root_has_parent",
                message: format!(
                    "root node '{}' has a structural parent '{}'",
                    root_id.raw(),
                    link.parent_id.raw()
                ),
                entity_id: Some(root_id),
            });
        }

        for node_id in state.nodes.keys() {
            if *node_id == root_id {
                continue;
            }
            if !state.parent_by_child.contains_key(node_id) {
                issues.push(TreeIssue {
                    code: "missing_parent",
                    message: format!(
                        "node '{}' is disconnected from root '{}'",
                        node_id.raw(),
                        root_id.raw()
                    ),
                    entity_id: Some(*node_id),
                });
            }
        }

        for (parent_id, links) in &state.children_by_parent {
            let mut seen = BTreeSet::new();
            for (expected_index, link) in links.iter().enumerate() {
                if !seen.insert(link.child_index) {
                    issues.push(TreeIssue {
                        code: "duplicate_child_index",
                        message: format!(
                            "parent '{}' has duplicate child index '{}'",
                            parent_id.raw(),
                            link.child_index
                        ),
                        entity_id: Some(link.edge_id),
                    });
                }
                if link.child_index != expected_index {
                    issues.push(TreeIssue {
                        code: "non_compact_child_index",
                        message: format!(
                            "parent '{}' children must use compact indexes starting at zero",
                            parent_id.raw()
                        ),
                        entity_id: Some(link.edge_id),
                    });
                    break;
                }
            }

            if let Ok(limit) = effective_max_children(definition, state, *parent_id) {
                if links.len() > limit {
                    issues.push(TreeIssue {
                        code: "max_children_exceeded",
                        message: format!(
                            "parent '{}' has {} children but limit is {}",
                            parent_id.raw(),
                            links.len(),
                            limit
                        ),
                        entity_id: Some(*parent_id),
                    });
                }
            }
        }

        let mut depths = BTreeMap::new();
        let mut visited = BTreeSet::new();
        let mut stack = BTreeSet::new();
        if state.nodes.contains_key(&root_id) {
            validate_tree_cycles(
                root_id,
                0,
                state,
                &mut visited,
                &mut stack,
                &mut depths,
                &mut issues,
            );
        }

        for node_id in state.nodes.keys() {
            if !depths.contains_key(node_id) {
                issues.push(TreeIssue {
                    code: "unreachable_node",
                    message: format!(
                        "node '{}' is not reachable from root '{}'",
                        node_id.raw(),
                        root_id.raw()
                    ),
                    entity_id: Some(*node_id),
                });
            }
        }

        TreeValidation { issues, depths }
    }

    /// Refuses a tree that a command could damage further. Nodes that a crash
    /// of an older version cut off from the root are no reason: `TREE MOVE`
    /// gives them a parent again and `TREE DELETE` removes them.
    fn ensure_tree_operable(
        &self,
        definition: &crate::physical::PhysicalTreeDefinition,
        state: &TreeState,
    ) -> RedDBResult<TreeValidation> {
        let mut validation = self.validate_tree_state(definition, state);
        validation.issues.retain(|issue| {
            !matches!(
                issue.code,
                "duplicate_child_index"
                    | "non_compact_child_index"
                    | "missing_parent"
                    | "unreachable_node"
            )
        });
        self.hide_tree_issues(definition, state, &mut validation.issues)?;
        if let Some(issue) = validation.issues.first() {
            return Err(RedDBError::Query(format!(
                "tree '{}.{}' is not operable: {}",
                definition.collection, definition.name, issue.message
            )));
        }
        Ok(validation)
    }

    fn tree_caller_is_limited(&self, collection: &str) -> bool {
        crate::runtime::execution_context::row_policies_limit_caller()
            && self.is_rls_enabled(collection)
    }

    /// Whether the row policies and the tenancy of the collection allow the
    /// caller `action` on every one of these nodes or edges.
    fn tree_rows_allowed<'a>(
        &self,
        collection: &str,
        action: PolicyAction,
        ids: impl IntoIterator<Item = &'a EntityId>,
    ) -> RedDBResult<bool> {
        if !self.tree_caller_is_limited(collection) {
            return Ok(true);
        }
        let store = self.inner.db.snapshot().store();
        for id in ids {
            let Some(entity) = store.get(collection, *id) else {
                return Ok(false);
            };
            if !crate::runtime::rls_injection::entity_passes_rls_action(
                self, collection, action, &entity,
            )? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The node and everything below it, if the caller may change all of it.
    fn require_tree_subtree(
        &self,
        definition: &crate::physical::PhysicalTreeDefinition,
        state: &TreeState,
        action: PolicyAction,
        node_id: EntityId,
    ) -> RedDBResult<BTreeSet<EntityId>> {
        let found = state.nodes.contains_key(&node_id);
        // A node that is not there takes the same steps as one of somebody else.
        let checked = if found {
            node_id
        } else {
            EntityId::new(definition.root_id)
        };
        if !self.tree_rows_allowed(&definition.collection, action, [&checked])? || !found {
            return Err(tree_node_refused(definition, node_id));
        }
        let subtree = subtree_ids(state, node_id);
        if !self.tree_rows_allowed(&definition.collection, action, &subtree)? {
            return Err(tree_node_refused(definition, node_id));
        }
        Ok(subtree)
    }

    /// A new child needs a parent that the caller can see. Everybody who may
    /// insert can use the root, because the whole tree shares it.
    fn require_tree_parent(
        &self,
        definition: &crate::physical::PhysicalTreeDefinition,
        state: &TreeState,
        validation: &TreeValidation,
        parent_id: EntityId,
    ) -> RedDBResult<()> {
        let root_id = EntityId::new(definition.root_id);
        let found = state.nodes.contains_key(&parent_id);
        if found && parent_id == root_id {
            return Ok(());
        }
        let checked = if found { parent_id } else { root_id };
        if !self.tree_rows_allowed(&definition.collection, PolicyAction::Select, [&checked])?
            || !found
        {
            return Err(RedDBError::NotFound(format!(
                "parent node '{}' was not found in tree '{}.{}', or is not allowed",
                parent_id.raw(),
                definition.collection,
                definition.name
            )));
        }
        if !validation.depths.contains_key(&parent_id) {
            return Err(RedDBError::Query(format!(
                "parent node '{}' is cut off from the root of tree '{}.{}'; move it back into \
                 the tree first",
                parent_id.raw(),
                definition.collection,
                definition.name
            )));
        }
        Ok(())
    }

    /// Replace the problems in rows that the caller cannot see with one line
    /// that names none of them.
    fn hide_tree_issues(
        &self,
        definition: &crate::physical::PhysicalTreeDefinition,
        state: &TreeState,
        issues: &mut Vec<TreeIssue>,
    ) -> RedDBResult<()> {
        if !self.tree_caller_is_limited(&definition.collection) {
            return Ok(());
        }
        let count = issues.len();
        let mut visible = Vec::with_capacity(count);
        for issue in issues.drain(..) {
            let mut ids: Vec<EntityId> = issue.entity_id.into_iter().collect();
            if let Some(link) = issue.entity_id.and_then(|id| {
                state
                    .structural_edges
                    .get(&id)
                    .or_else(|| state.parent_by_child.get(&id))
            }) {
                ids = vec![link.parent_id, link.child_id];
            }
            ids.retain(|id| id.raw() != definition.root_id);
            if self.tree_rows_allowed(&definition.collection, PolicyAction::Select, &ids)? {
                visible.push(issue);
            }
        }
        *issues = visible;
        if issues.len() < count {
            issues.push(TreeIssue {
                code: "other_rows",
                message: "the tree has a problem in rows that you cannot see".to_string(),
                entity_id: None,
            });
        }
        Ok(())
    }

    /// The place of a new child among `children`, and the same place as the
    /// caller sees it. A position counts only nodes that the caller can see.
    fn resolve_shown_tree_position(
        &self,
        collection: &str,
        children: &[EntityId],
        position: TreePosition,
    ) -> RedDBResult<(usize, usize)> {
        if !self.tree_caller_is_limited(collection) {
            let index = resolve_tree_insert_position(position, children.len())?;
            return Ok((index, index));
        }
        let mut shown = Vec::new();
        for (index, child) in children.iter().enumerate() {
            if self.tree_rows_allowed(collection, PolicyAction::Select, [child])? {
                shown.push(index);
            }
        }
        let first = matches!(position, TreePosition::First);
        let shown_index = resolve_tree_insert_position(position, shown.len())?;
        let index = match shown.get(shown_index) {
            _ if first => 0,
            Some(index) => *index,
            None => children.len(),
        };
        Ok((index, shown_index))
    }

    /// Give the children of a node their order.
    fn place_tree_children(
        &self,
        writer: &TreeWriter<'_>,
        parent_id: EntityId,
        child_ids: &[EntityId],
        state: &TreeState,
        changes: &mut TreeEdgeChanges,
    ) -> RedDBResult<()> {
        for (index, child_id) in child_ids.iter().enumerate() {
            self.place_tree_child(writer, parent_id, *child_id, index, state, changes)?;
        }
        Ok(())
    }

    /// Put a node that is in the tree at a place. Below the same parent only
    /// the place in its edge changes, because the edge can be of somebody else.
    /// In a transaction a copy of the edge gets the new place, for a ROLLBACK.
    /// A node without an edge in `state` gets one from the caller.
    fn place_tree_child(
        &self,
        writer: &TreeWriter<'_>,
        parent_id: EntityId,
        child_id: EntityId,
        index: usize,
        state: &TreeState,
        changes: &mut TreeEdgeChanges,
    ) -> RedDBResult<()> {
        let Some(link) = state.parent_by_child.get(&child_id) else {
            return Ok(());
        };
        if link.parent_id == parent_id && link.stored_index == index {
            return Ok(());
        }
        if link.parent_id == parent_id && self.current_xid().is_none() {
            changes.places.push((link.edge_id, index));
            return Ok(());
        }
        let collection = writer.collection;
        let store = self.inner.db.snapshot().store();
        let mut metadata = store
            .try_get_metadata(collection, link.edge_id, usize::MAX)?
            .unwrap_or_default();
        let mut edge = self.build_tree_structural_edge_input(
            collection,
            writer.tree_name,
            parent_id,
            child_id,
            index,
        );
        for (key, _) in &edge.metadata {
            metadata.remove(key);
        }
        edge.metadata.extend(metadata.fields);
        if let Some(stored) = store.try_get(collection, link.edge_id, usize::MAX)? {
            if let crate::storage::EntityData::Edge(data) = stored.data {
                edge.weight = Some(data.weight);
                edge.properties = data.properties.into_iter().collect();
            }
        }
        changes.replaced.push(link.edge_id);
        changes.edges.push(edge);
        Ok(())
    }

    /// Store what a command changes, besides new nodes. The places come last,
    /// because they change stored edges in place.
    fn store_tree_changes(
        &self,
        writer: &TreeWriter<'_>,
        removed: impl IntoIterator<Item = EntityId>,
        changes: TreeEdgeChanges,
    ) -> RedDBResult<()> {
        let collection = writer.collection;
        let ids: Vec<_> = removed.into_iter().chain(changes.replaced).collect();
        if !ids.is_empty() {
            let topology = self.index_store_ref().collection_topology_lock(collection);
            let deleted =
                self.delete_entities_batch(collection, &ids, topology.read(), None, false, false)?;
            if deleted.affected != ids.len() as u64 {
                return Err(RedDBError::Query(format!(
                    "tree '{collection}.{}' was changed by another client at the same time; run \
                     the command again",
                    writer.tree_name
                )));
            }
            step();
        }
        for edge in changes.edges {
            self.save_edge(edge)?;
            step();
        }
        let store = self.inner.db.snapshot().store();
        for (edge_id, index) in changes.places {
            let before = store
                .try_get_metadata(collection, edge_id, usize::MAX)?
                .unwrap_or_default();
            let mut after = before.clone();
            after.set(TREE_METADATA_CHILD_INDEX, MetadataValue::Int(index as i64));
            writer.change_in_place(edge_id, before, after)?;
            self.cdc_emit(
                crate::replication::cdc::ChangeOperation::Update,
                collection,
                edge_id.raw(),
                "graph_edge",
            )?;
            step();
        }
        Ok(())
    }

    fn graph_edges_touching_nodes(
        &self,
        collection: &str,
        nodes: &BTreeSet<EntityId>,
    ) -> RedDBResult<BTreeSet<EntityId>> {
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(BTreeSet::new());
        };
        let mut edge_ids = BTreeSet::new();
        self.for_each_tree_row(&manager, |entity, _| {
            if let EntityKind::GraphEdge(edge_kind) = &entity.kind {
                if let (Some(from_id), Some(to_id)) = (
                    parse_tree_entity_id_text(&edge_kind.from_node),
                    parse_tree_entity_id_text(&edge_kind.to_node),
                ) {
                    if nodes.contains(&from_id) || nodes.contains(&to_id) {
                        edge_ids.insert(entity.id);
                    }
                }
            }
        })?;
        Ok(edge_ids)
    }

    fn plan_tree_rebalance(
        &self,
        definition: &crate::physical::PhysicalTreeDefinition,
        state: &TreeState,
    ) -> RedDBResult<Vec<TreeRebalancePlanRow>> {
        let validation = self.validate_tree_state(definition, state);
        let root_id = EntityId::new(definition.root_id);
        if !validation.depths.contains_key(&root_id) {
            return Err(RedDBError::Query(format!(
                "tree '{}.{}' is missing its root '{}'",
                definition.collection, definition.name, definition.root_id
            )));
        }

        let ordered = flatten_tree_preorder(state, root_id);
        let mut assignment_queue = VecDeque::new();
        assignment_queue.push_back(root_id);
        let mut assigned_children_count: BTreeMap<EntityId, usize> = BTreeMap::new();
        let mut new_depths = BTreeMap::new();
        new_depths.insert(root_id, 0usize);

        let mut plan = Vec::with_capacity(ordered.len());
        for node_id in ordered {
            loop {
                let Some(candidate_parent) = assignment_queue.front().copied() else {
                    return Err(RedDBError::Query(format!(
                        "tree '{}.{}' does not have enough aggregate capacity to rebalance",
                        definition.collection, definition.name
                    )));
                };
                let assigned = assigned_children_count
                    .get(&candidate_parent)
                    .copied()
                    .unwrap_or(0);
                let limit = effective_max_children(definition, state, candidate_parent)?;
                if assigned < limit {
                    break;
                }
                assignment_queue.pop_front();
            }

            let parent_id = assignment_queue.front().copied().ok_or_else(|| {
                RedDBError::Query(format!(
                    "tree '{}.{}' does not have enough aggregate capacity to rebalance",
                    definition.collection, definition.name
                ))
            })?;
            let entry = assigned_children_count.entry(parent_id).or_insert(0);
            let new_index = *entry;
            *entry += 1;
            let parent_depth = new_depths.get(&parent_id).copied().unwrap_or(0);
            new_depths.insert(node_id, parent_depth + 1);
            assignment_queue.push_back(node_id);

            let old_link = state.parent_by_child.get(&node_id).ok_or_else(|| {
                RedDBError::Query(format!(
                    "node '{}' is missing a structural parent in tree '{}.{}'",
                    node_id.raw(),
                    definition.collection,
                    definition.name
                ))
            })?;
            let old_depth = validation.depths.get(&node_id).copied().unwrap_or(0);
            let new_depth = new_depths.get(&node_id).copied().unwrap_or(0);
            let changed = old_link.parent_id != parent_id
                || old_link.child_index != new_index
                || old_depth != new_depth;

            plan.push(TreeRebalancePlanRow {
                node_id,
                old_parent_id: old_link.parent_id,
                new_parent_id: parent_id,
                old_index: old_link.child_index,
                new_index,
                old_depth,
                new_depth,
                changed,
            });
        }

        Ok(plan)
    }
}

/// One answer for a node that is not there and for one that the caller may not
/// change.
fn tree_node_refused(
    definition: &crate::physical::PhysicalTreeDefinition,
    node_id: EntityId,
) -> RedDBError {
    RedDBError::NotFound(format!(
        "node '{}' was not found in tree '{}.{}', or is not allowed",
        node_id.raw(),
        definition.collection,
        definition.name
    ))
}

fn current_tree_unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

fn build_tree_node_metadata(
    tree_name: &str,
    metadata_entries: &[(String, Value)],
) -> RedDBResult<Vec<(String, MetadataValue)>> {
    let mut metadata = Vec::with_capacity(metadata_entries.len() + 1);
    metadata.push((
        TREE_METADATA_NAME.to_string(),
        MetadataValue::String(tree_name.to_string()),
    ));
    for (key, value) in metadata_entries {
        metadata.push((key.clone(), storage_value_to_tree_metadata(value)?));
    }
    Ok(metadata)
}

fn storage_value_to_tree_metadata(value: &Value) -> RedDBResult<MetadataValue> {
    Ok(match value {
        Value::Null => MetadataValue::Null,
        Value::Boolean(value) => MetadataValue::Bool(*value),
        Value::Integer(value) => MetadataValue::Int(*value),
        Value::UnsignedInteger(value) => {
            if *value <= i64::MAX as u64 {
                MetadataValue::Int(*value as i64)
            } else {
                MetadataValue::Timestamp(*value)
            }
        }
        Value::Float(value) => MetadataValue::Float(*value),
        Value::Text(value) => MetadataValue::String(value.to_string()),
        Value::Blob(value) => MetadataValue::Bytes(value.clone()),
        Value::Timestamp(value) => {
            if *value < 0 {
                return Err(RedDBError::Query(
                    "negative timestamps are not supported in tree metadata".to_string(),
                ));
            }
            MetadataValue::Timestamp(*value as u64)
        }
        Value::Json(bytes) => {
            let json = crate::json::from_slice::<crate::json::Value>(bytes).map_err(|err| {
                RedDBError::Query(format!("failed to decode JSON metadata value: {err}"))
            })?;
            json_to_metadata_value(&json)?
        }
        Value::Vector(values) => MetadataValue::Array(
            values
                .iter()
                .map(|value| MetadataValue::Float(*value as f64))
                .collect(),
        ),
        Value::Array(values) => MetadataValue::Array(
            values
                .iter()
                .map(storage_value_to_tree_metadata)
                .collect::<RedDBResult<Vec<_>>>()?,
        ),
        other => MetadataValue::String(format!("{other:?}")),
    })
}

/// Number the rows of the plan below each parent without a gap.
fn count_shown_siblings(plan: &mut [TreeRebalancePlanRow]) {
    let mut old = BTreeMap::<EntityId, Vec<usize>>::new();
    let mut new = BTreeMap::<EntityId, Vec<usize>>::new();
    for row in plan.iter() {
        old.entry(row.old_parent_id)
            .or_default()
            .push(row.old_index);
        new.entry(row.new_parent_id)
            .or_default()
            .push(row.new_index);
    }
    let place = |indexes: &BTreeMap<EntityId, Vec<usize>>, parent: EntityId, index: usize| {
        indexes[&parent]
            .iter()
            .filter(|other| **other < index)
            .count()
    };
    for row in plan {
        row.old_index = place(&old, row.old_parent_id, row.old_index);
        row.new_index = place(&new, row.new_parent_id, row.new_index);
    }
}

fn resolve_tree_insert_position(position: TreePosition, len: usize) -> RedDBResult<usize> {
    match position {
        TreePosition::First => Ok(0),
        TreePosition::Last => Ok(len),
        TreePosition::Index(index) if index <= len => Ok(index),
        TreePosition::Index(index) => Err(RedDBError::Query(format!(
            "tree child position {} is out of bounds for {} children",
            index, len
        ))),
    }
}

fn child_id_list(
    children_by_parent: &BTreeMap<EntityId, Vec<TreeChildLink>>,
    parent_id: EntityId,
) -> Vec<EntityId> {
    children_by_parent
        .get(&parent_id)
        .map(|links| links.iter().map(|link| link.child_id).collect())
        .unwrap_or_default()
}

fn subtree_ids(state: &TreeState, root_id: EntityId) -> BTreeSet<EntityId> {
    let mut ids = BTreeSet::new();
    let mut queue = VecDeque::new();
    queue.push_back(root_id);
    while let Some(node_id) = queue.pop_front() {
        if !ids.insert(node_id) {
            continue;
        }
        if let Some(children) = state.children_by_parent.get(&node_id) {
            for child in children {
                queue.push_back(child.child_id);
            }
        }
    }
    ids
}

fn flatten_tree_preorder(state: &TreeState, root_id: EntityId) -> Vec<EntityId> {
    let mut ordered = Vec::new();
    flatten_tree_preorder_inner(state, root_id, &mut ordered);
    ordered
}

fn flatten_tree_preorder_inner(state: &TreeState, current: EntityId, ordered: &mut Vec<EntityId>) {
    if let Some(children) = state.children_by_parent.get(&current) {
        for child in children {
            ordered.push(child.child_id);
            flatten_tree_preorder_inner(state, child.child_id, ordered);
        }
    }
}

fn validate_tree_cycles(
    node_id: EntityId,
    depth: usize,
    state: &TreeState,
    visited: &mut BTreeSet<EntityId>,
    stack: &mut BTreeSet<EntityId>,
    depths: &mut BTreeMap<EntityId, usize>,
    issues: &mut Vec<TreeIssue>,
) {
    if stack.contains(&node_id) {
        issues.push(TreeIssue {
            code: "cycle_detected",
            message: format!("cycle detected at node '{}'", node_id.raw()),
            entity_id: Some(node_id),
        });
        return;
    }
    if !visited.insert(node_id) {
        return;
    }
    stack.insert(node_id);
    depths.insert(node_id, depth);
    if let Some(children) = state.children_by_parent.get(&node_id) {
        for child in children {
            validate_tree_cycles(
                child.child_id,
                depth + 1,
                state,
                visited,
                stack,
                depths,
                issues,
            );
        }
    }
    stack.remove(&node_id);
}

fn effective_max_children(
    definition: &crate::physical::PhysicalTreeDefinition,
    state: &TreeState,
    node_id: EntityId,
) -> RedDBResult<usize> {
    let Some(node) = state.nodes.get(&node_id) else {
        return Err(RedDBError::NotFound(format!(
            "node '{}' was not found in tree '{}.{}'",
            node_id.raw(),
            definition.collection,
            definition.name
        )));
    };
    if let Some(value) = node.max_children_override {
        if value == 0 {
            return Err(RedDBError::Query(format!(
                "node '{}' has non-positive max children override",
                node_id.raw()
            )));
        }
        return Ok(value);
    }
    Ok(definition.default_max_children)
}

fn metadata_tree_name(metadata: &Metadata) -> Option<&str> {
    match metadata.get(TREE_METADATA_NAME) {
        Some(MetadataValue::String(value)) => Some(value.as_str()),
        _ => None,
    }
}

fn metadata_usize(metadata: &Metadata, key: &str) -> Option<usize> {
    match metadata.get(key) {
        Some(MetadataValue::Int(value)) if *value >= 0 => Some(*value as usize),
        Some(MetadataValue::Timestamp(value)) => (*value).try_into().ok(),
        _ => None,
    }
}

fn metadata_invalid_max_children(metadata: &Metadata) -> bool {
    match metadata.get(TREE_METADATA_MAX_CHILDREN) {
        None => false,
        Some(MetadataValue::Int(value)) => *value <= 0,
        Some(MetadataValue::Timestamp(value)) => *value == 0,
        _ => true,
    }
}

fn parse_tree_entity_id_text(value: &str) -> Option<EntityId> {
    value
        .strip_prefix('e')
        .unwrap_or(value)
        .parse::<u64>()
        .ok()
        .filter(|value| *value > 0)
        .map(EntityId::new)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::auth::Role;
    use crate::runtime::impl_core::{
        clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
        set_current_tenant,
    };
    use crate::storage::EntityData;

    /// Every stored node and edge of the graph, by its number.
    fn stored(runtime: &RedDBRuntime, graph: &str) -> BTreeMap<u64, String> {
        let store = runtime.db().store();
        let manager = store.get_collection(graph).expect("graph");
        let mut rows = BTreeMap::new();
        store
            .for_each_stored_row(&manager, |entity, _| {
                let org = |properties: &std::collections::HashMap<String, Value>| {
                    properties.get("org").map(|value| value.display_string())
                };
                let row = match (&entity.kind, &entity.data) {
                    (EntityKind::GraphNode(kind), EntityData::Node(data)) => {
                        format!("{} {:?}", kind.label, org(&data.properties))
                    }
                    (EntityKind::GraphEdge(kind), EntityData::Edge(data)) => format!(
                        "{} {} {} {:?}",
                        kind.label,
                        kind.from_node,
                        kind.to_node,
                        org(&data.properties)
                    ),
                    other => panic!("{other:?}"),
                };
                rows.insert(entity.id.raw(), row);
                true
            })
            .expect("rows");
        rows
    }

    /// The rows without their numbers: an edge that changes its place gets a new one.
    fn rows(rows: &BTreeMap<u64, String>) -> Vec<String> {
        let mut rows: Vec<_> = rows.values().cloned().collect();
        rows.sort();
        rows
    }

    #[test]
    fn tree_commands_change_only_rows_of_the_caller() {
        // A tree needs a database file.
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("trees.rdb"));
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let own = ["b", "leaf"];
        // The command, whether it works with tenancy, and with a row policy.
        let cases = [
            ("TREE DELETE {t}.org NODE {g}", false, false),
            ("TREE DELETE {t}.org NODE {a}", false, false),
            ("TREE DELETE {t}.org NODE {root}", false, false),
            ("TREE DELETE {t}.org NODE {b}", true, true),
            ("TREE MOVE {t}.org NODE {g} TO PARENT {b}", false, false),
            ("TREE MOVE {t}.org NODE {a} TO PARENT {b}", false, false),
            ("TREE MOVE {t}.org NODE {b} TO PARENT {g}", false, false),
            (
                "TREE MOVE {t}.org NODE {leaf} TO PARENT {root} POSITION FIRST",
                true,
                true,
            ),
            ("TREE REBALANCE {t}.org", false, false),
            (
                "TREE INSERT INTO {t}.org PARENT {g} LABEL fresh PROPERTIES {org: 'acme'}",
                false,
                false,
            ),
            (
                "TREE INSERT INTO {t}.org PARENT {b} LABEL fresh PROPERTIES {org: 'globex'}",
                false,
                false,
            ),
            (
                "TREE INSERT INTO {t}.org PARENT {root} LABEL fresh PROPERTIES {org: 'acme'}",
                true,
                // The policy does not allow the edge.
                false,
            ),
        ];
        for (number, (command, tenancy, policy)) in cases.into_iter().enumerate() {
            for (rule, works) in [("tenancy", tenancy), ("policy", policy)] {
                let t = format!("{rule}_{number}");
                let run = |sql: &str| {
                    runtime
                        .execute_query(sql)
                        .unwrap_or_else(|error| panic!("{sql}: {error}"))
                };
                let id = |sql: &str, column: &str| match run(sql).result.records[0].get(column) {
                    Some(Value::UnsignedInteger(id)) => *id,
                    other => panic!("{sql}: {other:?}"),
                };
                run(&format!("CREATE GRAPH {t}"));
                let root = id(
                    &format!("CREATE TREE org IN {t} ROOT LABEL company MAX_CHILDREN 6"),
                    "root_id",
                );
                let add = |parent: u64, label: &str, org: &str| {
                    id(
                        &format!("TREE INSERT INTO {t}.org PARENT {parent} LABEL {label} PROPERTIES {{org: '{org}'}}"),
                        "node_id",
                    )
                };
                let a = add(root, "a", "acme");
                let below = add(a, "below", "globex");
                let g = add(root, "g", "globex");
                let b = add(root, "b", "acme");
                let leaf = add(b, "leaf", "acme");
                run(&format!(
                    "INSERT INTO {t} EDGE (label, from_rid, to_rid, org) VALUES ('friend', {g}, {a}, 'globex')"
                ));
                if rule == "tenancy" {
                    run(&format!("ALTER TABLE {t} ENABLE TENANCY ON (org)"));
                } else {
                    run(&format!(
                        "CREATE POLICY own ON {t} USING (org = CURRENT_TENANT())"
                    ));
                    run(&format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY"));
                }
                let before = stored(&runtime, &t);
                let sql = [
                    ("{t}", t.clone()),
                    ("{root}", root.to_string()),
                    ("{a}", a.to_string()),
                    ("{b}", b.to_string()),
                    ("{g}", g.to_string()),
                    ("{leaf}", leaf.to_string()),
                ]
                .iter()
                .fold(command.to_string(), |sql, (from, to)| sql.replace(from, to));

                set_current_auth_identity("ana".into(), Role::Write);
                set_current_tenant("acme".into());
                let answer = runtime
                    .execute_query(&sql)
                    .map_err(|error| error.to_string());
                let missing = runtime
                    .execute_query(&format!("TREE DELETE {t}.org NODE 999999999"))
                    .unwrap_err()
                    .to_string();
                let shown = ["TREE VALIDATE {t}.org", "TREE REBALANCE {t}.org DRY RUN"]
                    .map(|sql| format!("{:?}", run(&sql.replace("{t}", &t)).result.records));
                clear_current_auth_identity();
                clear_current_tenant();

                let after = stored(&runtime, &t);
                assert_eq!(answer.is_ok(), works, "{sql}: {answer:?}");
                for id in [g, below] {
                    for shown in &shown {
                        assert!(!shown.contains(&format!("({id})")), "{sql}: {shown}");
                    }
                }
                if !works {
                    assert_eq!(after, before, "{sql}");
                }
                if command.contains("DELETE") && !works {
                    let node = sql.rsplit(' ').next().unwrap();
                    assert_eq!(answer.unwrap_err(), missing.replace("999999999", node));
                }
                // Whatever is not the caller's is as before.
                let others = |all: &BTreeMap<u64, String>| {
                    let mut others = rows(all);
                    others.retain(|row| {
                        !own.iter()
                            .any(|label| row.starts_with(&format!("{label} ")))
                            && !row.starts_with("fresh ")
                            && !row.contains(&format!(" {b} "))
                            && !row.contains(&format!(" {leaf} "))
                            && !(row.starts_with("TREE_CHILD") && row.contains("acme"))
                    });
                    others
                };
                assert_eq!(others(&after), others(&before), "{sql}");
            }
        }
    }

    fn number(runtime: &RedDBRuntime, sql: &str, column: &str) -> u64 {
        let result = runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .result;
        match result.records[0].get(column) {
            Some(Value::UnsignedInteger(number)) => *number,
            other => panic!("{sql}: {other:?}"),
        }
    }

    /// The tree `org` as this connection sees it, and the other rows of the graph:
    /// each node with its parent and its place. `None` if there is no tree.
    fn shape(runtime: &RedDBRuntime, graph: &str) -> (Option<Vec<String>>, Vec<String>) {
        let show = |sql: String| {
            let records = runtime
                .execute_query(&sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .result
                .records;
            let mut rows: Vec<_> = records
                .iter()
                .map(|row| {
                    ["label", "from_rid", "to_rid"]
                        .map(|name| format!("{:?}", row.get(name)))
                        .join(" ")
                })
                .collect();
            rows.sort();
            rows
        };
        let rows = show(format!("SELECT * FROM {graph}"));
        let plan = runtime.execute_query(&format!("TREE REBALANCE {graph}.org DRY RUN"));
        let tree = match plan {
            Ok(plan) => {
                let mut nodes: Vec<_> = plan
                    .result
                    .records
                    .iter()
                    .map(|row| {
                        ["node_id", "old_parent_id", "old_index"]
                            .map(|name| format!("{:?}", row.get(name)))
                            .join(" ")
                    })
                    .collect();
                nodes.sort();
                let valid = runtime
                    .execute_query(&format!("TREE VALIDATE {graph}.org"))
                    .expect("validate")
                    .result;
                assert_eq!(
                    valid.records[0].get("ok"),
                    Some(&Value::Boolean(true)),
                    "{valid:?}"
                );
                Some(nodes)
            }
            Err(error) => {
                assert!(error.to_string().contains("not found"), "{error}");
                None
            }
        };
        (tree, rows)
    }

    /// Makes a graph with the tree `org`, and returns `sql` with its numbers.
    fn grown(runtime: &RedDBRuntime, graph: &str, sql: &[&str]) -> Vec<String> {
        runtime
            .execute_query(&format!("CREATE GRAPH {graph}"))
            .expect("graph");
        let root = number(
            runtime,
            &format!("CREATE TREE org IN {graph} ROOT LABEL company MAX_CHILDREN 6"),
            "root_id",
        );
        let add = |parent: u64, label: &str| {
            number(
                runtime,
                &format!("TREE INSERT INTO {graph}.org PARENT {parent} LABEL {label}"),
                "node_id",
            )
        };
        let a = add(root, "a");
        let b = add(root, "b");
        let c = add(root, "c");
        let leaf = add(a, "leaf");
        runtime
            .execute_query(&format!(
                "INSERT INTO {graph} EDGE (label, from_rid, to_rid) VALUES ('friend', {leaf}, {b})"
            ))
            .expect("edge");
        sql.iter()
            .map(|sql| {
                [("{t}", graph.to_string())]
                    .into_iter()
                    .chain(
                        [("{root}", root), ("{a}", a), ("{b}", b), ("{c}", c)]
                            .map(|(name, id)| (name, id.to_string())),
                    )
                    .fold(sql.to_string(), |sql, (name, id)| sql.replace(name, &id))
            })
            .collect()
    }

    const CHANGES: [&[&str]; 9] = [
        &["TREE INSERT INTO {t}.org PARENT {root} LABEL new POSITION FIRST"],
        &["TREE DELETE {t}.org NODE {a}"],
        &["TREE DELETE {t}.org NODE {root}"],
        &["TREE MOVE {t}.org NODE {c} TO PARENT {root} POSITION FIRST"],
        &["TREE MOVE {t}.org NODE {b} TO PARENT {a}"],
        &["TREE DELETE {t}.org NODE {b}", "TREE REBALANCE {t}.org"],
        &["DROP TREE org IN {t}"],
        &[
            "DROP TREE org IN {t}",
            "CREATE TREE org IN {t} ROOT LABEL other MAX_CHILDREN 3",
        ],
        &["DELETE FROM {t} WHERE label = 'friend'"],
    ];

    #[test]
    fn rollback_undoes_tree_commands() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("trees.rdb");
        let open = || {
            let options = RedDBOptions::persistent(&path)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
            RedDBRuntime::with_options(options).expect("runtime")
        };
        let on = |runtime: &RedDBRuntime, connection: u64, sql: &str| {
            crate::runtime::impl_core::set_current_connection_id(connection);
            let answer = runtime
                .execute_query(sql)
                .map_err(|error| error.to_string());
            crate::runtime::impl_core::clear_current_connection_id();
            answer
        };
        let mut runtime = open();
        let mut trees = Vec::new();
        for (place, end) in [
            ("memory", "ROLLBACK"),
            ("disk", "ROLLBACK TO SAVEPOINT s"),
            ("restart", "ROLLBACK"),
        ] {
            for (number, change) in CHANGES.iter().enumerate() {
                let graph = format!("{place}_{number}");
                let sql = grown(&runtime, &graph, change);
                trees.push((place, graph, sql, end));
            }
        }
        for place in ["memory", "disk", "restart"] {
            if place != "memory" {
                runtime.checkpoint().expect("checkpoint");
            }
            if place == "restart" {
                drop(runtime);
                runtime = open();
            }
            for (_, graph, sql, end) in trees.iter().filter(|tree| tree.0 == place) {
                let before = shape(&runtime, graph);
                on(&runtime, 7, "BEGIN").expect("begin");
                on(&runtime, 7, "SAVEPOINT s").expect("savepoint");
                for sql in sql {
                    on(&runtime, 7, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
                    // Others see the change after the COMMIT, not before.
                    assert_eq!(shape(&runtime, graph), before, "{place}, {sql}");
                }
                on(&runtime, 7, end).expect(end);
                assert_eq!(shape(&runtime, graph), before, "{place}, {sql:?}, {end}");
                if *end != "ROLLBACK" {
                    on(&runtime, 7, "COMMIT").expect("commit");
                    assert_eq!(shape(&runtime, graph), before, "{place}, {sql:?}, {end}");
                }
            }
        }
        let before: Vec<_> = trees.iter().map(|tree| shape(&runtime, &tree.1)).collect();
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        let runtime = open();
        for ((_, graph, sql, _), before) in trees.iter().zip(before) {
            assert_eq!(shape(&runtime, graph), before, "{sql:?} after a restart");
            // The tree still works.
            for sql in sql {
                on(&runtime, 7, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
            }
            shape(&runtime, graph);
        }
    }

    #[test]
    fn a_transaction_changes_a_tree_like_single_commands() {
        // Numbers of nodes and edges differ between two trees, labels do not.
        fn labels(runtime: &RedDBRuntime, graph: &str) -> (Option<usize>, Vec<String>) {
            let (tree, _) = shape(runtime, graph);
            let store = runtime.db().store();
            let manager = store.get_collection(graph).expect("graph");
            let (mut names, mut edges) = (BTreeMap::new(), Vec::new());
            runtime
                .for_each_tree_row(&manager, |entity, metadata| match &entity.kind {
                    EntityKind::GraphNode(node) => {
                        names.insert(entity.id.raw().to_string(), node.label.clone());
                    }
                    EntityKind::GraphEdge(edge) => edges.push((
                        edge.label.clone(),
                        edge.from_node.trim_start_matches('e').to_string(),
                        edge.to_node.trim_start_matches('e').to_string(),
                        metadata
                            .as_ref()
                            .and_then(|data| metadata_usize(data, TREE_METADATA_CHILD_INDEX)),
                    )),
                    _ => {}
                })
                .expect("rows");
            let mut rows: Vec<_> = names.values().cloned().collect();
            rows.extend(edges.iter().map(|(label, from, to, place)| {
                format!("{label} {} {} {place:?}", names[from], names[to])
            }));
            rows.sort();
            (tree.map(|nodes| nodes.len()), rows)
        }
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("trees.rdb");
        let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
        let runtime = open();
        for (number, change) in CHANGES.iter().enumerate() {
            for sql in grown(&runtime, &format!("single_{number}"), change) {
                runtime.execute_query(&sql).expect(&sql);
            }
            crate::runtime::impl_core::set_current_connection_id(7);
            let sql = grown(&runtime, &format!("together_{number}"), change);
            for sql in ["BEGIN"]
                .into_iter()
                .chain(sql.iter().map(String::as_str))
                .chain(["COMMIT"])
            {
                runtime.execute_query(sql).expect(sql);
            }
            crate::runtime::impl_core::clear_current_connection_id();
        }
        let check = |runtime: &RedDBRuntime, when: &str| {
            for (number, change) in CHANGES.iter().enumerate() {
                assert_eq!(
                    labels(runtime, &format!("together_{number}")),
                    labels(runtime, &format!("single_{number}")),
                    "{change:?} {when}"
                );
            }
        };
        check(&runtime, "after COMMIT");
        // Without a checkpoint: the changes come from the write log.
        drop(runtime);
        let runtime = open();
        check(&runtime, "after a restart");
        runtime.execute_query("VACUUM").expect("vacuum");
        check(&runtime, "after VACUUM");
        assert!(shape(&runtime, "together_6").1.is_empty());
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        check(&open(), "after a checkpoint and a restart");
    }

    #[test]
    fn two_transactions_do_not_make_the_same_tree() {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("trees.rdb"));
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let on = |connection: u64, sql: &str| {
            crate::runtime::impl_core::set_current_connection_id(connection);
            let answer = runtime
                .execute_query(sql)
                .map_err(|error| error.to_string());
            crate::runtime::impl_core::clear_current_connection_id();
            answer
        };
        let make = "CREATE TREE org IN g ROOT LABEL company MAX_CHILDREN 3";
        on(1, "CREATE GRAPH g").expect("graph");
        on(1, "BEGIN").expect("begin");
        on(1, make).expect("create");
        assert!(on(1, "TREE VALIDATE g.org").is_ok());
        assert!(on(2, "TREE VALIDATE g.org")
            .unwrap_err()
            .contains("not found"));
        assert!(on(2, make).unwrap_err().contains("another transaction"));
        on(1, "ROLLBACK").expect("rollback");
        assert!(on(1, "TREE VALIDATE g.org")
            .unwrap_err()
            .contains("not found"));

        on(2, make).expect("create again");
        on(1, "BEGIN").expect("begin");
        on(1, "DROP TREE org IN g").expect("drop");
        assert!(on(2, make).unwrap_err().contains("already exists"));
        on(1, "COMMIT").expect("commit");
        assert!(on(2, "TREE VALIDATE g.org")
            .unwrap_err()
            .contains("not found"));
        on(2, make).expect("create after the drop");
        assert_eq!(runtime.db().tree_definitions_named("g", "org").len(), 1);
        assert_eq!(shape(&runtime, "g").1.len(), 1);
    }

    /// A node between those of somebody else: of theirs only the place changes,
    /// and positions count the nodes of the caller.
    #[test]
    fn a_move_changes_only_the_place_of_a_foreign_neighbour() {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("places.rdb"));
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let run = |sql: &str| {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
        };
        let number = |sql: &str, column: &str| match run(sql).result.records[0].get(column) {
            Some(Value::UnsignedInteger(number)) => *number,
            other => panic!("{sql}: {other:?}"),
        };
        for rule in ["tenancy", "policy"] {
            for (place, shown, order) in [
                ("FIRST", 0, "own g1 g2 a b g3"),
                ("1", 1, "g1 g2 a own b g3"),
                ("LAST", 2, "g1 g2 a b g3 own"),
            ] {
                let t = format!("{rule}_at_{}", place.to_lowercase());
                run(&format!("CREATE GRAPH {t}"));
                let root = number(
                    &format!("CREATE TREE org IN {t} ROOT LABEL company MAX_CHILDREN 9"),
                    "root_id",
                );
                let mut ids = BTreeMap::new();
                for (label, org) in [
                    ("g1", "globex"),
                    ("g2", "globex"),
                    ("a", "acme"),
                    ("b", "acme"),
                    ("own", "acme"),
                    ("g3", "globex"),
                ] {
                    let id = number(
                        &format!("TREE INSERT INTO {t}.org PARENT {root} LABEL {label} PROPERTIES {{org: '{org}'}}"),
                        "node_id",
                    );
                    ids.insert(label, id);
                }
                let store = runtime.db().store();
                let manager = store.get_collection(&t).expect("graph");
                // An edge with a weight, a property and metadata of its own.
                let edges: Vec<_> = manager
                    .query_all(|entity| matches!(entity.data, EntityData::Edge(_)))
                    .into_iter()
                    .map(|entity| entity.id)
                    .collect();
                assert_eq!(edges.len(), 6);
                for id in &edges {
                    let mut entity = store.get(&t, *id).expect("edge");
                    if let EntityData::Edge(edge) = &mut entity.data {
                        edge.weight = 7.5;
                        edge.properties.insert("note".into(), Value::text("kept"));
                    }
                    manager.update(entity).expect("update");
                    let mut metadata = store.get_metadata(&t, *id).expect("metadata");
                    metadata.set("source", MetadataValue::String("kept".into()));
                    store.set_metadata(&t, *id, metadata).expect("metadata");
                }
                match rule {
                    "tenancy" => {
                        run(&format!("ALTER TABLE {t} ENABLE TENANCY ON (org)"));
                    }
                    _ => {
                        run(&format!(
                            "CREATE POLICY own ON {t} USING (org = CURRENT_TENANT())"
                        ));
                        run(&format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY"));
                    }
                }
                // Every stored field, without the place of an edge. The edge of
                // the moved node is the caller's.
                let all = || {
                    let mut rows = Vec::new();
                    let mut places = BTreeMap::new();
                    for entity in manager.query_all(|_| true) {
                        let mut metadata = store.get_metadata(&t, entity.id).unwrap_or_default();
                        if let EntityKind::GraphEdge(edge) = &entity.kind {
                            let place = metadata.remove(TREE_METADATA_CHILD_INDEX);
                            let child = parse_tree_entity_id_text(&edge.to_node).expect("child");
                            let label = ids.iter().find(|(_, id)| **id == child.raw());
                            let Some(MetadataValue::Int(place)) = place else {
                                panic!("{place:?}")
                            };
                            places.insert(place, *label.expect("label").0);
                        }
                        let metadata: BTreeMap<_, _> = metadata.fields.into_iter().collect();
                        let data = match &entity.data {
                            EntityData::Node(node) => {
                                format!("{:?}", node.properties.iter().collect::<BTreeMap<_, _>>())
                            }
                            EntityData::Edge(edge) => format!(
                                "{} {:?}",
                                edge.weight,
                                edge.properties.iter().collect::<BTreeMap<_, _>>()
                            ),
                            other => panic!("{other:?}"),
                        };
                        rows.push(format!(
                            "{} {:?} {data} {metadata:?} {} {} {} {}",
                            entity.id.raw(),
                            entity.kind,
                            entity.created_at,
                            entity.updated_at,
                            entity.xmin,
                            entity.xmax
                        ));
                    }
                    rows.sort();
                    let order: Vec<&str> = places.into_values().collect();
                    (rows, order.join(" "))
                };
                let (before, _) = all();

                set_current_auth_identity("ana".into(), Role::Write);
                set_current_tenant("acme".into());
                let own = ids["own"];
                let moved = |place: &str| {
                    format!("TREE MOVE {t}.org NODE {own} TO PARENT {root} POSITION {place}")
                };
                let error = runtime.execute_query(&moved("3")).unwrap_err().to_string();
                let answer = number(&moved(place), "child_index");
                let plan = run(&format!("TREE REBALANCE {t}.org DRY RUN"));
                clear_current_auth_identity();
                clear_current_tenant();

                assert!(error.contains("for 2 children"), "{t}: {error}");
                assert_eq!(answer, shown, "{t}");
                for column in ["old_index", "new_index"] {
                    let mut indexes: Vec<_> = plan
                        .result
                        .records
                        .iter()
                        .map(|row| row.get(column).cloned())
                        .collect();
                    indexes.sort_by_key(|index| format!("{index:?}"));
                    let expected = [0, 1, 2].map(|index| Some(Value::UnsignedInteger(index)));
                    assert_eq!(indexes, expected, "{t}, {column}");
                }
                let (after, places) = all();
                assert_eq!(after, before, "{t}");
                assert_eq!(places, order, "{t}");
            }
        }
    }

    fn open_in(directory: &std::path::Path) -> RedDBRuntime {
        let options = RedDBOptions::persistent(directory.join("trees.rdb"))
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        RedDBRuntime::with_options(options).expect("runtime")
    }

    /// The files as a server leaves them that is killed now.
    fn copy(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).expect("directory");
        for entry in std::fs::read_dir(from).expect("directory") {
            let entry = entry.expect("entry");
            let target = to.join(entry.file_name());
            if entry.file_type().expect("type").is_dir() {
                copy(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).expect("copy");
            }
        }
    }

    /// Runs `f` and calls `each` after every step of its tree commands.
    fn with_steps<T>(each: impl FnMut() + 'static, f: impl FnOnce() -> T) -> T {
        use crate::runtime::tree_writer::AFTER_STEP;
        AFTER_STEP.with(|hook| *hook.borrow_mut() = Some(Box::new(each)));
        let result = f();
        AFTER_STEP.with(|hook| hook.borrow_mut().take());
        result
    }

    /// A server that is killed at any step of a command leaves the tree as it
    /// was before the command or as it is after it (B-996).
    #[test]
    fn a_kill_never_leaves_a_part_of_a_tree_command() {
        for checkpoint in [false, true] {
            let directory = tempfile::tempdir().expect("directory");
            let files = directory.path().join("server");
            std::fs::create_dir(&files).expect("directory");
            let runtime = open_in(&files);
            let mut killed = Vec::new();
            for (number, change) in CHANGES.iter().enumerate() {
                let graph = format!("g{number}");
                for sql in grown(&runtime, &graph, change) {
                    let before = shape(&runtime, &graph);
                    let copies = Arc::new(parking_lot::Mutex::new(Vec::new()));
                    let place = directory.path().join(format!("killed_{}", killed.len()));
                    let step = {
                        let (copies, runtime) = (Arc::clone(&copies), runtime.clone());
                        let (files, place) = (files.clone(), place.clone());
                        move || {
                            if checkpoint {
                                // It can wait for the command, so not longer than this.
                                let (done, saved) = std::sync::mpsc::channel();
                                let runtime = runtime.clone();
                                std::thread::spawn(move || {
                                    let _ = done.send(runtime.checkpoint().is_ok());
                                });
                                let wait = std::time::Duration::from_millis(300);
                                if saved.recv_timeout(wait) != Ok(true) {
                                    return;
                                }
                            }
                            let mut copies = copies.lock();
                            let copied = place.join(copies.len().to_string());
                            copy(&files, &copied);
                            copies.push(copied);
                        }
                    };
                    with_steps(step, || runtime.execute_query(&sql))
                        .unwrap_or_else(|error| panic!("{sql}: {error}"));
                    let after = shape(&runtime, &graph);
                    if !checkpoint {
                        let ended = place.join("ended");
                        copy(&files, &ended);
                        killed.push((
                            graph.clone(),
                            sql.clone(),
                            vec![ended],
                            after.clone(),
                            after.clone(),
                        ));
                        assert!(
                            !copies.lock().is_empty() || sql.starts_with("DELETE"),
                            "{sql} has no steps"
                        );
                    }
                    let copies = std::mem::take(&mut *copies.lock());
                    killed.push((graph.clone(), sql, copies, before, after));
                }
            }
            drop(runtime);
            for (graph, sql, copies, before, after) in killed {
                for (step, files) in copies.iter().enumerate() {
                    let runtime = open_in(files);
                    let found = shape(&runtime, &graph);
                    assert!(
                        found == before || found == after,
                        "{sql}, killed after step {step}: {found:?}, not {before:?} or {after:?}"
                    );
                    // And the command can be given again.
                    if found == before && before != after {
                        runtime
                            .execute_query(&sql)
                            .unwrap_or_else(|error| panic!("{sql} after step {step}: {error}"));
                        assert_eq!(shape(&runtime, &graph).1.len(), after.1.len(), "{sql}");
                    }
                }
            }
        }
    }

    /// The definition of a tree is stored before its root. Without the root it
    /// is no tree, also when another node gets the number of the root.
    #[test]
    fn a_kill_during_create_tree_leaves_the_name_free() {
        let directory = tempfile::tempdir().expect("directory");
        let files = directory.path().join("server");
        std::fs::create_dir(&files).expect("directory");
        let runtime = open_in(&files);
        runtime.execute_query("CREATE GRAPH g").expect("graph");
        let make = "CREATE TREE org IN g ROOT LABEL company MAX_CHILDREN 3";
        let copies = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let step = {
            let (copies, to) = (Arc::clone(&copies), directory.path().to_path_buf());
            move || {
                let mut copies = copies.lock();
                let copied = to.join(format!("killed_{}", copies.len()));
                copy(&files, &copied);
                copies.push(copied);
            }
        };
        with_steps(step, || runtime.execute_query(make)).expect("create");
        drop(runtime);
        let copies = std::mem::take(&mut *copies.lock());
        assert!(copies.len() > 2);
        let mut left = 0;
        for files in copies {
            let runtime = open_in(&files);
            left += runtime.db().tree_definitions_named("g", "org").len();
            for number in 0..40 {
                runtime
                    .execute_query(&format!("INSERT INTO g NODE (label) VALUES ('n{number}')"))
                    .expect("node");
            }
            assert_eq!(shape(&runtime, "g").0, None);
            runtime.execute_query(make).expect("create again");
            assert_eq!(shape(&runtime, "g").0, Some(Vec::new()));
            assert_eq!(runtime.db().tree_definitions_named("g", "org").len(), 1);
        }
        assert!(left > 0, "no copy has a definition without a root");
    }

    /// Removes the edge above `child`, as a crash of an older version did.
    fn cut_off(runtime: &RedDBRuntime, graph: &str, child: u64) {
        let store = runtime.db().store();
        let manager = store.get_collection(graph).expect("graph");
        let mut above = Vec::new();
        runtime
            .for_each_tree_row(&manager, |entity, _| {
                if let EntityKind::GraphEdge(edge) = &entity.kind {
                    if edge.label == TREE_CHILD_EDGE_LABEL
                        && parse_tree_entity_id_text(&edge.to_node) == Some(EntityId::new(child))
                    {
                        above.push(entity.id);
                    }
                }
            })
            .expect("rows");
        let [edge] = above[..] else {
            panic!("{above:?}")
        };
        assert!(store.delete(graph, edge).expect("delete"));
    }

    #[test]
    fn a_tree_with_a_cut_off_node_can_be_repaired() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open_in(directory.path());
        let run = |sql: &str| {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
        };
        let repairs = [
            "TREE MOVE {t}.org NODE {a} TO PARENT {root} POSITION FIRST",
            "TREE DELETE {t}.org NODE {a}",
        ];
        for (number, repair) in repairs.iter().enumerate() {
            let graph = format!("g{number}");
            let sql = grown(
                &runtime,
                &graph,
                &[
                    "{a}",
                    "TREE INSERT INTO {t}.org PARENT {a} LABEL lost",
                    "TREE INSERT INTO {t}.org PARENT {root} LABEL new",
                    "TREE MOVE {t}.org NODE {c} TO PARENT {b}",
                    "TREE MOVE {t}.org NODE {c} TO PARENT {a}",
                    "TREE REBALANCE {t}.org",
                    repair,
                ],
            );
            let [a, below, other, moved, into, rebalance, repair] = &sql[..] else {
                panic!("{sql:?}")
            };
            cut_off(&runtime, &graph, a.parse().expect("number"));
            let issues = || {
                let records = run(&format!("TREE VALIDATE {graph}.org")).result.records;
                let codes = records.iter().map(|row| match row.get("code") {
                    Some(Value::Text(code)) => code.to_string(),
                    other => panic!("{other:?}"),
                });
                codes.collect::<BTreeSet<_>>()
            };
            let broken = BTreeSet::from(["missing_parent".into(), "unreachable_node".into()]);
            assert_eq!(issues(), broken);
            // The rest of the tree works, and nothing more gets lost.
            for sql in [other, moved, rebalance] {
                run(sql);
                assert_eq!(issues(), broken, "{sql}");
            }
            for sql in [below, into] {
                let error = runtime.execute_query(sql).unwrap_err().to_string();
                assert!(error.contains("cut off from the root"), "{sql}: {error}");
            }
            let answer = run(repair);
            if repair.contains("MOVE") {
                let row = &answer.result.records[0];
                assert_eq!(row.get("old_parent_id"), Some(&Value::Null));
            }
            let nodes = shape(&runtime, &graph).0.expect("tree").len();
            // a, leaf, b, c and new; or without a and leaf.
            assert_eq!(nodes, if repair.contains("MOVE") { 5 } else { 3 });
            run(&format!("DROP TREE org IN {graph}"));
        }

        // A tree without its root can only be dropped.
        let sql = grown(
            &runtime,
            "rootless",
            &["{root}", "TREE DELETE {t}.org NODE {a}"],
        );
        let root = EntityId::new(sql[0].parse().expect("number"));
        assert!(runtime
            .db()
            .store()
            .delete("rootless", root)
            .expect("delete"));
        assert!(runtime.execute_query(&sql[1]).is_err());
        run("DROP TREE org IN rootless");
        assert_eq!(shape(&runtime, "rootless"), (None, Vec::new()));
    }

    #[test]
    fn a_failed_command_puts_the_places_back() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open_in(directory.path());
        grown(&runtime, "g", &[]);
        let before = shape(&runtime, "g");
        let state = || {
            let definition = runtime.db().tree_definitions_named("g", "org").remove(0);
            runtime.load_tree_state(&definition).expect("state")
        };
        let places = |state: &TreeState| {
            let links = state.structural_edges.values();
            links
                .map(|link| (link.edge_id, link.stored_index))
                .collect::<Vec<_>>()
        };
        let stored = places(&state());
        let error = runtime
            .change_tree("g", "org", |writer| {
                let edges = stored.iter().enumerate();
                let changes = TreeEdgeChanges {
                    places: edges.map(|(index, (id, _))| (*id, index + 7)).collect(),
                    ..TreeEdgeChanges::default()
                };
                runtime.store_tree_changes(writer, [], changes)?;
                assert_ne!(places(&state()), stored);
                Err::<(), _>(RedDBError::Query("refused".into()))
            })
            .unwrap_err();
        assert!(error.to_string().contains("refused"), "{error}");
        assert_eq!(places(&state()), stored);
        assert_eq!(shape(&runtime, "g"), before);
        drop(runtime);
        assert_eq!(shape(&open_in(directory.path()), "g"), before);
    }

    /// Each command starts from the tree that the one before left.
    #[test]
    fn commands_of_many_clients_leave_a_whole_tree() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open_in(directory.path());
        runtime.execute_query("CREATE GRAPH g").expect("graph");
        let make = "CREATE TREE org IN g ROOT LABEL company MAX_CHILDREN 200";
        let root = number(&runtime, make, "root_id");
        std::thread::scope(|scope| {
            for client in 0..4 {
                let runtime = &runtime;
                scope.spawn(move || {
                    crate::runtime::impl_core::set_current_connection_id(50 + client);
                    let mut last = root;
                    for turn in 0..12 {
                        let insert =
                            format!("TREE INSERT INTO g.org PARENT {root} LABEL n POSITION FIRST");
                        let node = number(runtime, &insert, "node_id");
                        let sql = match turn % 3 {
                            0 => format!(
                                "TREE MOVE g.org NODE {node} TO PARENT {root} POSITION LAST"
                            ),
                            1 => format!("TREE MOVE g.org NODE {node} TO PARENT {last}"),
                            _ => format!("TREE DELETE g.org NODE {node}"),
                        };
                        runtime
                            .execute_query(&sql)
                            .unwrap_or_else(|error| panic!("{sql}: {error}"));
                        last = node;
                    }
                });
            }
        });
        let (tree, rows) = shape(&runtime, "g");
        // Of three nodes one is deleted again.
        assert_eq!(tree.as_ref().map(Vec::len), Some(4 * 8));
        assert_eq!(rows.len(), 1 + 2 * 4 * 8);
        drop(runtime);
        assert_eq!(shape(&open_in(directory.path()), "g"), (tree, rows));
    }

    /// The first tree also makes the graph.
    #[test]
    fn many_clients_make_one_tree_of_a_name() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open_in(directory.path());
        let start = std::sync::Barrier::new(4);
        for round in 0..20 {
            let make = |client: u64| {
                crate::runtime::impl_core::set_current_connection_id(50 + client);
                let wanted = if client == 0 { "IF NOT EXISTS " } else { "" };
                let sql = format!(
                    "CREATE TREE {wanted}org IN g{round} ROOT LABEL company MAX_CHILDREN 3"
                );
                start.wait();
                let answer = runtime.execute_query(&sql);
                match answer {
                    Ok(answer) => {
                        usize::from(answer.result.columns.contains(&"root_id".to_string()))
                    }
                    Err(error) => {
                        assert!(error.to_string().contains("already exists"), "{error}");
                        0
                    }
                }
            };
            let created: usize = std::thread::scope(|scope| {
                let clients: Vec<_> = (0..4).map(|n| scope.spawn(move || make(n))).collect();
                clients.into_iter().map(|c| c.join().expect("client")).sum()
            });
            let graph = format!("g{round}");
            let definitions = runtime.db().tree_definitions_named(&graph, "org");
            assert_eq!((created, definitions.len()), (1, 1), "{graph}");
            assert_eq!(shape(&runtime, &graph).1.len(), 1, "{graph}");
        }
    }

    /// A replica gets each command as one change, and has the same rows then.
    #[test]
    fn a_replica_gets_a_tree_command_as_a_whole() {
        use crate::replication::cdc::ChangeRecord;
        use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
        let directory = tempfile::tempdir().expect("directory");
        let open = |name: &str, replication: crate::replication::ReplicationConfig| {
            let options = RedDBOptions::persistent(directory.path().join(name))
                .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaSmall.selection())
                .expect("profile")
                .with_replication(replication);
            RedDBRuntime::with_options(options).expect("runtime")
        };
        let primary = open(
            "primary.rdb",
            crate::replication::ReplicationConfig::primary(),
        );
        let replica = open(
            "replica.rdb",
            crate::replication::ReplicationConfig::standalone(),
        );
        let applier = LogicalChangeApplier::new(0);
        // Applies what is new, and returns how many changes of rows it was.
        let follow = || {
            let log = primary.primary_replication().expect("primary");
            let sent = log
                .wal_buffer
                .read_since(applier.last_applied_lsn(), usize::MAX);
            let mut changes = 0;
            for (_, bytes) in sent {
                let record = ChangeRecord::decode(&bytes).expect("record");
                changes += usize::from(record.collection != "red.config");
                applier
                    .apply(&replica.db(), &record, ApplyMode::Replica)
                    .expect("apply");
            }
            changes
        };
        // The rows with their places. A replica has no definitions of trees.
        let rows = |runtime: &RedDBRuntime, graph: &str| {
            let store = runtime.db().store();
            let manager = store.get_collection(graph).expect("graph");
            let mut rows = BTreeMap::new();
            runtime
                .for_each_tree_row(&manager, |entity, metadata| {
                    if entity.xmax != 0 {
                        return;
                    }
                    let metadata = metadata.unwrap_or_default().fields;
                    let metadata: BTreeMap<_, _> = metadata.into_iter().collect();
                    rows.insert(entity.id, format!("{:?} {metadata:?}", entity.kind));
                })
                .expect("rows");
            rows
        };
        for (number, change) in CHANGES.iter().enumerate() {
            let graph = format!("g{number}");
            let sql = grown(&primary, &graph, change);
            follow();
            assert_eq!(rows(&replica, &graph), rows(&primary, &graph));
            for sql in sql {
                primary.execute_query(&sql).expect(&sql);
                let changes = follow();
                assert_eq!(rows(&replica, &graph), rows(&primary, &graph), "{sql}");
                assert_eq!(changes, 1, "{sql}");
            }
        }
    }
}
