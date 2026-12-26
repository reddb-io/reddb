//! Continuous (materialized) view descriptor + catalog persistence
//! (issue #593, slice 9a of #575).
//!
//! Today the view registry on `RuntimeInner` is purely in-memory:
//! every `CREATE [MATERIALIZED] VIEW` lands in
//! `inner.views: RwLock<HashMap<String, Arc<CreateViewQuery>>>` and a
//! restart loses every definition. This module introduces the
//! descriptor type and the persistence layer that backs the registry
//! onto the system collection [`CATALOG_COLLECTION`]. Read / write /
//! refresh code paths are unchanged — the rehydrate hook at boot
//! repopulates the in-memory registry from the persisted rows before
//! the API opens.

use crate::api::{RedDBError, RedDBResult};
use crate::replication::cdc::ChangeRecord;
use crate::storage::unified::entity::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb_types::Value;

/// Name of the system collection that stores one row per
/// materialized-view definition. Bootstrapped alongside the other
/// keyed system collections (`red.config`, `red.vault`) at boot.
pub const CATALOG_COLLECTION: &str = "red.materialized_view.definitions";

/// Whose rights a refresh runs with.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum MaterializedViewOwner {
    /// The authenticated user who created the view, and the role of the
    /// credential used. An API key can have a lower role than its user.
    User(crate::auth::UserId, crate::auth::Role),
    /// The embedding application, which called without an identity.
    System,
    /// A request without credentials on a server that accepts them.
    Anonymous,
}

impl MaterializedViewOwner {
    pub fn tenant(&self) -> Option<&str> {
        match self {
            Self::User(user, _) => user.tenant.as_deref(),
            Self::System | Self::Anonymous => None,
        }
    }
}

/// Persisted shape of a single `CREATE MATERIALIZED VIEW`.
///
/// The descriptor stores the original SQL source so the body AST can
/// be recovered by re-parsing at boot — this avoids embedding a
/// version-dependent AST serialization in the on-disk catalog, and
/// keeps the rehydrate path symmetric with the user-facing CREATE.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct MaterializedViewDescriptor {
    /// View name as declared in `CREATE MATERIALIZED VIEW <name>`.
    pub name: String,
    /// Verbatim SQL source of the `CREATE MATERIALIZED VIEW`
    /// statement. The rehydrate path re-parses this string to recover
    /// the body AST.
    pub source_sql: String,
    /// Source collections referenced by the view body — populated
    /// from `collect_table_refs(&q.query)` at creation time.
    pub source_collections: Vec<String>,
    /// `REFRESH EVERY <duration>` clause in milliseconds, or `None`
    /// for refresh-on-demand views.
    pub refresh_every_ms: Option<u64>,
    /// `WITH RETENTION <duration>` clause in milliseconds, or `None`
    /// when no retention policy was declared on the view.
    pub retention_duration_ms: Option<u64>,
    /// `None` when the view was created without authentication, or by a
    /// version that did not record it.
    pub owner: Option<MaterializedViewOwner>,
}

impl MaterializedViewDescriptor {
    /// Build a row entity suitable for `insert_auto(CATALOG_COLLECTION, …)`.
    /// Each descriptor field maps to one named column on the row, in
    /// the same shape `red.config` uses for its key/value entries —
    /// keeps the storage layout introspectable from SQL without a
    /// JSON parser.
    fn to_row_entity(&self) -> UnifiedEntity {
        let mut named = std::collections::HashMap::new();
        named.insert("name".to_string(), Value::text(self.name.clone()));
        named.insert(
            "source_sql".to_string(),
            Value::text(self.source_sql.clone()),
        );
        named.insert(
            "source_collections".to_string(),
            Value::Array(
                self.source_collections
                    .iter()
                    .map(|s| Value::text(s.clone()))
                    .collect(),
            ),
        );
        named.insert(
            "refresh_every_ms".to_string(),
            match self.refresh_every_ms {
                Some(ms) => Value::UnsignedInteger(ms),
                None => Value::Null,
            },
        );
        named.insert(
            "retention_duration_ms".to_string(),
            match self.retention_duration_ms {
                Some(ms) => Value::UnsignedInteger(ms),
                None => Value::Null,
            },
        );
        let (kind, tenant, user, role) = match &self.owner {
            None => (Value::Null, Value::Null, Value::Null, Value::Null),
            Some(MaterializedViewOwner::System) => {
                (Value::text("system"), Value::Null, Value::Null, Value::Null)
            }
            Some(MaterializedViewOwner::Anonymous) => (
                Value::text("anonymous"),
                Value::Null,
                Value::Null,
                Value::Null,
            ),
            Some(MaterializedViewOwner::User(user, role)) => (
                Value::text("user"),
                user.tenant.clone().map_or(Value::Null, Value::text),
                Value::text(user.username.clone()),
                Value::text(role.as_str()),
            ),
        };
        named.insert("owner_kind".to_string(), kind);
        named.insert("owner_tenant".to_string(), tenant);
        named.insert("owner_user".to_string(), user);
        named.insert("owner_role".to_string(), role);
        UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: std::sync::Arc::from(CATALOG_COLLECTION),
                row_id: 0,
            },
            EntityData::Row(RowData {
                columns: Vec::new(),
                named: Some(Box::new(named)),
                schema: None,
            }),
        )
    }
}

/// Decode a stored row back into a descriptor. Returns `None` for
/// rows that are missing the required `name` / `source_sql` columns
/// — boot-time rehydrate logs and continues so a single malformed
/// entry does not block startup.
#[cfg(test)]
fn decode_row(entity: &UnifiedEntity) -> Option<MaterializedViewDescriptor> {
    decode_row_with_schema(entity, None)
}

fn decode_row_with_schema(
    entity: &UnifiedEntity,
    schema: Option<&Vec<String>>,
) -> Option<MaterializedViewDescriptor> {
    let EntityData::Row(row) = &entity.data else {
        return None;
    };
    let name = match field(row, schema, "name")? {
        Value::Text(s) => s.to_string(),
        _ => return None,
    };
    let source_sql = match field(row, schema, "source_sql")? {
        Value::Text(s) => s.to_string(),
        _ => return None,
    };
    let source_collections = match field(row, schema, "source_collections") {
        Some(Value::Array(values)) => values
            .iter()
            .filter_map(|v| match v {
                Value::Text(s) => Some(s.to_string()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    let refresh_every_ms = match field(row, schema, "refresh_every_ms") {
        Some(Value::UnsignedInteger(ms)) => Some(*ms),
        Some(Value::Integer(ms)) if *ms >= 0 => Some(*ms as u64),
        _ => None,
    };
    let retention_duration_ms = match field(row, schema, "retention_duration_ms") {
        Some(Value::UnsignedInteger(ms)) => Some(*ms),
        Some(Value::Integer(ms)) if *ms >= 0 => Some(*ms as u64),
        _ => None,
    };
    let text = |column: &str| match field(row, schema, column) {
        Some(Value::Text(text)) => Some(text.to_string()),
        _ => None,
    };
    let owner = match text("owner_kind").as_deref() {
        Some("system") => Some(MaterializedViewOwner::System),
        Some("anonymous") => Some(MaterializedViewOwner::Anonymous),
        // Anything missing or unknown leaves the view without an owner.
        Some("user") => text("owner_user")
            .zip(text("owner_role").and_then(|role| crate::auth::Role::from_str(&role)))
            .map(|(user, role)| {
                MaterializedViewOwner::User(
                    crate::auth::UserId::from_parts(text("owner_tenant").as_deref(), &user),
                    role,
                )
            }),
        _ => None,
    };
    Some(MaterializedViewDescriptor {
        name,
        source_sql,
        source_collections,
        refresh_every_ms,
        retention_duration_ms,
        owner,
    })
}

/// Persist a descriptor to the catalog collection, replacing any
/// prior rows with the same `name`. Idempotent: re-persisting an
/// existing view (e.g. `CREATE OR REPLACE`) leaves exactly one row
/// behind, so the catalog never accumulates duplicates across
/// repeated definition churn.
pub(crate) fn persist_descriptor(
    store: &crate::storage::unified::UnifiedStore,
    descriptor: &MaterializedViewDescriptor,
) -> RedDBResult<()> {
    // A refresh that is being sent must not find the view without a definition.
    if is_saved(store, descriptor)? {
        return Ok(());
    }
    let _ = store.get_or_create_collection(CATALOG_COLLECTION);
    remove_by_name(store, &descriptor.name)?;
    let entity = descriptor.to_row_entity();
    store
        .insert_auto(CATALOG_COLLECTION, entity)
        .map_err(|err| {
            RedDBError::Internal(format!(
                "persist materialized-view descriptor {}: {err}",
                descriptor.name
            ))
        })?;
    Ok(())
}

/// Remove every row whose `name` column matches `name`. Used on
/// `DROP MATERIALIZED VIEW` and as the first half of
/// [`persist_descriptor`]'s upsert semantics.
pub(crate) fn remove_by_name(
    store: &crate::storage::unified::UnifiedStore,
    name: &str,
) -> RedDBResult<()> {
    remove_rows(store, name, |_, _, _| true)
}

/// Remove the rows for `name` that `remove` picks by their ID, their owner
/// tenant and whether they have an owner at all.
fn remove_rows(
    store: &crate::storage::unified::UnifiedStore,
    name: &str,
    remove: impl Fn(EntityId, Option<&str>, bool) -> bool,
) -> RedDBResult<()> {
    let Some(manager) = store.get_collection(CATALOG_COLLECTION) else {
        return Ok(());
    };
    let mut to_delete: Vec<EntityId> = Vec::new();
    let schema = manager.column_schema();
    manager
        .rows(crate::storage::Versions::All)
        .each(|entity| {
            let EntityData::Row(row) = &entity.data else {
                return true;
            };
            if let Some(Value::Text(stored)) = field(row, schema.as_deref(), "name") {
                let text = |column: &str| match field(row, schema.as_deref(), column) {
                    Some(Value::Text(text)) => Some(text.as_ref()),
                    _ => None,
                };
                let tenant = text("owner_tenant");
                let owned = tenant.is_some() || text("owner_kind").is_some();
                if stored.as_ref() == name && remove(entity.id, tenant, owned) {
                    to_delete.push(entity.id);
                }
            }
            true
        })
        .map_err(|err| {
            RedDBError::Internal(format!("scan materialized-view descriptors: {err}"))
        })?;
    for id in to_delete {
        store.delete(CATALOG_COLLECTION, id).map_err(|err| {
            RedDBError::Internal(format!(
                "delete materialized-view descriptor row for {name}: {err}"
            ))
        })?;
    }
    Ok(())
}

/// Read every persisted descriptor. Returns an empty vector when the
/// catalog collection doesn't exist (fresh datadir / first boot).
pub(crate) fn load_all(
    store: &crate::storage::unified::UnifiedStore,
) -> RedDBResult<Vec<MaterializedViewDescriptor>> {
    let Some(manager) = store.get_collection(CATALOG_COLLECTION) else {
        return Ok(Vec::new());
    };
    let schema = manager.column_schema();
    let mut descriptors = Vec::new();
    manager
        .rows(crate::storage::Versions::All)
        .each(|entity| {
            if let Some(descriptor) = decode_row_with_schema(entity, schema.as_deref()) {
                descriptors.push(descriptor);
            }
            true
        })
        .map_err(|err| {
            RedDBError::Internal(format!("load materialized-view descriptors: {err}"))
        })?;
    Ok(descriptors)
}

/// The definition saved for the view `name`.
pub(crate) fn load(
    store: &crate::storage::unified::UnifiedStore,
    name: &str,
) -> RedDBResult<Option<MaterializedViewDescriptor>> {
    let mut saved = load_all(store)?.into_iter();
    Ok(saved.find(|view| view.name == name))
}

/// The ID of the newest row saved for the view `name`, and the second it was
/// saved in.
pub(crate) fn definition_saved_at(
    store: &crate::storage::unified::UnifiedStore,
    name: &str,
) -> RedDBResult<Option<(EntityId, u64)>> {
    let Some(manager) = store.get_collection(CATALOG_COLLECTION) else {
        return Ok(None);
    };
    let schema = manager.column_schema();
    let mut newest: Option<(EntityId, u64)> = None;
    manager
        .rows(crate::storage::Versions::All)
        .each(|entity| {
            if let EntityData::Row(row) = &entity.data {
                let saved = field(row, schema.as_deref(), "name");
                if matches!(saved, Some(Value::Text(saved)) if saved.as_ref() == name)
                    && newest.is_none_or(|(id, _)| id.raw() < entity.id.raw())
                {
                    newest = Some((entity.id, entity.created_at));
                }
            }
            true
        })
        .map_err(|err| {
            RedDBError::Internal(format!("load materialized-view descriptors: {err}"))
        })?;
    Ok(newest)
}

/// Whether `view` is the one definition saved under its name.
fn is_saved(
    store: &crate::storage::unified::UnifiedStore,
    view: &MaterializedViewDescriptor,
) -> RedDBResult<bool> {
    let saved = load_all(store)?;
    Ok(saved
        .iter()
        .filter(|saved| saved.name == view.name)
        .eq([view]))
}

/// The definition that produced the rows of a refresh. Older versions did not
/// send it.
pub(crate) fn of_refresh(record: &ChangeRecord) -> RedDBResult<Option<MaterializedViewDescriptor>> {
    let Some(view) = record.metadata.as_ref().and_then(|data| data.get("view")) else {
        return Ok(None);
    };
    ::serde_json::from_value(view.clone())
        .map(Some)
        .map_err(|error| {
            RedDBError::Internal(format!(
                "read the definition of materialized view {}: {error}",
                record.collection
            ))
        })
}

/// Whether the rows that a replica holds for `view` can stay. Rows without a
/// saved definition came from an older version, which recorded only their owner.
pub(crate) fn rows_can_stay(
    store: &crate::storage::unified::UnifiedStore,
    view: &MaterializedViewDescriptor,
) -> RedDBResult<bool> {
    if load(store, &view.name)?.is_some() {
        return is_saved(store, view);
    }
    let tenant = view.owner.as_ref().and_then(MaterializedViewOwner::tenant);
    let recorded = view_ownership(store, Some(&[view.name.as_str()]))?;
    Ok(recorded
        .iter()
        .all(|rows| !rows.owned || rows.tenant.as_deref() == tenant))
}

/// Save on a replica the definition of the rows it holds. The new one goes in
/// first, so that the rows always have one.
pub(crate) fn follow_descriptor(
    store: &crate::storage::unified::UnifiedStore,
    view: &MaterializedViewDescriptor,
) -> RedDBResult<()> {
    if is_saved(store, view)? {
        return Ok(());
    }
    let _ = store.get_or_create_collection(CATALOG_COLLECTION);
    let saved = store
        .insert_auto(CATALOG_COLLECTION, view.to_row_entity())
        .map_err(|err| {
            RedDBError::Internal(format!(
                "save the definition of materialized view {}: {err}",
                view.name
            ))
        })?;
    remove_rows(store, &view.name, |id, _, _| id != saved)
}

/// Record on a replica, before the rows of a refresh are applied, that they
/// belong to `tenant`. The previous owner stays recorded too, so until
/// [`follow_descriptor`] or [`forget_other_owners`] nobody else reads either
/// set of rows.
pub(crate) fn record_owner_tenant(
    store: &crate::storage::unified::UnifiedStore,
    name: &str,
    tenant: &str,
) -> RedDBResult<()> {
    let _ = store.get_or_create_collection(CATALOG_COLLECTION);
    if view_ownership(store, Some(&[name]))?
        .iter()
        .any(|view| view.tenant.as_deref() == Some(tenant))
    {
        return Ok(());
    }
    let named = std::collections::HashMap::from([
        ("name".to_string(), Value::text(name)),
        ("owner_tenant".to_string(), Value::text(tenant)),
    ]);
    store
        .insert_auto(
            CATALOG_COLLECTION,
            UnifiedEntity::new(
                EntityId::new(0),
                EntityKind::TableRow {
                    table: std::sync::Arc::from(CATALOG_COLLECTION),
                    row_id: 0,
                },
                EntityData::Row(RowData {
                    columns: Vec::new(),
                    named: Some(Box::new(named)),
                    schema: None,
                }),
            ),
        )
        .map_err(|err| {
            RedDBError::Internal(format!(
                "record the owner of materialized view {name}: {err}"
            ))
        })?;
    Ok(())
}

/// Once the rows of an owner in `tenant` replaced the previous ones, from a
/// refresh without a definition.
pub(crate) fn forget_other_owners(
    store: &crate::storage::unified::UnifiedStore,
    name: &str,
    tenant: Option<&str>,
) -> RedDBResult<()> {
    remove_rows(store, name, |_, recorded, owned| {
        !owned || recorded.is_some() && recorded != tenant
    })
}

/// What the catalog says about the owner of a materialized view.
pub(crate) struct ViewOwnership {
    pub name: String,
    pub tenant: Option<String>,
    /// False when nothing was recorded about the owner.
    pub owned: bool,
}

/// The ownership of the materialized views among `names`, or of all of them.
/// The access gate asks on every statement, so the definitions are not decoded.
pub(crate) fn view_ownership(
    store: &crate::storage::unified::UnifiedStore,
    names: Option<&[&str]>,
) -> RedDBResult<Vec<ViewOwnership>> {
    let Some(manager) = store
        .get_collection(CATALOG_COLLECTION)
        .filter(|manager| manager.count() > 0 && names.is_none_or(|names| !names.is_empty()))
    else {
        return Ok(Vec::new());
    };
    let schema = manager.column_schema();
    let mut found = Vec::new();
    manager
        .rows(crate::storage::Versions::All)
        .each(|entity| {
            let EntityData::Row(row) = &entity.data else {
                return true;
            };
            let text = |column: &str| match field(row, schema.as_deref(), column) {
                Some(Value::Text(text)) => Some(text.as_ref()),
                _ => None,
            };
            if let Some(name) =
                text("name").filter(|name| names.is_none_or(|names| names.contains(name)))
            {
                let tenant = text("owner_tenant").map(str::to_string);
                found.push(ViewOwnership {
                    name: name.to_string(),
                    owned: tenant.is_some() || text("owner_kind").is_some(),
                    tenant,
                });
            }
            true
        })
        .map_err(|err| RedDBError::Internal(format!("scan materialized-view owners: {err}")))?;
    Ok(found)
}

fn field<'a>(row: &'a RowData, schema: Option<&Vec<String>>, name: &str) -> Option<&'a Value> {
    if row.named.is_some() || row.schema.is_some() {
        return row.get_field(name);
    }
    schema
        .and_then(|columns| columns.iter().position(|column| column == name))
        .and_then(|index| row.columns.get(index))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_entity_roundtrips_through_decode() {
        let d = MaterializedViewDescriptor {
            name: "v".into(),
            source_sql: "CREATE MATERIALIZED VIEW v AS SELECT * FROM t".into(),
            source_collections: vec!["t".into(), "u".into()],
            refresh_every_ms: Some(60_000),
            retention_duration_ms: Some(7 * 24 * 3_600_000),
            owner: Some(MaterializedViewOwner::User(
                crate::auth::UserId::from_parts(Some("acme"), "ann"),
                crate::auth::Role::Write,
            )),
        };
        let entity = d.to_row_entity();
        let back = decode_row(&entity).expect("decode");
        assert_eq!(d, back);
    }

    #[test]
    fn null_options_decode_to_none() {
        let d = MaterializedViewDescriptor {
            name: "v".into(),
            source_sql: "CREATE MATERIALIZED VIEW v AS SELECT 1".into(),
            source_collections: vec![],
            refresh_every_ms: None,
            retention_duration_ms: None,
            owner: None,
        };
        let entity = d.to_row_entity();
        let back = decode_row(&entity).expect("decode");
        assert!(back.refresh_every_ms.is_none());
        assert!(back.retention_duration_ms.is_none());
    }
}
