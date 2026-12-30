use super::access_rules::ViewChange;
use super::continuous_materialized_view::{self as materialized_view, MaterializedViewOwner};
use super::execution_context::{
    anonymous_request_active, current_auth_identity, current_auth_principal,
};
use super::*;
use reddb_rql::ast::CreateViewQuery;
use std::collections::BTreeMap;

const DEFINITIONS_KEY: &str = "views.v1";

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub(super) struct SavedView {
    sql: String,
    owner: Option<MaterializedViewOwner>,
}

impl RedDBRuntime {
    pub(super) fn define_view(&self, view: &CreateViewQuery, sql: &str) -> RedDBResult<()> {
        if !read(&view.name, sql).is_some_and(|saved| same_body(&saved.query, &view.query)) {
            return Err(RedDBError::Query(format!(
                "view {} differs from its CREATE VIEW statement",
                view.name
            )));
        }
        let replaced = self.inner.views.read().get(&view.name).cloned();
        if replaced.is_some_and(|view| view.materialized) {
            self.forget_materialized_view(&view.name)?;
        }
        let saved = SavedView {
            sql: sql.to_string(),
            owner: self.creator_of_a_view(),
        };
        self.change_saved_view(&view.name, ViewChange::Defined(saved))?;
        self.inner
            .views
            .write()
            .insert(view.name.clone(), Arc::new(view.clone()));
        Ok(())
    }

    pub(super) fn forget_saved_view(&self, name: &str) -> RedDBResult<bool> {
        let saved = stored(&self.db().store())?.contains_key(name);
        if saved {
            self.change_saved_view(name, ViewChange::Dropped)?;
        }
        Ok(saved)
    }

    pub(super) fn forget_materialized_view(&self, name: &str) -> RedDBResult<()> {
        self.inner.materialized_views.write().remove(name);
        if self.holds_rows_of_a_view(name)? {
            self.drop_materialized_view_backing(name)?;
        }
        materialized_view::remove_by_name(&self.db().store(), name)
    }

    fn creator_of_a_view(&self) -> Option<MaterializedViewOwner> {
        self.authentication_enabled()?;
        match current_auth_identity() {
            Some((_, role)) => {
                current_auth_principal().map(|user| MaterializedViewOwner::User(user, role))
            }
            None if anonymous_request_active() => Some(MaterializedViewOwner::Anonymous),
            None => Some(MaterializedViewOwner::System),
        }
    }

    pub(super) fn load_saved_views(&self) {
        let views = stored(&self.db().store()).unwrap_or_else(|error| {
            report("red.storage.metadata", error.to_string());
            BTreeMap::new()
        });
        for (name, view) in views {
            self.use_saved_view(&name, &view);
        }
    }

    fn use_saved_view(&self, name: &str, view: &SavedView) {
        let Some(definition) = read(name, &view.sql) else {
            return report(name, format!("the definition of view {name} is unreadable"));
        };
        let mut views = self.inner.views.write();
        if views.get(name).is_some_and(|view| view.materialized)
            || self.db().store().get_collection(name).is_some()
        {
            drop(views);
            return report(
                name,
                format!("view {name} is not used: a collection has its name"),
            );
        }
        views.insert(name.to_string(), Arc::new(definition));
    }
}

fn read(name: &str, sql: &str) -> Option<CreateViewQuery> {
    let rewritten = red_schema::rewrite_virtual_names(sql);
    let sql = rewritten.as_deref().unwrap_or(sql);
    match reddb_rql::parser::parse_stored(sql).ok()?.0.query {
        QueryExpr::CreateView(view) if view.name == name && !view.materialized => Some(view),
        _ => None,
    }
}

fn same_body(left: &QueryExpr, right: &QueryExpr) -> bool {
    super::masking_writes::same_body(left, right)
}

fn report(collection: &str, detail: String) {
    crate::telemetry::operator_event::OperatorEvent::SchemaCorruption {
        collection: collection.to_string(),
        detail,
    }
    .emit_global();
}

fn stored(store: &crate::storage::UnifiedStore) -> RedDBResult<BTreeMap<String, SavedView>> {
    let unreadable = || RedDBError::Internal("the saved views are unreadable".into());
    match store.try_get_storage_metadata(DEFINITIONS_KEY)? {
        None | Some(Value::Null) => Ok(BTreeMap::new()),
        Some(Value::Text(views)) => ::serde_json::from_str(&views).map_err(|_| unreadable()),
        _ => Err(unreadable()),
    }
}

pub(super) fn save(
    store: &crate::storage::UnifiedStore,
    name: &str,
    change: &ViewChange,
) -> RedDBResult<()> {
    let mut views = stored(store)?;
    match change {
        ViewChange::Defined(view) => views.insert(name.to_string(), view.clone()),
        ViewChange::Dropped => views.remove(name),
    };
    let views =
        ::serde_json::to_string(&views).map_err(|error| RedDBError::Internal(error.to_string()))?;
    store.try_set_storage_metadata(DEFINITIONS_KEY, &crate::serde_json::Value::String(views))?;
    store.sync_control_metadata()?;
    Ok(())
}

pub(super) fn follow(
    store: &crate::storage::UnifiedStore,
    runtime: Option<&RedDBRuntime>,
    name: &str,
    change: &ViewChange,
) -> RedDBResult<()> {
    let _publication = store.vault_publication_lock.lock();
    save(store, name, change)?;
    let Some(runtime) = runtime else {
        return Ok(());
    };
    let mut views = runtime.inner.views.write();
    if views.get(name).is_some_and(|view| !view.materialized) {
        views.remove(name);
    }
    drop(views);
    if let ViewChange::Defined(view) = change {
        runtime.use_saved_view(name, view);
    }
    Ok(())
}
