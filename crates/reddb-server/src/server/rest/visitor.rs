use super::*;
use crate::application::collection_contract_enforcer::{
    row_constraint_lock, CollectionContractWriteEnforcer,
};
use crate::auth::{Role, UserId};
use crate::runtime::execution_context::{
    entity_visible_with_context, VisitorInsert, VISITOR_GROUP,
};
use crate::runtime::lock_manager::LockMode;
use crate::runtime::locking::{LockerGuard, Resource as LockResource};
use crate::server::request_identity::RequestIdentityGuard;
use reddb_engine::catalog::enforcement::{resolved_uniqueness_rules, uniqueness_columns_match};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Publication {
    pub(super) relation: String,
    pub(super) open_field: String,
    pub(super) deduplicate_by: String,
}

impl Publication {
    pub(super) fn validate(&self, name: &str, spec: &Resource) -> Result<()> {
        let rel = spec
            .relations
            .get(&self.relation)
            .ok_or_else(config_error)?;
        if !rel.one
            || rel.via.is_some()
            || rel.target == name
            || !ident(&self.open_field)
            || !spec.generate_key
            || spec.nested_only
            || spec.cache_namespace.is_some()
            || spec.queue_group.is_some()
            || spec.time.is_some()
            || !spec.insert.contains(&rel.local)
            || !spec.insert.contains(&self.deduplicate_by)
            || self.deduplicate_by == rel.local
        {
            return Err(config_error());
        }
        Ok(())
    }
}

impl RedDBServer {
    pub(super) fn visitor_insert(
        &self,
        request: &super::route_catalog::RouteRequest<'_>,
    ) -> Result<HttpResponse> {
        let rt = &self.runtime;
        let unauthorized = || json_error(401, "Session required");
        let name = request
            .path
            .strip_prefix("/rest/v1/")
            .ok_or_else(unauthorized)?;
        let store = rt
            .auth_store()
            .filter(|s| s.is_enabled() && s.config().require_auth)
            .ok_or_else(unauthorized)?;
        if !matches!(config(rt, "rest.enabled")?, Some(Value::Boolean(true))) {
            return Err(unauthorized());
        }
        let catalog = self.rest_publications.snapshot(rt)?;
        let spec = catalog.get(name).ok_or_else(unauthorized)?;
        let visitor = spec.visitor_insert.as_ref().ok_or_else(unauthorized)?;
        self.charge_visitor_request(name, request.headers)?;
        let forbidden = || json_error(403, "forbidden");
        if !store.iam_authorization_enabled() || store.group_policies(VISITOR_GROUP).is_empty() {
            return Err(forbidden());
        }
        if !args(request.query)?.is_empty() {
            return Err(bad());
        }
        if request.body.len() > MAX_BODY_BYTES {
            return Err(json_error(413, "Body too large"));
        }
        let JsonValue::Object(input) = crate::json::from_slice(request.body).map_err(|_| bad())?
        else {
            return Err(bad());
        };
        if input.len() != spec.insert.len() || !spec.insert.iter().all(|c| input.contains_key(c)) {
            return Err(invalid());
        }
        let rel = &spec.relations[&visitor.relation];
        let form_id = input[&rel.local]
            .as_str()
            .filter(|s| valid_segment(s))
            .ok_or_else(invalid)?;
        if input[&visitor.deduplicate_by]
            .as_str()
            .is_none_or(str::is_empty)
        {
            return Err(invalid());
        }
        let parent = catalog.get(&rel.target).ok_or_else(config_error)?;
        if parent.key.as_deref() != Some(&rel.foreign) {
            return Err(config_error());
        }
        // A visitor submission is one autocommit operation. Its lookup and
        // write cannot borrow another HTTP or embedded client's transaction.
        let connection = rt.acquire_wire_connection().map_err(|_| config_error())?;
        let _visitor = VisitorInsert::enter(name, connection.id());

        // Keep schema and parent ownership stable through admission of the child.
        let mut locks = LockerGuard::new(rt.lock_manager());
        for (resource, mode) in [
            (LockResource::Global, LockMode::IntentExclusive),
            (LockResource::Catalog, LockMode::Shared),
            (
                LockResource::Collection(rel.target.clone()),
                LockMode::Shared,
            ),
            (
                LockResource::Collection(name.to_owned()),
                LockMode::IntentExclusive,
            ),
        ] {
            locks.acquire(resource, mode).map_err(|_| config_error())?;
        }
        let parent_lock = row_constraint_lock(rt, &rel.target).ok_or_else(config_error)?;
        let _parent = parent_lock.lock();
        let dedup = visitor_conflict_columns(rt, name, spec, rel, &visitor.deduplicate_by)?;
        let tenant = visitor_form_tenant(rt, rel, form_id, &visitor.open_field)?;
        let principal = UserId::scoped(tenant.to_string(), VISITOR_GROUP);
        let _identity = RequestIdentityGuard::install(Some((principal.clone(), Role::Write)));
        let resource =
            crate::auth::policies::ResourceRef::new("table", name).with_tenant(tenant.to_string());
        let ctx = crate::runtime::authz::policy_columns::runtime_iam_context(
            Role::Write,
            &principal,
            Some(&tenant),
        );
        if !store.check_policy_authz(&principal, "insert", &resource, &ctx) {
            return Err(forbidden());
        }
        write::insert_row(rt, name, spec, input, Some(&dedup)).map_err(|error| match error.status {
            403 => forbidden(),
            400 | 409 | 422 => invalid(),
            _ => config_error(),
        })
    }
}

pub(super) fn visitor_conflict_columns(
    rt: &RedDBRuntime,
    name: &str,
    spec: &Resource,
    rel: &Relation,
    deduplicate_by: &str,
) -> Result<[String; 3]> {
    let db = rt.db();
    let parent_key = std::slice::from_ref(&rel.foreign);
    let table_rules = |collection: &str| {
        db.collection_contract_arc(collection)
            .filter(|c| c.declared_model == crate::catalog::CollectionModel::TABLE)
            .map(|c| resolved_uniqueness_rules(&c))
            .ok_or_else(config_error)
    };
    let child_org = rt
        .tenant_column(name)
        .filter(|c| ident(c))
        .ok_or_else(config_error)?;
    let dedup = [
        child_org.clone(),
        rel.local.clone(),
        deduplicate_by.to_owned(),
    ];
    let key = spec.key.as_ref().ok_or_else(config_error)?;
    // Another UNIQUE key could make a receipt depend on a different form's data.
    let safe_unique = |columns: &[String]| {
        let contains = |field: &str| columns.iter().any(|c| c.eq_ignore_ascii_case(field));
        contains(key) || dedup.iter().all(|field| contains(field))
    };
    let rules = table_rules(name)?;
    if spec
        .insert
        .iter()
        .any(|c| c.eq_ignore_ascii_case(&child_org) || c.eq_ignore_ascii_case(key))
        || !table_rules(&rel.target)?
            .iter()
            .any(|r| uniqueness_columns_match(&r.columns, parent_key))
        || !rules
            .iter()
            .any(|r| uniqueness_columns_match(&r.columns, &dedup))
        || rules.iter().any(|r| !safe_unique(&r.columns))
        || rt
            .index_store_ref()
            .unique_indexes(name)
            .iter()
            .any(|i| !safe_unique(&i.columns))
    {
        return Err(config_error());
    }

    Ok(dedup)
}

fn visitor_form_tenant(
    rt: &RedDBRuntime,
    rel: &Relation,
    form_id: &str,
    open_field: &str,
) -> Result<String> {
    let db = rt.db();
    let parent_key = std::slice::from_ref(&rel.foreign);
    let parent_org = rt
        .tenant_column(&rel.target)
        .filter(|c| ident(c))
        .ok_or_else(config_error)?;
    // A server-owned routing lookup. Only a committed, live row with the
    // declared unique key and explicit open flag may supply the tenant.
    let form_value = Value::text(form_id);
    let id = CollectionContractWriteEnforcer::new(rt, &db, &rel.target)
        .row_uniqueness_conflict_id(
            &[(rel.foreign.clone(), form_value.clone())],
            Some(parent_key),
        )
        .map_err(|_| config_error())?
        .ok_or_else(missing)?;
    let (snapshot, _retained) = rt.native_read_snapshot().map_err(|_| config_error())?;
    let manager = db
        .store()
        .get_collection(&rel.target)
        .ok_or_else(config_error)?;
    let budget = usize::try_from(rt.memory_budget().resolved_bytes / 16)
        .unwrap_or(usize::MAX)
        .clamp(1, 16 * 1024 * 1024);
    let mut entity = manager
        .try_get(id, budget)
        .map_err(|_| config_error())?
        .ok_or_else(missing)?;
    manager.restore_owned_row_schemas(std::iter::once(&mut entity));
    if !entity_visible_with_context(Some(&snapshot), &entity)
        || db
            .try_entity_expired_at(&rel.target, &entity, crate::auth::now_ms() as u64)
            .map_err(|_| config_error())?
    {
        return Err(missing());
    }
    let row = entity.data.as_row().ok_or_else(missing)?;
    if row.get_field(&rel.foreign) != Some(&form_value)
        || row.get_field(open_field) != Some(&Value::Boolean(true))
    {
        return Err(missing());
    }
    let Some(Value::Text(tenant)) = row.get_field(&parent_org) else {
        return Err(missing());
    };
    if tenant.is_empty() {
        return Err(missing());
    }
    Ok(tenant.to_string())
}
