use super::*;
use crate::auth::{policies, Role};
use crate::runtime::execution_context::VISITOR_GROUP;
use crate::runtime::lock_manager::LockMode;
use crate::runtime::locking::{LockerGuard, Resource as LockResource};
use ::serde_json::{json, Value as Json};
use reddb_engine::catalog::enforcement::resolved_uniqueness_rules;

const CATALOG_KEY: &str = "rest.resources";

impl RedDBServer {
    pub(crate) fn manage_rest_publication(
        &self,
        name: &str,
        request: &super::super::route_catalog::RouteRequest<'_>,
    ) -> HttpResponse {
        let result = (|| {
            let caller =
                current_auth_principal().ok_or_else(|| json_error(401, "Session required"))?;
            if caller.tenant.is_some() || !matches!(current_auth_identity(), Some((_, Role::Admin)))
            {
                return Err(json_error(403, "A platform administrator is required"));
            }
            if !ident(name) || name.starts_with('_') || name.eq_ignore_ascii_case("red") {
                return Err(bad());
            }
            let opts = args(request.query)?;
            if request.method == "GET" {
                self.runtime
                    .check_config_read_privilege()
                    .map_err(|_| json_error(403, "forbidden"))?;
                if opts.keys().any(|k| k != "tenant") || !request.body.is_empty() {
                    return Err(bad());
                }
                return self.describe_publication(name, opts.get("tenant").map(String::as_str));
            }
            if !opts.is_empty() {
                return Err(bad());
            }
            let rt = &self.runtime;
            rt.check_managed_config_write_for_set_config(CATALOG_KEY)
                .and_then(|_| rt.check_config_write_privilege(CATALOG_KEY))
                .map_err(|_| json_error(403, "forbidden"))?;
            rt.check_write(crate::runtime::write_gate::WriteKind::Ddl)
                .map_err(|_| json_error(503, "A writable database is required"))?;
            // Use the same hierarchy as visitor writes. This serializes grants,
            // revocations and replacements for one table across server handles.
            let mut locks = LockerGuard::new(rt.lock_manager());
            for (resource, mode) in [
                (LockResource::Global, LockMode::IntentExclusive),
                (LockResource::Catalog, LockMode::Shared),
                (
                    LockResource::Collection(name.to_owned()),
                    LockMode::Exclusive,
                ),
            ] {
                locks.acquire(resource, mode).map_err(|_| config_error())?;
            }
            if matches!(
                request.matched.spec.id,
                "admin.rest.allow_visitor" | "admin.rest.revoke_visitor"
            ) {
                return self.manage_visitor(name, request);
            }
            let replacement = match request.method {
                "PUT" if request.body.len() > MAX_BODY_BYTES => {
                    return Err(json_error(413, "Publication too large"))
                }
                "PUT" => serde_json::from_slice::<Json>(request.body).map_err(|_| bad())?,
                _ => return Err(bad()),
            };
            self.update_publication(name, Some(&replacement))?;
            rt.audit_log().record(
                "rest/publication",
                &caller.username,
                name,
                request.method,
                JsonValue::Null,
            );
            Ok(empty(204))
        })();
        result
            .unwrap_or_else(|e| e)
            .with_header("cache-control", http::HeaderValue::from_static("no-store"))
    }

    fn manage_visitor(
        &self,
        name: &str,
        request: &super::super::route_catalog::RouteRequest<'_>,
    ) -> Result<HttpResponse> {
        let rt = &self.runtime;
        if !request.body.is_empty() {
            return Err(bad());
        }
        let id = format!("rest_visitor_insert_{name}");
        let action = if request.method == "PUT" {
            "policy:attach"
        } else {
            "policy:detach"
        };
        if let Some(err) = self.authorize_policy_mutation(request.headers, action, &id) {
            return Err(err);
        }
        if request.method == "PUT" {
            if let Some(err) = self.authorize_policy_mutation(request.headers, "policy:put", &id) {
                return Err(err);
            }
            let auth = rt.auth_store().ok_or_else(config_error)?;
            if !auth.is_enabled()
                || !auth.config().require_auth
                || !auth.iam_authorization_enabled()
            {
                return Err(json_error(422, "Enable required authentication and configure native IAM before allowing visitors"));
            }
            let catalog = self.rest_publications.snapshot(rt)?;
            if catalog
                .get(name)
                .and_then(|s| s.visitor_insert.as_ref())
                .is_none()
            {
                return Err(json_error(422, "Publish the visitor intake relation first"));
            }
            validate_table(rt, &catalog, name)?;
            let rule = json!({"id":id,"version":1,"statements":[{"effect":"allow","actions":["insert"],
                "resources":[format!("table:{name}")],"condition":{"tenant_match":true}}]});
            let policy =
                policies::Policy::from_json_str(&rule.to_string()).map_err(|_| config_error())?;
            auth.ensure_rest_insert_policy(policy)
                .map_err(|e| json_error(409, e.to_string()))?;
            return Ok(self.handle_iam_attach_group(request.headers, VISITOR_GROUP, &id));
        }
        self.update_publication(name, None)?;
        Ok(self.handle_iam_detach_group(request.headers, VISITOR_GROUP, &id))
    }

    fn update_publication(&self, name: &str, replacement: Option<&Json>) -> Result<()> {
        let rt = &self.runtime;
        let db = rt.db();
        let store = db.store();
        for _ in 0..8 {
            let before = config(rt, CATALOG_KEY)?;
            let mut catalog: BTreeMap<String, Json> = match &before {
                None => BTreeMap::new(),
                Some(Value::Text(raw)) if raw.len() <= 256 * 1024 => {
                    serde_json::from_str(raw).map_err(|_| config_error())?
                }
                _ => return Err(config_error()),
            };
            if let Some(value) = replacement {
                let mut value = value.clone();
                if let (Some(fields), None, Some(contract)) = (
                    value.get("fields").and_then(Json::as_array),
                    value.get("key"),
                    db.collection_contract_arc(name),
                ) {
                    let mut primary = contract.declared_columns.iter().filter(|c| c.primary_key);
                    if let (Some(column), None) = (primary.next(), primary.next()) {
                        if fields.iter().any(|f| f.as_str() == Some(&column.name)) {
                            value["key"] = json!(column.name);
                        }
                    }
                }
                catalog.insert(name.to_owned(), value);
            } else {
                catalog
                    .get_mut(name)
                    .ok_or_else(missing)?
                    .as_object_mut()
                    .ok_or_else(config_error)?
                    .remove("visitor_insert");
            }
            let encoded = serde_json::to_string(&catalog).map_err(|_| config_error())?;
            if encoded.len() > 256 * 1024 {
                return Err(json_error(413, "Publication catalog too large"));
            }
            let parsed: Catalog = serde_json::from_str(&encoded)
                .map_err(|e| json_error(422, format!("Invalid publication: {e}")))?;
            for (collection, spec) in &parsed {
                spec.validate(collection).map_err(|_| {
                    json_error(
                        422,
                        format!("Invalid fields or operations for {collection}"),
                    )
                })?;
            }
            if replacement.is_some() {
                validate_table(rt, &parsed, name)?;
            }
            // SET CONFIG uses this same reentrant store lock. Only compare and
            // persist under it; schema validation does not hold the storage lock.
            let guard = store.vault_publication_lock.lock();
            if config(rt, CATALOG_KEY)? != before {
                continue;
            }
            store
                .try_set_config_tree(CATALOG_KEY, &JsonValue::String(encoded))
                .map_err(|_| config_error())?;
            drop(guard);
            rt.invalidate_result_cache();
            return Ok(());
        }
        Err(json_error(409, "Publication changed concurrently; retry"))
    }

    fn describe_publication(&self, name: &str, tenant: Option<&str>) -> Result<HttpResponse> {
        let rt = &self.runtime;
        let catalog = self.rest_publications.snapshot(rt)?;
        let spec = catalog.get(name).ok_or_else(missing)?;
        let enabled = matches!(config(rt, "rest.enabled")?, Some(Value::Boolean(true)));
        let mut doc = json!({
            "collection": name, "enabled": enabled, "key": spec.key,
            "fields": spec.fields, "insert": spec.insert, "update": spec.update, "delete": spec.delete,
            "relations": spec.relations.keys().collect::<Vec<_>>(),
            "visitor_read": "denied", "visitor_insert": null
        });
        if spec.queue_group.is_some() || spec.cache_namespace.is_some() {
            doc["queue_group"] = json!(spec.queue_group);
            doc["cache_namespace"] = json!(spec.cache_namespace);
        }
        if let Some(v) = &spec.visitor_insert {
            let rel = &spec.relations[&v.relation];
            let store = rt.auth_store().ok_or_else(config_error)?;
            let attached = store.group_policies(VISITOR_GROUP);
            let checks = rt.matching_rls_policies(
                name,
                Some("visitor"),
                reddb_rql::ast::PolicyAction::Insert,
            );
            let schema_valid = validate_visitor(rt, &catalog, name, spec, rel, v).is_ok();
            let (status, reason) = if !enabled {
                ("denied", "REST is disabled for this database".to_owned())
            } else if !schema_valid {
                (
                    "denied",
                    "The intake schema or its uniqueness constraints have changed".to_owned(),
                )
            } else if !store.config().require_auth
                || !store.is_enabled()
                || !store.iam_authorization_enabled()
            {
                (
                    "denied",
                    "Visitor intake requires native IAM and required authentication".to_owned(),
                )
            } else if attached.is_empty() {
                (
                    "denied",
                    "The visitor group has no attached policies".to_owned(),
                )
            } else if rt.is_rls_enabled(name) && checks.is_empty() {
                ("denied", "No row policy allows visitor inserts".to_owned())
            } else if let Some(tenant) = tenant {
                let resource =
                    policies::ResourceRef::new("table", name).with_tenant(tenant.to_owned());
                let ctx = crate::runtime::authz::policy_columns::runtime_iam_context(
                    Role::Write,
                    Some(tenant),
                );
                let rules: Vec<_> = attached.iter().map(AsRef::as_ref).collect();
                match policies::evaluate(&rules, "insert", &resource, &ctx) {
                    policies::Decision::Allow { matched_policy_id, .. } => ("conditional",format!("Allowed by {matched_policy_id}, subject to the form and row conditions")),
                    policies::Decision::Deny { matched_policy_id, .. } => ("denied",format!("Denied by {matched_policy_id}")),
                    _ => ("denied","No visitor policy allows insert for this tenant".to_owned()),
                }
            } else {
                (
                    "tenant required for IAM evaluation",
                    "Use --tenant to evaluate IAM for a tenant".to_owned(),
                )
            };
            doc["visitor_insert"] = json!({
                "status": status, "reason": reason, "fields": spec.insert,
                "relation": format!("{name}.{} -> {}.{}", rel.local, rel.target, rel.foreign),
                "tenant_from": rt.tenant_column(&rel.target).map(|col| format!("{}.{col}", rel.target)),
                "open_field": format!("{}.{}", rel.target, v.open_field),
                "deduplicate_by": v.deduplicate_by, "receipt": "201 (empty), including duplicates",
                "tenant": tenant, "row_security": rt.is_rls_enabled(name),
                "row_conditions": checks.iter().map(crate::runtime::render_filter_for_catalog).collect::<Vec<_>>()
            });
        }
        Ok(HttpResponse {
            body: doc.to_string().into(),
            ..empty(200)
        })
    }
}

fn validate_table(rt: &RedDBRuntime, catalog: &Catalog, name: &str) -> Result<()> {
    let spec = &catalog[name];
    let db = rt.db();
    let table = db
        .collection_contract_arc(name)
        .ok_or_else(|| json_error(422, format!("Unknown collection {name}")))?;
    if table.declared_model != crate::catalog::CollectionModel::Table
        || spec.queue_group.is_some()
        || spec.time.is_some()
        || spec.cache_namespace.is_some()
    {
        return Err(json_error(
            422,
            "Individual publication currently supports tables",
        ));
    }
    for field in &spec.fields {
        if !table.declared_columns.iter().any(|col| &col.name == field) {
            return Err(json_error(422, format!("Unknown field {name}.{field}")));
        }
    }
    for fields in [&spec.fields, &spec.insert, &spec.update] {
        let unique: std::collections::BTreeSet<_> = fields.iter().collect();
        if unique.len() != fields.len() {
            return Err(json_error(422, "A field is listed more than once"));
        }
    }
    if let Some(key) = &spec.key {
        if !resolved_uniqueness_rules(&table)
            .iter()
            .any(|r| r.columns.as_slice() == std::slice::from_ref(key))
        {
            return Err(json_error(
                422,
                format!("{name}.{key} needs a declared unique key"),
            ));
        }
    } else if spec.delete || !spec.update.is_empty() {
        return Err(json_error(
            422,
            "Item mutations require a unique public key",
        ));
    }
    for (source, other) in catalog {
        for (alias, rel) in &other.relations {
            if source != name && rel.target != name {
                continue;
            }
            read::target(catalog, rel).map_err(|_| {
                json_error(
                    422,
                    format!("Publish the target and field for {source}.{alias} first"),
                )
            })?;
            if rel.one {
                let target = db.collection_contract_arc(&rel.target).ok_or_else(|| {
                    json_error(422, format!("Unknown target for {source}.{alias}"))
                })?;
                if target.declared_model == crate::catalog::CollectionModel::Table
                    && !resolved_uniqueness_rules(&target)
                        .iter()
                        .any(|rule| rule.columns.as_slice() == std::slice::from_ref(&rel.foreign))
                {
                    return Err(json_error(
                        422,
                        format!(
                            "To-one relation {source}.{alias} requires unique {}.{}",
                            rel.target, rel.foreign
                        ),
                    ));
                }
            }
            if let Some([bridge, left, right]) = &rel.via {
                let contract = db
                    .collection_contract_arc(bridge)
                    .ok_or_else(|| json_error(422, format!("Unknown bridge {bridge}")))?;
                for field in [left, right] {
                    if !contract.declared_columns.iter().any(|c| &c.name == field) {
                        return Err(json_error(
                            422,
                            format!("Unknown bridge field {bridge}.{field}"),
                        ));
                    }
                }
            }
            if let Some(v) = other
                .visitor_insert
                .as_ref()
                .filter(|v| &v.relation == alias)
            {
                validate_visitor(rt, catalog, source, other, rel, v)?;
            }
        }
    }
    Ok(())
}

fn validate_visitor(
    rt: &RedDBRuntime,
    catalog: &Catalog,
    source: &str,
    spec: &Resource,
    rel: &Relation,
    v: &visitor::Publication,
) -> Result<()> {
    let parent = rt
        .db()
        .collection_contract_arc(&rel.target)
        .ok_or_else(config_error)?;
    if catalog
        .get(&rel.target)
        .and_then(|parent| parent.key.as_deref())
        != Some(rel.foreign.as_str())
        || rt.tenant_column(&rel.target).is_none()
        || !parent.declared_columns.iter().any(|c| {
            c.name == v.open_field
                && matches!(
                    c.data_type.to_ascii_uppercase().as_str(),
                    "BOOL" | "BOOLEAN"
                )
        })
    {
        return Err(json_error(
            422,
            "Visitor intake requires a tenanted parent, its public key and a boolean open field",
        ));
    }
    visitor::visitor_conflict_columns(rt, source, spec, rel, &v.deduplicate_by).map_err(|_| {
        json_error(
            422,
            format!("Check tenancy and UNIQUE constraints for {source} visitor intake"),
        )
    })?;
    Ok(())
}
