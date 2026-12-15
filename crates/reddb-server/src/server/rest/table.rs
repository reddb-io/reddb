use super::*;
use reddb_engine::catalog::enforcement::resolved_uniqueness_rules;

pub(super) fn validate_table(rt: &RedDBRuntime, catalog: &Catalog, name: &str) -> Result<()> {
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
            #[cfg(not(target_os = "wasi"))]
            if let Some(v) = other
                .visitor_insert
                .as_ref()
                .filter(|v| &v.relation == alias)
            {
                admin::validate_visitor(rt, catalog, source, other, rel, v)?;
            }
        }
    }
    Ok(())
}
