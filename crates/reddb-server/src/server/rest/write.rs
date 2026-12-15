use super::*;

fn return_preference(headers: &Args) -> Result<Option<&str>> {
    let mut wanted = None;
    for pair in headers.get("prefer").into_iter().flat_map(|s| s.split(',')) {
        if let Some((name, value)) = pair.trim().split_once('=') {
            if name.eq_ignore_ascii_case("return") {
                if wanted.is_some() {
                    return Err(bad());
                }
                wanted = Some(if value.eq_ignore_ascii_case("minimal") {
                    "minimal"
                } else if value.eq_ignore_ascii_case("representation") {
                    "representation"
                } else {
                    return Err(bad());
                });
            }
        }
    }
    Ok(wanted)
}

// A mutable item route must identify at most one engine row even when an
// operator publishes a non-unique field or changes the collection schema.
fn mutation_key<'a>(
    rt: &RedDBRuntime,
    name: &str,
    spec: &'a Resource,
    id: &str,
) -> Result<(&'a str, JsonValue)> {
    use reddb_types::DataType;
    let key = spec.key.as_deref().ok_or_else(config_error)?;
    let db = rt.db();
    let contract = db.collection_contract_arc(name).ok_or_else(missing)?;
    let unique = reddb_engine::catalog::enforcement::resolved_uniqueness_rules(&contract)
        .iter()
        .any(|rule| rule.columns.as_slice() == [key]);
    if !unique {
        return Err(config_error());
    }
    // Mutation predicates compare typed values. Keep numeric-looking text keys
    // intact, but bind integer path segments as integers on integer columns.
    let kind = contract
        .declared_columns
        .iter()
        .find(|column| column.name == *key)
        .and_then(|column| DataType::from_sql_name(&column.data_type));
    let value = match kind {
        Some(DataType::Integer | DataType::BigInt) => {
            JsonValue::Integer(id.parse().map_err(|_| missing())?)
        }
        _ => JsonValue::String(id.into()),
    };
    Ok((key, value))
}

pub(super) fn mutate(
    rt: &RedDBRuntime,
    method: &str,
    name: &str,
    spec: &Resource,
    path: &[&str],
    body: &[u8],
    headers: &Args,
) -> Result<HttpResponse> {
    let input = if body.is_empty() {
        Row::new()
    } else {
        match crate::json::from_slice(body).map_err(|_| bad())? {
            JsonValue::Object(o) => o,
            _ => return Err(bad()),
        }
    };
    match (method, path) {
        ("POST", []) if !spec.insert.is_empty() => {
            if input.len() != spec.insert.len()
                || spec.insert.iter().any(|k| !input.contains_key(k))
            {
                return Err(invalid());
            }
            insert_row(rt, name, spec, input, None)
        }
        ("PATCH", [id]) if !spec.update.is_empty() => {
            let (key, value) = mutation_key(rt, name, spec, id)?;
            if input.is_empty() || input.keys().any(|k| !spec.update.contains(k)) {
                return Err(invalid());
            }
            let (cols, mut vals): (Vec<_>, Vec<_>) = input.into_iter().unzip();
            let assignments = cols
                .iter()
                .enumerate()
                .map(|(i, k)| format!("{k}=${}", i + 1))
                .collect::<Vec<_>>();
            vals.push(value);
            let sql = format!(
                "UPDATE {name} SET {} WHERE {key}=${}",
                assignments.join(","),
                vals.len()
            );
            if execute(rt, sql, &vals)?.affected_rows == 0 {
                return Err(missing());
            }
            Ok(empty(204))
        }
        ("DELETE", [id]) if spec.delete => {
            let (key, value) = mutation_key(rt, name, spec, id)?;
            if !input.is_empty() {
                return Err(invalid());
            }
            let preference = return_preference(headers)?;
            let representation = preference == Some("representation");
            let res = if representation {
                item(rt, name, spec, id)?;
                // DELETE RETURNING uses the original SQL for its pre-image read.
                // The path parser admits only bounded ASCII application keys.
                let literal = match value {
                    JsonValue::Integer(n) => n.to_string(),
                    _ => format!("'{id}'"),
                };
                let sql = format!(
                    "DELETE FROM {name} WHERE {key}={literal} RETURNING {}",
                    spec.fields.join(",")
                );
                let row = run(rt, sql, &[])?.pop().ok_or_else(missing)?;
                json_response(200, JsonValue::Object(row))
            } else {
                let sql = format!("DELETE FROM {name} WHERE {key}=$1");
                if execute(rt, sql, &[value])?.affected_rows == 0 {
                    return Err(missing());
                }
                empty(204)
            };
            if let Some(pref) = preference {
                header(res, "preference-applied", &format!("return={pref}"))
            } else {
                Ok(res)
            }
        }
        _ => Err(json_error(405, "Unsupported operation")),
    }
}

pub(super) fn insert_row(
    rt: &RedDBRuntime,
    name: &str,
    spec: &Resource,
    mut input: Row,
    deduplicate: Option<&[String]>,
) -> Result<HttpResponse> {
    if spec.generate_key {
        input.insert(
            spec.key.clone().ok_or_else(config_error)?,
            JsonValue::String(crate::crypto::uuid::Uuid::new_v4().to_string()),
        );
    }
    let (cols, values): (Vec<_>, Vec<_>) = input.into_iter().unzip();
    let binds: Vec<_> = (1..=cols.len()).map(|i| format!("${i}")).collect();
    let mut sql = format!(
        "INSERT INTO {name} ({}) VALUES ({})",
        cols.join(","),
        binds.join(",")
    );
    if let Some(columns) = deduplicate {
        sql.push_str(&format!(" ON CONFLICT ({}) DO NOTHING", columns.join(",")));
    }
    execute(rt, sql, &values)?;
    Ok(empty(201))
}

#[cfg(not(target_os = "wasi"))]
pub(super) fn queue(
    rt: &RedDBRuntime,
    user: &crate::auth::UserId,
    name: &str,
    group: &str,
    method: &str,
    path: &[&str],
    opts: &Args,
    body: &[u8],
) -> Result<HttpResponse> {
    if method != "POST" {
        return Err(json_error(405, "Use POST for a queue operation"));
    }
    if !opts.is_empty()
        || !(body.is_empty()
            || matches!(crate::json::from_slice(body),Ok(JsonValue::Object(o)) if o.is_empty()))
    {
        return Err(bad());
    }
    let tenant = user
        .tenant
        .as_deref()
        .filter(|s| ident(s) && !s.contains("__"))
        .ok_or_else(|| json_error(403, "Tenant queue unavailable"))?;
    if name.contains("__") {
        return Err(config_error());
    }
    let queue = format!("{tenant}__{name}");
    let sql = match path {
        ["deliveries"] => format!("QUEUE READ {queue} GROUP {group} CONSUMER rest COUNT 1"),
        ["deliveries", id, "ack"] if id.len() <= 20 && id.bytes().all(|b| b.is_ascii_digit()) => {
            format!("QUEUE ACK {queue} GROUP {group} '{id}'")
        }
        _ => return Err(bad()),
    };
    let rows = run(rt, sql, &[])?
        .into_iter()
        .map(JsonValue::Object)
        .collect();
    Ok(json_response(200, JsonValue::Array(rows)))
}
