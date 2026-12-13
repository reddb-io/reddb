//! Collection publication commands for an authenticated HTTP server.
use super::types::FlagValue;
use ::serde_json::{json, Value};
use std::{collections::HashMap, time::Duration};

type Flags = HashMap<String, FlagValue>;

fn option<'a>(flags: &'a Flags, key: &str) -> Option<&'a str> {
    match flags.get(key) {
        Some(FlagValue::Str(value)) => Some(value),
        _ => None,
    }
}

fn resource(flags: &Flags) -> Result<Value, String> {
    let mut spec = json!({});
    for key in ["fields", "insert", "update"] {
        if let Some(columns) = option(flags, key) {
            spec[key] = json!(columns.split(',').map(str::trim).collect::<Vec<_>>());
        }
    }
    if spec["fields"].is_null() {
        return Err("publish requires --fields".into());
    }
    if let Some(key) = option(flags, "key") {
        spec["key"] = json!(key);
    }
    for (flag, key) in [("generate-key", "generate_key"), ("delete", "delete")] {
        if flags.get(flag).is_some_and(FlagValue::is_truthy) {
            spec[key] = json!(true);
        }
    }
    for flag in ["to-one", "to-many"] {
        if let Some(value) = option(flags, flag) {
            for item in value.split(',') {
                let parts: Vec<_> = item.split(':').collect();
                let [alias, local, target, foreign] = parts.as_slice() else {
                    return Err(format!("--{flag} expects alias:local:target:foreign"));
                };
                if !spec["relations"][alias].is_null() {
                    return Err(format!("Duplicate relation {alias}"));
                }
                spec["relations"][alias] = json!({"local": local, "target": target, "foreign": foreign, "one": flag == "to-one"});
            }
        }
    }
    match (
        option(flags, "visitor-from"),
        option(flags, "open-field"),
        option(flags, "deduplicate-by"),
    ) {
        (Some(relation), Some(open), Some(dedup)) => {
            spec["visitor_insert"] =
                json!({"relation": relation, "open_field": open, "deduplicate_by": dedup});
        }
        (None, None, None) => {}
        _ => {
            return Err(
                "Visitor intake needs --visitor-from, --open-field and --deduplicate-by".into(),
            )
        }
    }
    Ok(spec)
}

fn text_list(value: &Value) -> String {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join(", ")
}

fn describe(doc: &Value) -> String {
    let name = doc["collection"].as_str().unwrap_or_default();
    let scalar = |value: &Value| value.as_str().unwrap_or("unavailable").to_owned();
    if let Some(group) = doc["queue_group"].as_str() {
        return format!(
            "/rest/v1/{name}  (REST enabled: {})\nQueue group: {group}\nPublished operations: reserve, acknowledge",
            doc["enabled"]
        );
    }
    if let Some(namespace) = doc["cache_namespace"].as_str() {
        return format!(
            "/rest/v1/{name}  (REST enabled: {})\nCache namespace: {namespace}\nPublished operations: GET, PUT, DELETE",
            doc["enabled"]
        );
    }
    let mut lines = vec![
        format!("/rest/v1/{name}  (REST enabled: {})", doc["enabled"]),
        format!("Published fields: {}", text_list(&doc["fields"])),
        format!("Item key: {}", scalar(&doc["key"])),
        format!("Relationships: {}", text_list(&doc["relations"])),
        format!("Authenticated insert fields: {}", text_list(&doc["insert"])),
        format!("Authenticated update fields: {}", text_list(&doc["update"])),
        format!("Authenticated delete published: {}", doc["delete"]),
        "Visitor GET: denied".into(),
    ];
    let visitor = &doc["visitor_insert"];
    if visitor.is_null() {
        lines.push("Visitor POST: disabled".into());
    } else {
        lines.extend([
            format!("Visitor POST: {}", scalar(&visitor["status"])),
            format!("  Decision: {}", scalar(&visitor["reason"])),
            format!("  Input: {}", text_list(&visitor["fields"])),
            format!(
                "  Tenant: {} via {}",
                scalar(&visitor["tenant_from"]),
                scalar(&visitor["relation"])
            ),
            format!("  Requires: {} = true", scalar(&visitor["open_field"])),
            format!("  Deduplicate: {}", scalar(&visitor["deduplicate_by"])),
            format!("  Response: {}", scalar(&visitor["receipt"])),
        ]);
        if visitor["row_security"] == true {
            lines.push(format!(
                "  Row conditions: {}",
                text_list(&visitor["row_conditions"])
            ));
        }
    }
    lines.join("\n")
}

pub fn run(args: &[String], flags: &Flags, json_output: bool) -> Result<String, String> {
    let [verb, name] = args else {
        return Err(
            "Expected red rest <publish|describe|allow-visitor|revoke-visitor> <collection>".into(),
        );
    };
    if !crate::server::handlers_query::is_safe_sql_identifier(name) || name.len() > 100 {
        return Err("Invalid collection name".into());
    }
    if verb != "describe" && option(flags, "tenant").is_some() {
        return Err(
            "--tenant applies only to describe. Publication changes apply to the database.".into(),
        );
    }
    const PUBLISH_FLAGS: &[&str] = &[
        "fields",
        "key",
        "generate-key",
        "insert",
        "update",
        "delete",
        "to-one",
        "to-many",
        "visitor-from",
        "open-field",
        "deduplicate-by",
    ];
    if verb != "publish"
        && PUBLISH_FLAGS
            .iter()
            .any(|k| flags.get(*k).is_some_and(FlagValue::is_truthy))
    {
        return Err("Field and relation options apply only to publish".into());
    }
    let origin = option(flags, "url")
        .map(str::to_owned)
        .or_else(|| std::env::var("REDDB_HTTP_URL").ok())
        .unwrap_or_else(|| "http://127.0.0.1:5000".into());
    let uri: http::Uri = origin.parse().map_err(|_| "Invalid HTTP origin")?;
    let host = uri.host().ok_or("Missing HTTP host")?;
    let local = host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if uri.authority().is_some_and(|a| a.as_str().contains('@'))
        || uri.query().is_some()
        || !matches!(uri.path(), "" | "/")
        || !(uri.scheme_str() == Some("https") || (local && uri.scheme_str() == Some("http")))
    {
        return Err("Use an HTTPS origin, or HTTP on loopback".into());
    }
    let token = crate::utils::env_with_file_fallback("REDDB_API_KEY")
        .filter(|value| !value.is_empty())
        .ok_or("Set REDDB_API_KEY to a platform administrator session token or API key")?;
    let auth = format!("Bearer {token}");
    let url = format!(
        "{}/collections/{name}/rest-publication",
        origin.trim_end_matches('/')
    );
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(20)))
        .http_status_as_error(false)
        .max_redirects(0)
        .build()
        .into();
    let mut reply = match verb.as_str() {
        "describe" => {
            let mut request = agent.get(&url).header("Authorization", &auth);
            if let Some(tenant) = option(flags, "tenant") {
                if tenant.is_empty() {
                    return Err("Expected a tenant identifier".into());
                }
                request = request.query("tenant", tenant);
            }
            request.call()
        }
        "publish" => agent
            .put(&url)
            .header("Authorization", &auth)
            .header("Content-Type", "application/json")
            .send(resource(flags)?.to_string().as_bytes()),
        "allow-visitor" => agent
            .put(format!("{url}/visitor"))
            .header("Authorization", &auth)
            .send_empty(),
        "revoke-visitor" => agent
            .delete(format!("{url}/visitor"))
            .header("Authorization", &auth)
            .call(),
        _ => return Err(format!("Unknown rest command {verb}")),
    }
    .map_err(|err| err.to_string())?;
    let status = reply.status();
    let bytes = reply
        .body_mut()
        .with_config()
        .limit(512 * 1024)
        .read_to_vec()
        .map_err(|err| err.to_string())?;
    let result = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .map_err(|_| format!("HTTP {status}: invalid JSON response"))?
    };
    if !status.is_success() {
        return Err(format!(
            "HTTP {status}: {}",
            result["error"].as_str().unwrap_or("request failed")
        ));
    }
    if verb == "describe" {
        return Ok(if json_output {
            result.to_string()
        } else {
            describe(&result)
        });
    }
    Ok(if json_output {
        json!({"ok": true, "collection": name, "operation": verb}).to_string()
    } else {
        format!("{name}: {verb} completed")
    })
}
