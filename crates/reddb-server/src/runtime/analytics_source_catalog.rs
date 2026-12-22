//! Analytics source profile catalog persisted in `red.config`.
//!
//! Source profiles describe how ordinary table/document collections represent
//! event-shaped facts. They do not create or redirect raw event storage.

use crate::api::{RedDBError, RedDBResult};
use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::storage::unified::UnifiedStore;
use crate::utils::json::{parse_json, JsonValue};
use reddb_types::Value;

use std::time::{SystemTime, UNIX_EPOCH};

const REGISTRY_KEY: &str = "analytics.sources.entries_json";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalyticsSourceProfile {
    pub name: String,
    pub collection: String,
    pub time_field: String,
    pub event_field: String,
    pub actor_field: String,
    pub session_field: Option<String>,
    pub properties_field: Option<String>,
    pub created_at_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateAnalyticsSourceProfile {
    pub name: String,
    pub collection: String,
    pub time_field: String,
    pub event_field: String,
    pub actor_field: String,
    pub session_field: Option<String>,
    pub properties_field: Option<String>,
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

pub fn parse_create_statement(sql: &str) -> RedDBResult<Option<CreateAnalyticsSourceProfile>> {
    if !super::red_schema::may_start_with_keyword(sql, b"CREATE") {
        return Ok(None);
    }
    parse_create_statement_full(sql)
}

fn parse_create_statement_full(sql: &str) -> RedDBResult<Option<CreateAnalyticsSourceProfile>> {
    let sql = reddb_rql::Lexer::try_after_trivia(sql)
        .map_err(|err| RedDBError::Query(err.to_string()))?;
    let trimmed = sql.trim_end().trim_end_matches(';');
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() < 3
        || !tokens[0].eq_ignore_ascii_case("CREATE")
        || !tokens[1].eq_ignore_ascii_case("ANALYTICS")
    {
        return Ok(None);
    }
    if !tokens[2].eq_ignore_ascii_case("SOURCE") {
        // Issue #789 — Analytics v0 explicitly excludes generic
        // `CREATE ANALYTICS …` objects (PRD #782 non-goal). The only
        // supported form starting with `CREATE ANALYTICS` is the
        // source-profile path `CREATE ANALYTICS SOURCE …` over an
        // ordinary backing collection. Surface the v0 boundary in the
        // message so accidental use does not look like a syntax glitch.
        return Err(RedDBError::Query(
            "CREATE ANALYTICS is not supported in Analytics v0 — \
             use CREATE METRIC <dotted.path> for the metric-centric \
             catalog, or CREATE ANALYTICS SOURCE … to register a \
             source profile over an ordinary collection \
             (PRD #782 non-goal)"
                .to_string(),
        ));
    }

    let mut cursor = 3;
    let name = take_ident(&tokens, &mut cursor, "analytics source name")?;
    expect_keyword(&tokens, &mut cursor, "ON")?;
    let collection = take_ident(&tokens, &mut cursor, "backing collection")?;

    let mut time_field = None;
    let mut event_field = None;
    let mut actor_field = None;
    let mut session_field = None;
    let mut properties_field = None;
    while cursor < tokens.len() {
        if consume_keyword(&tokens, &mut cursor, "TIME") {
            expect_keyword(&tokens, &mut cursor, "FIELD")?;
            time_field = Some(take_ident(&tokens, &mut cursor, "time field")?);
        } else if consume_keyword(&tokens, &mut cursor, "EVENT") {
            expect_keyword(&tokens, &mut cursor, "FIELD")?;
            event_field = Some(take_ident(&tokens, &mut cursor, "event field")?);
        } else if consume_keyword(&tokens, &mut cursor, "ACTOR") {
            expect_keyword(&tokens, &mut cursor, "FIELD")?;
            actor_field = Some(take_ident(&tokens, &mut cursor, "actor field")?);
        } else if consume_keyword(&tokens, &mut cursor, "SESSION") {
            expect_keyword(&tokens, &mut cursor, "FIELD")?;
            session_field = Some(take_ident(&tokens, &mut cursor, "session field")?);
        } else if consume_keyword(&tokens, &mut cursor, "PROPERTIES") {
            expect_keyword(&tokens, &mut cursor, "FIELD")?;
            properties_field = Some(take_ident(&tokens, &mut cursor, "properties field")?);
        } else {
            return Err(RedDBError::Query(format!(
                "analytics source DDL has unexpected token '{}'",
                tokens[cursor]
            )));
        }
    }

    Ok(Some(CreateAnalyticsSourceProfile {
        name,
        collection,
        time_field: time_field
            .ok_or_else(|| RedDBError::Query("analytics source requires TIME FIELD".to_string()))?,
        event_field: event_field.ok_or_else(|| {
            RedDBError::Query("analytics source requires EVENT FIELD".to_string())
        })?,
        actor_field: actor_field.ok_or_else(|| {
            RedDBError::Query("analytics source requires ACTOR FIELD".to_string())
        })?,
        session_field,
        properties_field,
    }))
}

pub fn create(
    store: &UnifiedStore,
    contracts: &[CollectionContract],
    input: CreateAnalyticsSourceProfile,
) -> RedDBResult<AnalyticsSourceProfile> {
    validate_identifier(&input.name, "analytics source name")?;
    validate_identifier(&input.collection, "backing collection")?;
    validate_identifier(&input.time_field, "time field")?;
    validate_identifier(&input.event_field, "event field")?;
    validate_identifier(&input.actor_field, "actor field")?;
    if let Some(field) = &input.session_field {
        validate_identifier(field, "session field")?;
    }
    if let Some(field) = &input.properties_field {
        validate_identifier(field, "properties field")?;
    }
    validate_collection(contracts, &input)?;

    let mut entries = load(store);
    if entries.iter().any(|entry| entry.name == input.name) {
        return Err(RedDBError::Query(format!(
            "analytics source '{}' already exists",
            input.name
        )));
    }

    let profile = AnalyticsSourceProfile {
        name: input.name,
        collection: input.collection,
        time_field: input.time_field,
        event_field: input.event_field,
        actor_field: input.actor_field,
        session_field: input.session_field,
        properties_field: input.properties_field,
        created_at_ms: now_ms(),
    };
    entries.push(profile.clone());
    save(store, &entries);
    Ok(profile)
}

pub fn list(store: &UnifiedStore) -> Vec<AnalyticsSourceProfile> {
    load(store)
}

fn validate_collection(
    contracts: &[CollectionContract],
    input: &CreateAnalyticsSourceProfile,
) -> RedDBResult<()> {
    let Some(contract) = contracts
        .iter()
        .find(|contract| contract.name == input.collection)
    else {
        return Err(RedDBError::Query(format!(
            "analytics source backing collection '{}' does not exist",
            input.collection
        )));
    };
    if !matches!(
        contract.declared_model,
        CollectionModel::TABLE | CollectionModel::Document
    ) {
        return Err(RedDBError::Query(format!(
            "analytics source backing collection '{}' must be a table or document collection",
            input.collection
        )));
    }

    if contract.declared_model == CollectionModel::TABLE {
        for field in required_fields(input) {
            if !contract
                .declared_columns
                .iter()
                .any(|column| column.name == field)
            {
                return Err(RedDBError::Query(format!(
                    "analytics source field '{field}' does not exist on backing collection '{}'",
                    input.collection
                )));
            }
        }
    }
    Ok(())
}

fn required_fields(input: &CreateAnalyticsSourceProfile) -> Vec<&str> {
    let mut fields = vec![
        input.time_field.as_str(),
        input.event_field.as_str(),
        input.actor_field.as_str(),
    ];
    if let Some(field) = &input.session_field {
        fields.push(field.as_str());
    }
    if let Some(field) = &input.properties_field {
        fields.push(field.as_str());
    }
    fields
}

fn validate_identifier(value: &str, label: &str) -> RedDBResult<()> {
    if value.is_empty()
        || !value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return Err(RedDBError::Query(format!(
            "invalid analytics source {label} '{value}'"
        )));
    }
    Ok(())
}

fn consume_keyword(tokens: &[&str], cursor: &mut usize, expected: &str) -> bool {
    if tokens
        .get(*cursor)
        .is_some_and(|token| token.eq_ignore_ascii_case(expected))
    {
        *cursor += 1;
        return true;
    }
    false
}

fn expect_keyword(tokens: &[&str], cursor: &mut usize, expected: &str) -> RedDBResult<()> {
    if consume_keyword(tokens, cursor, expected) {
        return Ok(());
    }
    Err(RedDBError::Query(format!(
        "analytics source DDL expected {expected}"
    )))
}

fn take_ident(tokens: &[&str], cursor: &mut usize, label: &str) -> RedDBResult<String> {
    let Some(token) = tokens.get(*cursor) else {
        return Err(RedDBError::Query(format!(
            "analytics source DDL expected {label}"
        )));
    };
    *cursor += 1;
    Ok((*token).to_string())
}

fn load(store: &UnifiedStore) -> Vec<AnalyticsSourceProfile> {
    let Some(Value::Text(raw)) = store.get_config(REGISTRY_KEY) else {
        return Vec::new();
    };
    let Ok(parsed) = parse_json(&raw) else {
        return Vec::new();
    };
    let Some(arr) = parsed.as_array() else {
        return Vec::new();
    };

    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let lookup = |k: &str| obj.iter().find(|(key, _)| key == k).map(|(_, value)| value);
        let Some(name) = lookup("name").and_then(JsonValue::as_str) else {
            continue;
        };
        let Some(collection) = lookup("collection").and_then(JsonValue::as_str) else {
            continue;
        };
        let Some(time_field) = lookup("time_field").and_then(JsonValue::as_str) else {
            continue;
        };
        let Some(event_field) = lookup("event_field").and_then(JsonValue::as_str) else {
            continue;
        };
        let Some(actor_field) = lookup("actor_field").and_then(JsonValue::as_str) else {
            continue;
        };
        let Some(created_at_ms) = lookup("created_at_ms").and_then(JsonValue::as_f64) else {
            continue;
        };
        out.push(AnalyticsSourceProfile {
            name: name.to_string(),
            collection: collection.to_string(),
            time_field: time_field.to_string(),
            event_field: event_field.to_string(),
            actor_field: actor_field.to_string(),
            session_field: lookup("session_field")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            properties_field: lookup("properties_field")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            created_at_ms: created_at_ms as u128,
        });
    }
    out
}

fn save(store: &UnifiedStore, entries: &[AnalyticsSourceProfile]) {
    let arr = crate::serde_json::Value::Array(entries.iter().map(entry_to_json).collect());
    store.set_config_tree(
        REGISTRY_KEY,
        &crate::serde_json::Value::String(arr.to_string()),
    );
}

fn entry_to_json(entry: &AnalyticsSourceProfile) -> crate::serde_json::Value {
    let mut obj = crate::serde_json::Map::new();
    obj.insert(
        "name".to_string(),
        crate::serde_json::Value::String(entry.name.clone()),
    );
    obj.insert(
        "collection".to_string(),
        crate::serde_json::Value::String(entry.collection.clone()),
    );
    obj.insert(
        "time_field".to_string(),
        crate::serde_json::Value::String(entry.time_field.clone()),
    );
    obj.insert(
        "event_field".to_string(),
        crate::serde_json::Value::String(entry.event_field.clone()),
    );
    obj.insert(
        "actor_field".to_string(),
        crate::serde_json::Value::String(entry.actor_field.clone()),
    );
    if let Some(field) = &entry.session_field {
        obj.insert(
            "session_field".to_string(),
            crate::serde_json::Value::String(field.clone()),
        );
    }
    if let Some(field) = &entry.properties_field {
        obj.insert(
            "properties_field".to_string(),
            crate::serde_json::Value::String(field.clone()),
        );
    }
    obj.insert(
        "created_at_ms".to_string(),
        crate::serde_json::Value::Number(entry.created_at_ms as f64),
    );
    crate::serde_json::Value::Object(obj)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CREATE: &str = "CrEaTe ANALYTICS SOURCE clicks ON visits TIME FIELD ts EVENT FIELD visit_kind ACTOR FIELD actor_id";

    #[test]
    fn b184_leading_comments_reach_catalog_ddl_and_regular_tables() {
        let mut failures = Vec::new();
        for prefix in [
            "",
            "/* note */ ",
            "-- note\n",
            "-- note\r\n",
            " \t/* outer /* inner */ tail */-- more\r\n/**/",
        ] {
            let rt = crate::RedDBRuntime::in_memory().unwrap();
            for ddl in [
                "CREATE TABLE visits (id INT PRIMARY KEY, ts INT, visit_kind TEXT, actor_id TEXT)",
                CREATE,
                "CREATE RANKING recent ON visits (ts DESC) TOP 10",
            ] {
                let sql = format!("{prefix}{ddl}");
                if let Err(err) = rt.execute_query(&sql) {
                    failures.push(format!("{sql:?}: {err}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn b184_unclosed_comments_cannot_register_a_catalog_entry() {
        let rt = crate::RedDBRuntime::in_memory().unwrap();
        rt.execute_query(
            "CREATE TABLE visits (id INT PRIMARY KEY, ts INT, visit_kind TEXT, actor_id TEXT)",
        )
        .unwrap();
        for prefix in ["/*", "/* outer /* inner */ "] {
            let err = rt.execute_query(&format!("{prefix}{CREATE}")).unwrap_err();
            assert!(
                err.to_string().contains("Unterminated block comment"),
                "{err}"
            );
        }
        assert!(parse_create_statement("-- note").unwrap().is_none());
        assert!(list(&rt.db().store()).is_empty());
        rt.execute_query(CREATE).unwrap();
    }

    #[test]
    fn b147f_analytics_recognizer_preserves_results_and_errors() {
        assert!(parse_create_statement(CREATE).unwrap().is_some());
        assert!(parse_create_statement("CREATE ANALYTICS OTHER").is_err());
        for prefix in [
            "",
            " \n\t",
            "\u{2003}",
            "/* note */ ",
            "-- note\n",
            "/*x*/--y\n",
        ] {
            for statement in [
                CREATE,
                "CREATE ANALYTICS SOURCE",
                "CREATE ANALYTICS OTHER",
                "CREATE ANALYTICS SOURCE bad ON visits TIME FIELD ts",
                "CREATE ANALYTICS SOURCE bad ON visits UNKNOWN",
                "CREATE TABLE t (id INT)",
                "SELECT * FROM visits",
                "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
            ] {
                let sql = format!("{prefix}{statement}");
                assert_eq!(
                    parse_create_statement(&sql).map_err(|e| e.to_string()),
                    parse_create_statement_full(statement).map_err(|e| e.to_string()),
                    "{sql:?}"
                );
            }
        }
    }

    #[test]
    fn b147f_catalog_commands_and_ordinary_dml_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catalog.rdb");
        let open =
            || crate::RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
        let registry;
        {
            let rt = open();
            rt.execute_query(
                "CREATE TABLE visits (id INT PRIMARY KEY, ts INT, visit_kind TEXT, actor_id TEXT)",
            )
            .unwrap();
            rt.execute_query(
                "INSERT INTO visits (id, ts, visit_kind, actor_id) VALUES (1, 20, 'open', 'a')",
            )
            .unwrap();
            let duplicate = rt.execute_query(
                "INSERT INTO visits (id, ts, visit_kind, actor_id) VALUES (1, 30, 'close', 'b') \
                 ON CONFLICT (id) DO NOTHING",
            ).unwrap();
            assert_eq!(duplicate.affected_rows, 0);
            rt.execute_query(CREATE).unwrap();
            registry = rt.db().store().get_config(REGISTRY_KEY).unwrap();
            assert!(matches!(&registry, Value::Text(raw) if raw.contains("\"clicks\"")));
            rt.execute_query("CREATE RANKING recent ON visits (ts DESC) TOP 10")
                .unwrap();
            let live = rt
                .execute_query("SELECT name FROM ReD.analytics.sources")
                .unwrap();
            assert_eq!(live.result.records.len(), 1);
            assert_eq!(
                live.result.records[0].get("name"),
                Some(&Value::text("clicks"))
            );
            rt.checkpoint().unwrap();
        }
        let rt = open();
        assert_eq!(rt.db().store().get_config(REGISTRY_KEY), Some(registry));
        for (sql, column, expected) in [
            ("SELECT actor_id FROM visits", "actor_id", "a"),
            (
                "SELECT name FROM ReD.collections WHERE name = 'visits'",
                "name",
                "visits",
            ),
            ("sHoW RaNkInGs;", "name", "recent"),
        ] {
            let result = rt.execute_query(sql).unwrap();
            assert_eq!(result.result.records.len(), 1, "{sql}");
            assert_eq!(
                result.result.records[0].get(column),
                Some(&Value::text(expected)),
                "{sql}"
            );
        }

        assert_sources(&rt, &["clicks"]);
    }

    fn assert_sources(rt: &crate::RedDBRuntime, expected: &[&str]) {
        for sql in [
            "SELECT name FROM red.analytics.sources",
            "SELECT name FROM ReD.analytics.sources",
        ] {
            let rows = rt.execute_query(sql).unwrap().result.records;
            let mut names: Vec<_> = rows
                .iter()
                .map(|row| match row.get("name") {
                    Some(Value::Text(name)) => name.as_ref(),
                    other => panic!("unexpected source name: {other:?}"),
                })
                .collect();
            names.sort_unstable();
            assert_eq!(names, expected, "{sql}");
        }
    }

    #[test]
    fn b165_reopen_preserves_sources_when_creating_another_profile() {
        let dir = tempfile::tempdir().unwrap();
        let options = crate::RedDBOptions::persistent(dir.path().join("profiles.rdb"));
        let open = || crate::RedDBRuntime::with_options(options.clone()).unwrap();
        {
            let rt = open();
            rt.execute_query("CREATE TABLE visits (ts INT, visit_kind TEXT, actor_id TEXT)")
                .unwrap();
            assert_sources(&rt, &[]);
            rt.execute_query(CREATE).unwrap();
            assert_sources(&rt, &["clicks"]);
            rt.checkpoint().unwrap();
        }
        {
            let rt = open();
            assert_sources(&rt, &["clicks"]);
            let err = rt.execute_query(CREATE).unwrap_err();
            assert!(err.to_string().contains("already exists"), "{err}");
            rt.execute_query(&CREATE.replace("clicks", "views"))
                .unwrap();
            assert_sources(&rt, &["clicks", "views"]);
            rt.checkpoint().unwrap();
        }
        assert_sources(&open(), &["clicks", "views"]);
    }

    #[test]
    fn b165_source_visibility_follows_tenant_and_backing_table_grants() {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};
        use crate::auth::{AuthConfig, AuthStore, Role, UserId};
        use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};

        let dir = tempfile::tempdir().unwrap();
        let options = crate::RedDBOptions::persistent(dir.path().join("scoped.rdb"));
        let auth = std::sync::Arc::new(AuthStore::new(AuthConfig::default()));
        // The statement gate checks the view itself before the catalog
        // filters individual profiles by SELECT on their backing tables.
        let grant = |tenant: Option<&str>, table: &str| {
            auth.grant(
                &UserId::platform("admin"),
                Role::Admin,
                GrantPrincipal::User(UserId::from_parts(tenant, "reader")),
                Resource::table_from_name(table),
                vec![Action::Select],
                false,
                tenant.map(str::to_owned),
            )
            .unwrap();
        };
        for tenant in [None, Some("alpha"), Some("beta")] {
            auth.create_user_in_tenant(tenant, "reader", "test-password", Role::Read)
                .unwrap();
            grant(
                tenant,
                crate::runtime::red_schema::ANALYTICS_SOURCES_INTERNAL,
            );
        }
        grant(Some("alpha"), "visits");
        grant(Some("beta"), "orders");
        let check = |rt: &crate::RedDBRuntime| {
            rt.set_auth_store(auth.clone());
            let reader = |tenant: Option<&str>| SnapshotBundle {
                auth: Some(("reader".into(), Role::Read)),
                auth_principal: Some(UserId::from_parts(tenant, "reader")),
                tenant: tenant.map(str::to_owned),
                ..Default::default()
            };
            let err = with_snapshot_bundle(&reader(None), || {
                rt.execute_query("SELECT name FROM red.analytics.sources")
            })
            .unwrap_err();
            assert!(err.to_string().contains("active tenant"), "{err}");
            for (tenant, source) in [("alpha", "clicks"), ("beta", "purchases")] {
                with_snapshot_bundle(&reader(Some(tenant)), || assert_sources(rt, &[source]));
            }
        };
        {
            let rt = crate::RedDBRuntime::with_options(options.clone()).unwrap();
            for table in ["visits", "orders"] {
                rt.execute_query(&format!(
                    "CREATE TABLE {table} (ts INT, visit_kind TEXT, actor_id TEXT)"
                ))
                .unwrap();
            }
            rt.execute_query(CREATE).unwrap();
            rt.execute_query(
                &CREATE
                    .replace("clicks", "purchases")
                    .replace("visits", "orders"),
            )
            .unwrap();
            assert_sources(&rt, &["clicks", "purchases"]);
            check(&rt);
            rt.checkpoint().unwrap();
        }
        let reopened = crate::RedDBRuntime::with_options(options).unwrap();
        check(&reopened);
    }
}
