//! A list of definitions, kept as one JSON text in `red.config`.
//!
//! Every change writes the whole list again. A list that can't be read is
//! therefore an error, never an empty list: saving over it would delete the
//! earlier definitions (B-358).

use crate::api::{RedDBError, RedDBResult};
use crate::storage::unified::UnifiedStore;
use crate::utils::json::{parse_json, JsonValue};
use reddb_types::Value;

/// The stored items, or none when nothing was stored yet.
pub(super) fn read(store: &UnifiedStore, key: &str) -> RedDBResult<Vec<JsonValue>> {
    let stored = match store.try_get_config(key) {
        Ok(None) => return Ok(Vec::new()),
        Ok(Some(Value::Text(text))) => parse_json(&text).map_err(|error| error.to_string()),
        Ok(Some(_)) => Err("not a text".to_string()),
        Err(error) => Err(error.to_string()),
    };
    match stored {
        Ok(JsonValue::Array(items)) => Ok(items),
        Ok(_) => Err(failed(key, "read", "not a list")),
        Err(error) => Err(failed(key, "read", &error)),
    }
}

pub(super) fn write(
    store: &UnifiedStore,
    key: &str,
    items: Vec<crate::serde_json::Value>,
) -> RedDBResult<()> {
    let text = crate::serde_json::Value::Array(items).to_string();
    store
        .try_set_config_tree(key, &crate::serde_json::Value::String(text))
        .map_err(|error| failed(key, "saved", &error.to_string()))?;
    Ok(())
}

fn failed(key: &str, action: &str, error: &str) -> RedDBError {
    tracing::error!(key, error, "definitions can't be {action}");
    RedDBError::Query(format!(
        "the definitions in '{key}' can't be {action}; see the server log"
    ))
}

#[cfg(test)]
mod tests {
    use crate::runtime::{analytics_schema_registry, RedDBRuntime};
    use crate::RedDBOptions;
    use reddb_types::Value;

    const METRICS: &str = "analytics.metrics.entries_json";
    const SCHEMA: &str = r#"{"type": "object", "properties": {"url": {"type": "string"}}}"#;

    fn run(runtime: &RedDBRuntime, sql: &str) {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    fn paths(runtime: &RedDBRuntime, view: &str) -> Vec<String> {
        let answer = runtime
            .execute_query(&format!("SELECT * FROM {view}"))
            .unwrap_or_else(|error| panic!("{view}: {error}"));
        let records = answer.result.records.iter();
        let mut paths: Vec<_> = records
            .map(|record| match record.get("path") {
                Some(Value::Text(path)) => path.to_string(),
                other => panic!("{view}: {other:?}"),
            })
            .collect();
        paths.sort();
        paths
    }

    /// The lists were read from memory only. After a checkpoint they looked
    /// empty, and the next definition was saved over all earlier ones.
    #[test]
    fn b358_definitions_on_disk_are_kept() {
        for restart in [false, true] {
            let directory = tempfile::tempdir().expect("fixture");
            let options = RedDBOptions::persistent(directory.path().join("definitions.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true);
            let open = || RedDBRuntime::with_options(options.clone()).expect("runtime");
            let to_disk = |runtime: RedDBRuntime| {
                runtime.checkpoint().expect("checkpoint");
                let store = runtime.db().store();
                let config = store.get_collection("red.config").expect("red.config");
                let in_memory = config.query_all(|entity| format!("{entity:?}").contains(METRICS));
                assert!(
                    in_memory.is_empty(),
                    "the checkpoint must move the list to disk"
                );
                drop((config, store));
                if !restart {
                    return runtime;
                }
                drop(runtime);
                open()
            };

            let runtime = open();
            run(&runtime, "CREATE METRIC app.one TYPE gauge ROLE sli");
            run(
                &runtime,
                "CREATE SLO slo.one ON app.one TARGET 0.99 WINDOW 30 d",
            );
            let register = |runtime: &RedDBRuntime, name: &str| {
                analytics_schema_registry::register(&runtime.db().store(), name, SCHEMA)
            };
            assert_eq!(register(&runtime, "visit"), Ok(1));

            let runtime = to_disk(runtime);
            assert_eq!(paths(&runtime, "red.analytics.metrics"), ["app.one"]);
            assert_eq!(paths(&runtime, "red.analytics.slos"), ["slo.one"]);
            run(
                &runtime,
                "CREATE METRIC app.two TYPE gauge ROLE operational",
            );
            run(&runtime, "ALTER METRIC app.two SET ROLE sli");
            run(
                &runtime,
                "CREATE SLO slo.two ON app.one TARGET 0.9 WINDOW 7 d",
            );
            assert_eq!(register(&runtime, "visit"), Ok(2));

            let runtime = to_disk(runtime);
            assert_eq!(
                paths(&runtime, "red.analytics.metrics"),
                ["app.one", "app.two"]
            );
            assert_eq!(
                paths(&runtime, "red.analytics.slos"),
                ["slo.one", "slo.two"]
            );
            assert_eq!(
                analytics_schema_registry::list(&runtime.db().store()).len(),
                2
            );
        }
    }

    /// Saving over a list that can't be read would delete what is in it.
    #[test]
    fn b358_an_unreadable_list_is_not_overwritten() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let store = runtime.db().store();
        let broken = crate::serde_json::Value::String("[{\"path\": \"app.one\"".to_string());
        store.set_config_tree(METRICS, &broken);
        let before = store.get_config(METRICS);
        assert!(before.is_some());
        let error = runtime
            .execute_query("CREATE METRIC app.two TYPE gauge ROLE sli")
            .expect_err("the stored list can't be read");
        assert!(error.to_string().contains("can't be read"), "{error}");
        assert_eq!(store.get_config(METRICS), before);
    }
}
