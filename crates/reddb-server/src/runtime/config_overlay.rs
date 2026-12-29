//! Boot-time config overlay.
//!
//! Resolves perf / durability / concurrency config with the following
//! effective rules:
//!
//! 1. `REDDB_<MATRIX_KEY_UPPERCASED_WITH_DOTS_AS_UNDERSCORES>` env vars
//!    — in-memory only, re-read every boot, never persisted to
//!    red.config. Designed for hot-fix ("restart with
//!    `REDDB_DURABILITY_MODE=async` to trade safety for speed").
//!
//! 2. Mounted config file at `/etc/reddb/config.json` (override via
//!    `REDDB_CONFIG_FILE=<path>`) — parsed once on boot. On the first
//!    start its values replace the defaults that were just stored; no
//!    one has changed a setting yet. Later it only writes settings that
//!    are not stored, so a `SET CONFIG` always wins, and the log names
//!    the settings of the file that don't count.
//!
//! 3. Persisted `red.config` rows — values the user set via `SET
//!    CONFIG` in a previous session.
//!
//! 4. Hard-coded defaults from the `config_matrix::MATRIX`, some of
//!    which are healed into red.config after the config file overlay.
//!
//! Tiers 2, 3, 4 are all read through the same red.config collection.
//! Tier 1 sits in an in-memory map; readers must consult that map first.
//!
//! Env var mapping is restricted to keys declared in the matrix:
//! `durability.mode` → `REDDB_DURABILITY_MODE`. Unknown env vars are
//! ignored — prevents typos from silently leaking into the runtime.

use std::collections::HashMap;
use std::path::Path;

use crate::serde_json::Value as JsonValue;
use crate::storage::UnifiedStore;

use super::config_matrix::{default_for, MATRIX};

/// Scan the process environment for every matrix-declared key and
/// return the `{dotted_key → raw string value}` overrides. Values are
/// kept as strings; the reader coerces to the target type the same
/// way `config_bool` / `config_u64` / `config_string` already do.
pub fn collect_env_overrides() -> HashMap<String, String> {
    let mut out = HashMap::new();
    for entry in MATRIX {
        let env_name = env_name_for(entry.key);
        if let Ok(raw) = std::env::var(&env_name) {
            if !raw.is_empty() {
                out.insert(entry.key.to_string(), raw);
            }
        }
    }
    out
}

/// Construct the env-var name for a matrix key.
/// `storage.btree.lehman_yao` → `REDDB_STORAGE_BTREE_LEHMAN_YAO`.
pub fn env_name_for(key: &str) -> String {
    format!("REDDB_{}", key.to_ascii_uppercase().replace('.', "_"))
}

/// Resolve the config-file path. `REDDB_CONFIG_FILE` wins, else the
/// operational bootstrap default container path.
pub fn config_file_path() -> String {
    crate::operational_bootstrap::resolve_config_file_path(
        std::env::var("REDDB_CONFIG_FILE").ok().as_deref(),
    )
}

/// Settings that the options of the start decide, and the mode of the policies,
/// which the store of the users holds. The file can't set them, so a value from
/// it must not appear in `SHOW CONFIG`.
fn decided_at_start(key: &str) -> bool {
    key == "durability.mode"
        || key.starts_with("storage.deploy.")
        || crate::auth::enforcement_mode::check_setting(key).is_err()
        || crate::auth::login_config::WITHOUT_EFFECT.contains(&key)
}

/// Read the mounted config file (if present) and write its keys into
/// red.config. `first_start` replaces the stored defaults; otherwise a
/// stored value stays. Returns the number of keys written. Missing file
/// = silent 0. A malformed file returns 0 — boot never fails on a bad
/// overlay file, and [`log_unused_settings`] reports it.
pub fn apply_config_file(store: &UnifiedStore, path: &str, first_start: bool) -> usize {
    let p = Path::new(path);
    if !p.exists() {
        return 0;
    }
    let raw = match std::fs::read_to_string(p) {
        Ok(s) => s,
        Err(err) => {
            tracing::warn!(path = %path, error = %err, "reading config overlay file");
            return 0;
        }
    };
    let parsed: JsonValue = match crate::serde_json::from_str(&raw) {
        Ok(v) => v,
        Err(err) => {
            tracing::warn!(
                path = %path,
                error = %err,
                "parsing config overlay file as JSON — ignoring"
            );
            return 0;
        }
    };
    // Accept only a top-level object. Other shapes (array, scalar)
    // make no sense for a config overlay.
    let JsonValue::Object(_) = &parsed else {
        tracing::warn!(
            path = %path,
            "config overlay must be a JSON object — ignoring"
        );
        return 0;
    };

    let mut written = 0;
    let mut flat: Vec<(String, JsonValue)> = Vec::new();
    flatten_json("", &parsed, &mut flat);
    for (key, value) in flat {
        if decided_at_start(&key) || (!first_start && key_already_present(store, &key)) {
            continue;
        }
        store.set_config_tree(&key, &value);
        // Issue #205 — applying a config-file overlay mutates live
        // runtime config. Each newly-seeded key is an operator-grade
        // ConfigChanged event so the audit trail captures the boot
        // overlay alongside admin-driven changes.
        crate::telemetry::operator_event::OperatorEvent::ConfigChanged {
            key: key.clone(),
            old_value: String::new(),
            new_value: format!("{value}"),
            changed_by: format!("config_overlay::{path}"),
        }
        .emit_global();
        written += 1;
    }
    written
}

/// Name the settings of the file that don't count, in the log. The file is
/// read before the log starts, so this is a step of its own.
pub(crate) fn log_unused_settings(store: &UnifiedStore, path: &str) {
    for warning in unused_settings(store, path) {
        tracing::warn!("{warning}");
    }
}

fn unused_settings(store: &UnifiedStore, path: &str) -> Vec<String> {
    use super::config_watcher::{environment_variable, json_to_str, schema_value_to_str};
    let file = match std::fs::read_to_string(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(error) => {
            return vec![format!(
                "can't read the configuration file {path}, so none of its settings count: {error}"
            )]
        }
    };
    let Ok(parsed @ JsonValue::Object(_)) = crate::serde_json::from_str::<JsonValue>(&file) else {
        return vec![format!(
            "the configuration file {path} isn't a JSON object, so none of its settings count"
        )];
    };
    let mut settings = Vec::new();
    flatten_json("", &parsed, &mut settings);
    let mut warnings = Vec::new();
    let mut replaced = Vec::new();
    for (key, value) in settings {
        // A setting that asks for a login has its own warning.
        if crate::auth::login_config::WITHOUT_EFFECT.contains(&key.as_str()) {
            continue;
        }
        if let Err(reason) = crate::auth::enforcement_mode::check_setting(&key) {
            warnings.push(format!("the configuration file {path}: {reason}"));
            continue;
        }
        let variable = match key.as_str() {
            "durability.mode" => Some("REDDB_DURABILITY"),
            _ => environment_variable(&key),
        };
        let stored = store.get_config(&key);
        let same = stored.is_some_and(|stored| schema_value_to_str(&stored) == json_to_str(&value));
        if let Some(variable) = variable {
            warnings.push(format!(
                "`{key}` has no effect in the configuration file {path}; use {variable}"
            ));
        } else if !same && decided_at_start(&key) {
            warnings.push(format!(
                "`{key}` has no effect in the configuration file {path}; use the options of the start"
            ));
        } else if !same {
            replaced.push(format!("`{key}`"));
        }
    }
    if !replaced.is_empty() {
        warnings.push(format!(
            "the database already has other values for these settings of the configuration file {path}, and they win: {}; use SET CONFIG to change them",
            replaced.join(", ")
        ));
    }
    warnings
}

/// The first setting that asks for a login, with the place that holds it: a
/// stored value, or the configuration file. Neither turns the login on.
pub(crate) fn setting_that_asks_for_login(
    store: &UnifiedStore,
    path: &str,
) -> Option<(String, &'static str)> {
    use crate::auth::login_config::{asks_for_login, value_text, WITHOUT_EFFECT};
    for key in WITHOUT_EFFECT {
        let value = store.get_config(key).and_then(|value| value_text(&value));
        if value.is_some_and(|value| asks_for_login(key, &value)) {
            return Some((key.to_string(), "the stored settings"));
        }
    }
    let file = std::fs::read_to_string(path).ok()?;
    let mut settings = Vec::new();
    flatten_json("", &crate::serde_json::from_str(&file).ok()?, &mut settings);
    settings.into_iter().find_map(|(key, value)| {
        let value = match &value {
            JsonValue::String(text) => text.clone(),
            other => other.to_string(),
        };
        asks_for_login(&key, &value).then_some((key, "the configuration file"))
    })
}

/// Single-pass presence check so `apply_config_file` doesn't rescan
/// red.config for every key.
fn key_already_present(store: &UnifiedStore, key: &str) -> bool {
    match store.try_get_config(key) {
        Ok(value) => value.is_some(),
        Err(error) => {
            // A failed physical read is not a missing operator setting. Never
            // overwrite it with a default or a mounted-file value.
            tracing::warn!(key, %error, "cannot read persisted configuration; skipping seed");
            true
        }
    }
}

/// Flatten a JSON object into `{dotted_key → leaf_value}` pairs.
/// Mirrors the `flatten_config_json` helper in the storage crate.
fn flatten_json(prefix: &str, value: &JsonValue, out: &mut Vec<(String, JsonValue)>) {
    match value {
        JsonValue::Object(map) => {
            for (k, v) in map {
                let key = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten_json(&key, v, out);
            }
        }
        _ if !prefix.is_empty() => {
            out.push((prefix.to_string(), value.clone()));
        }
        _ => {
            // A root-level non-object was rejected upstream; this arm
            // shouldn't be reached.
        }
    }
}

/// Coerce a raw env-var string into the matrix-declared default's
/// type. Returns `None` when the key is unknown to the matrix or the
/// coercion fails; the caller falls back to the persisted value.
pub fn coerce_env_value(key: &str, raw: &str) -> Option<reddb_types::Value> {
    use reddb_types::Value;

    let default = default_for(key)?;
    match default {
        JsonValue::Bool(_) => match raw.to_ascii_lowercase().as_str() {
            "true" | "1" | "on" | "yes" => Some(Value::Boolean(true)),
            "false" | "0" | "off" | "no" => Some(Value::Boolean(false)),
            _ => None,
        },
        JsonValue::Number(n) => {
            if n.fract().abs() < f64::EPSILON {
                raw.parse::<u64>().ok().map(Value::UnsignedInteger)
            } else {
                raw.parse::<f64>().ok().map(Value::Float)
            }
        }
        JsonValue::String(_) => Some(Value::text(raw.to_string())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_name_follows_convention() {
        assert_eq!(env_name_for("durability.mode"), "REDDB_DURABILITY_MODE");
        assert_eq!(
            env_name_for("storage.btree.lehman_yao"),
            "REDDB_STORAGE_BTREE_LEHMAN_YAO"
        );
        assert_eq!(
            env_name_for("storage.bulk_insert.max_buffered_rows"),
            "REDDB_STORAGE_BULK_INSERT_MAX_BUFFERED_ROWS"
        );
    }

    #[test]
    fn coerce_bool_accepts_common_forms() {
        use reddb_types::Value;
        assert_eq!(
            coerce_env_value("concurrency.locking.enabled", "true"),
            Some(Value::Boolean(true))
        );
        assert_eq!(
            coerce_env_value("concurrency.locking.enabled", "FALSE"),
            Some(Value::Boolean(false))
        );
        assert_eq!(
            coerce_env_value("concurrency.locking.enabled", "1"),
            Some(Value::Boolean(true))
        );
        assert_eq!(
            coerce_env_value("concurrency.locking.enabled", "off"),
            Some(Value::Boolean(false))
        );
        assert!(coerce_env_value("concurrency.locking.enabled", "maybe").is_none());
    }

    #[test]
    fn coerce_number_rejects_garbage() {
        use reddb_types::Value;
        assert_eq!(
            coerce_env_value("storage.wal.max_interval_ms", "25"),
            Some(Value::UnsignedInteger(25))
        );
        assert!(coerce_env_value("storage.wal.max_interval_ms", "fast").is_none());
    }

    #[test]
    fn a_setting_that_asks_for_a_login_is_found() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("config.json");
        let path = path.to_str().expect("path");
        let store = UnifiedStore::new();
        let found = || setting_that_asks_for_login(&store, path);
        assert_eq!(found(), None, "no file");
        for (text, setting) in [
            ("not JSON", None),
            (
                r#"{"auth": {"enabled": false, "require_auth": "off"}}"#,
                None,
            ),
            (
                r#"{"auth": {"require_auth": true}}"#,
                Some("auth.require_auth"),
            ),
            (r#"{"auth.enabled": "yes"}"#, Some("auth.enabled")),
        ] {
            std::fs::write(path, text).expect("file");
            let expected = setting.map(|name| (name.to_string(), "the configuration file"));
            assert_eq!(found(), expected, "{text}");
        }
        store.set_config_tree("auth.require_auth", &crate::json!(false));
        assert_eq!(found().map(|found| found.1), Some("the configuration file"));
        store.set_config_tree("auth.require_auth", &crate::json!(true));
        let expected = ("auth.require_auth".to_string(), "the stored settings");
        assert_eq!(found(), Some(expected));
    }

    #[test]
    fn settings_of_the_file_that_do_not_count_are_named() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("config.json");
        let path = path.to_str().expect("path");
        let store = UnifiedStore::new();
        assert!(unused_settings(&store, path).is_empty(), "no file");
        for text in ["not JSON", "[1]"] {
            std::fs::write(path, text).expect("file");
            let warnings = unused_settings(&store, path);
            assert_eq!(warnings.len(), 1, "{text}");
            assert!(warnings[0].contains("isn't a JSON object"), "{warnings:?}");
        }

        std::fs::write(
            path,
            r#"{
                "backup": {"enabled": true, "interval_secs": 900},
                "query": {"max_recursion_depth": 1000},
                "logging": {"level": "debug"},
                "durability": {"mode": "async"},
                "slow_query": {"threshold_ms": 5},
                "auth": {"enabled": true},
                "policy": {"enforcement_mode": "legacy_rbac"}
            }"#,
        )
        .expect("file");
        store.set_config_tree(
            "backup",
            &crate::json!({"enabled": false, "interval_secs": 3600}),
        );
        store.set_config_tree("query.max_recursion_depth", &crate::json!(1000));
        store.set_config_tree("logging.level", &crate::json!("debug"));
        let warnings = unused_settings(&store, path);
        assert_eq!(warnings.len(), 4, "{warnings:?}");
        let all = warnings.join("\n");
        for text in [
            "`durability.mode` has no effect",
            "use REDDB_DURABILITY",
            "`slow_query.threshold_ms` has no effect",
            "use RED_SLOW_QUERY_THRESHOLD_MS",
            "`backup.enabled`",
            "`backup.interval_secs`",
            "use MIGRATE POLICY MODE",
        ] {
            assert!(all.contains(text), "{text}: {all}");
        }
        assert!(!all.contains("max_recursion_depth"), "{all}");
        assert!(!all.contains("logging.level"), "{all}");

        // Only the first start may replace what is stored.
        assert_eq!(apply_config_file(&store, path, false), 1, "the new setting");
        assert_eq!(
            store.get_config("backup.enabled"),
            Some(reddb_types::Value::Boolean(false))
        );
        apply_config_file(&store, path, true);
        assert_eq!(
            store.get_config("backup.enabled"),
            Some(reddb_types::Value::Boolean(true))
        );
        assert_eq!(store.get_config("durability.mode"), None);
        assert_eq!(store.get_config("auth.enabled"), None);
        assert_eq!(store.get_config("policy.enforcement_mode"), None);
        assert_eq!(unused_settings(&store, path).len(), 3);
    }

    #[test]
    fn unknown_key_returns_none() {
        assert!(coerce_env_value("nonexistent.key", "42").is_none());
    }
}
