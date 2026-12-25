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
//!    `REDDB_CONFIG_FILE=<path>`) — parsed once on boot, values
//!    written into red.config with write-if-absent semantics. Existing
//!    rows from a prior boot, `SET CONFIG`, or boot defaults are not
//!    overwritten.
//!
//! 3. Persisted `red.config` rows — values the user set via `SET
//!    CONFIG` in a previous session.
//!
//! 4. Hard-coded defaults from the `config_matrix::MATRIX`, some of
//!    which are healed into red.config before the config file overlay
//!    runs.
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

/// Read the mounted config file (if present) and seed its keys into
/// red.config with write-if-absent semantics. Returns `Ok(n)` with
/// the number of keys written. Missing file = silent 0. Malformed
/// file logs a warning and returns 0 — boot never fails on a bad
/// overlay file.
pub fn apply_config_file(store: &UnifiedStore, path: &str) -> usize {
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
        if key_already_present(store, &key) {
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
    fn unknown_key_returns_none() {
        assert!(coerce_env_value("nonexistent.key", "42").is_none());
    }
}
