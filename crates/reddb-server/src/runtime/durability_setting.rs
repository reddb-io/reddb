//! `SET CONFIG durability.mode` also counts after a restart.
//!
//! The start brings a mode of its own, from `REDDB_DURABILITY` or the options
//! of the server. The newer decision wins. So a change of the setting keeps the
//! mode of the start beside it: as long as the server starts with that same
//! mode, the setting is newer.

use super::RedDBRuntime;
use crate::api::{DurabilityMode, MAX_ASYNC_WINDOW_MS};
use crate::replication::ReplicationRole;
use crate::serde_json::Value as JsonValue;
use crate::storage::{StoreError, UnifiedStore};
use crate::{RedDBError, RedDBResult};
use reddb_types::Value;

pub(super) const SETTING: &str = "durability.mode";
/// The mode of the start under which the setting was changed.
const CHANGED_UNDER: &str = "durability.changed_under";

pub(super) type Mode = (DurabilityMode, Option<u64>);

pub(super) fn parse(value: &Value) -> RedDBResult<Mode> {
    let raw = match value {
        Value::Text(text) => text.to_string(),
        other => other.to_string(),
    };
    DurabilityMode::parse_spec(&raw).ok_or_else(|| {
        RedDBError::Query(format!(
            "invalid durability.mode '{raw}': expected strict, sync, async, everysec, or async_window(<ms>)"
        ))
    })
}

fn start_mode(store: &UnifiedStore) -> String {
    let config = store.config();
    match config.durability_mode {
        DurabilityMode::Strict => "strict".into(),
        DurabilityMode::WalDurableGrouped => "sync".into(),
        DurabilityMode::Async => {
            let window_ms = config.group_commit.window_ms.clamp(1, MAX_ASYNC_WINDOW_MS);
            format!("async_window({window_ms})")
        }
    }
}

/// Call it after the setting was stored.
pub(super) fn note_change(store: &UnifiedStore) -> Result<(), StoreError> {
    store.try_set_storage_metadata(CHANGED_UNDER, &JsonValue::String(start_mode(store)))?;
    Ok(())
}

impl RedDBRuntime {
    /// Use the mode of a setting that was just stored.
    pub(super) fn use_durability(&self, (mode, window_ms): Mode) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        note_change(&store)?;
        store
            .set_live_durability(mode, window_ms)
            .map_err(RedDBError::from)
    }

    /// At the start: use the stored setting if it is newer than the mode of the
    /// start. Otherwise store the mode of the start, so that `SHOW CONFIG` tells
    /// the one in use.
    pub(super) fn use_saved_durability(&self) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        let options = db.options();
        if !options.mode.is_persistent() || options.read_only {
            return Ok(());
        }
        let store = db.store();
        let start = start_mode(&store);
        let setting = store.try_get_config(SETTING)?;
        let setting = setting.and_then(|value| parse(&value).ok());
        let changed_under = match store.try_get_storage_metadata(CHANGED_UNDER)? {
            Some(Value::Text(mode)) => Some(mode),
            _ => None,
        };
        if let Some((mode, window_ms)) = setting {
            if changed_under.as_deref() == Some(start.as_str()) {
                return store
                    .set_live_durability(mode, window_ms)
                    .map_err(RedDBError::from);
            }
        }
        // The settings of a replica are those of its primary.
        if matches!(options.replication.role, ReplicationRole::Replica { .. }) {
            return Ok(());
        }
        let stored = || -> Result<(), StoreError> {
            if changed_under.is_some() {
                store.try_set_storage_metadata(CHANGED_UNDER, &JsonValue::Null)?;
            }
            if setting != DurabilityMode::parse_spec(&start) {
                store.try_set_config_tree(SETTING, &JsonValue::String(start.clone()))?;
            }
            Ok(())
        };
        if let Err(error) = stored() {
            tracing::warn!("SHOW CONFIG can show another durability than {start}: {error}");
        }
        Ok(())
    }
}
