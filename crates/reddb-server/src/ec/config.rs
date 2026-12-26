use std::collections::HashMap;
use std::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EcReducer {
    Sum,
    Max,
    Min,
    Count,
    Average,
    Last,
}

impl EcReducer {
    pub fn from_str(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "max" => Self::Max,
            "min" => Self::Min,
            "count" => Self::Count,
            "average" | "avg" => Self::Average,
            "last" | "lww" => Self::Last,
            _ => Self::Sum,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Sum => "sum",
            Self::Max => "max",
            Self::Min => "min",
            Self::Count => "count",
            Self::Average => "average",
            Self::Last => "last",
        }
    }

    pub fn apply(&self, current: f64, incoming: f64, count: u64) -> f64 {
        match self {
            Self::Sum => current + incoming,
            Self::Max => current.max(incoming),
            Self::Min => {
                if current == 0.0 && count == 0 {
                    incoming
                } else {
                    current.min(incoming)
                }
            }
            Self::Count => current + 1.0,
            Self::Average => {
                if count == 0 {
                    incoming
                } else {
                    (current * count as f64 + incoming) / (count as f64 + 1.0)
                }
            }
            Self::Last => incoming,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EcMode {
    Sync,
    Async,
}

impl EcMode {
    pub fn from_str(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "sync" | "immediate" => Self::Sync,
            _ => Self::Async,
        }
    }
}

#[derive(Debug, Clone)]
pub struct EcFieldConfig {
    pub collection: String,
    pub field: String,
    pub field_path: Option<String>,
    pub reducer: EcReducer,
    pub initial_value: f64,
    pub mode: EcMode,
    pub consolidation_interval_secs: u64,
    pub consolidation_window_hours: u64,
    pub retention_days: u64,
}

impl EcFieldConfig {
    pub fn new(collection: &str, field: &str) -> Self {
        Self {
            collection: collection.to_string(),
            field: field.to_string(),
            field_path: None,
            reducer: EcReducer::Sum,
            initial_value: 0.0,
            mode: EcMode::Async,
            consolidation_interval_secs: 60,
            consolidation_window_hours: 24,
            retention_days: 7,
        }
    }

    pub fn tx_collection_name(&self) -> String {
        format!("red_ec_tx_{}_{}", self.collection, self.field)
    }
}

struct RegisteredField {
    config: EcFieldConfig,
    direct: bool,
}

pub struct EcRegistry {
    fields: RwLock<HashMap<(String, String), RegisteredField>>,
}

impl EcRegistry {
    pub fn new() -> Self {
        Self {
            fields: RwLock::new(HashMap::new()),
        }
    }

    pub fn register(&self, config: EcFieldConfig) {
        let key = (config.collection.clone(), config.field.clone());
        self.fields
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                key,
                RegisteredField {
                    config,
                    direct: true,
                },
            );
    }

    pub fn get(&self, collection: &str, field: &str) -> Option<EcFieldConfig> {
        self.fields
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(collection.to_string(), field.to_string()))
            .map(|field| field.config.clone())
    }

    pub fn is_ec_field(&self, collection: &str, field: &str) -> bool {
        self.fields
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&(collection.to_string(), field.to_string()))
    }

    pub fn all_configs(&self) -> Vec<EcFieldConfig> {
        self.fields
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|field| field.config.clone())
            .collect()
    }

    pub fn async_configs(&self) -> Vec<EcFieldConfig> {
        self.fields
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|field| field.config.mode == EcMode::Async)
            .map(|field| field.config.clone())
            .collect()
    }

    pub fn load_from_config_store(&self, store: &crate::storage::unified::store::UnifiedStore) {
        if let Err(error) = self.try_load_from_config_store(store) {
            tracing::error!(%error, "could not load counter settings");
        }
    }

    pub(crate) fn try_load_from_config_store(
        &self,
        store: &crate::storage::unified::store::UnifiedStore,
    ) -> Result<(), crate::storage::StoreError> {
        self.replace_settings(Self::read_settings(store)?);
        Ok(())
    }

    pub(crate) fn replace_settings(&self, settings: Vec<EcFieldConfig>) {
        let mut fields = self.fields.write().unwrap_or_else(|err| err.into_inner());
        fields.retain(|_, field| field.direct);
        for config in settings {
            let key = (config.collection.clone(), config.field.clone());
            fields.entry(key).or_insert(RegisteredField {
                config,
                direct: false,
            });
        }
    }

    pub(crate) fn read_settings(
        store: &crate::storage::unified::store::UnifiedStore,
    ) -> Result<Vec<EcFieldConfig>, crate::storage::StoreError> {
        use reddb_types::Value;

        let Some(manager) = store.get_collection("red.config") else {
            return Ok(Vec::new());
        };
        let mut settings = HashMap::new();
        manager.rows(crate::storage::Versions::All).each(|entity| {
            let Some(row) = entity.data.as_row() else {
                return true;
            };
            let Some(key) = row
                .get_field("key")
                .and_then(Value::as_text)
                .and_then(|key| key.strip_prefix("ec."))
            else {
                return true;
            };
            if let Some(value) = row.get_field("value") {
                let entry = settings
                    .entry(key.to_owned())
                    .or_insert_with(|| (entity.id, value.clone()));
                if entity.id > entry.0 {
                    *entry = (entity.id, value.clone());
                }
            }
            true
        })?;

        let mut fields = Vec::new();
        for (key, (_, value)) in &settings {
            let (Some(collection), Some(names)) = (key.strip_suffix(".fields"), value.as_text())
            else {
                continue;
            };
            for field in names.trim_matches(['[', ']']).split(',') {
                let field = field.trim().trim_matches(['"', '\'']);
                if field.is_empty() {
                    continue;
                }
                let mut config = EcFieldConfig::new(collection, field);
                let setting = |name: &str| {
                    settings
                        .get(&format!("{collection}.{field}.{name}"))
                        .map(|(_, value)| value)
                };
                if let Some(reducer) = setting("reducer").and_then(Value::as_text) {
                    config.reducer = EcReducer::from_str(reducer);
                }
                if let Some(mode) = setting("mode").and_then(Value::as_text) {
                    config.mode = EcMode::from_str(mode);
                }
                let interval = match setting("interval_secs") {
                    Some(Value::UnsignedInteger(n)) => Some(*n),
                    Some(Value::Integer(n)) => u64::try_from(*n).ok(),
                    _ => None,
                };
                if let Some(seconds) = interval.filter(|n| *n > 0) {
                    config.consolidation_interval_secs = seconds;
                }
                fields.push(config);
            }
        }
        Ok(fields)
    }
}
