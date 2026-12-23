//! Aggregates of `CA_REGISTER` and models of `MODEL_REGISTER`, stored so that
//! they are there after a restart. The results of an aggregate are not stored.

use super::*;
use crate::storage::ml::ModelVersion;
use crate::storage::timeseries::continuous_aggregate::{
    ContinuousAggregateColumn, ContinuousAggregateSpec,
};
use crate::storage::timeseries::AggregationType;
use ::serde_json::Value as Json;

const AGGREGATES: &str = "registrations.aggregates";
const MODELS: &str = "registrations.models";

/// One change at a time: every change writes the whole list again.
static SAVE: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

impl RedDB {
    /// An unreadable list is reported and left as it is. The server still
    /// starts, and a later registration is refused instead of replacing it.
    pub(super) fn load_registrations(&self) {
        for item in self.stored_registrations(AGGREGATES).unwrap_or_default() {
            match aggregate_from_json(&item) {
                Some(spec) => self.continuous_aggregates().register(spec),
                None => tracing::error!(%item, "cannot read a stored aggregate"),
            }
        }
        for item in self.stored_registrations(MODELS).unwrap_or_default() {
            match ModelVersion::from_json(&item.to_string()) {
                Some(version) => self.ml_runtime().registry().restore(version),
                None => tracing::error!(model = %item["model"], "cannot read a stored model"),
            }
        }
    }

    /// Store the aggregate `name` as it is registered now, or remove it.
    pub(crate) fn save_aggregate(&self, name: &str) -> crate::RedDBResult<()> {
        self.save_registration(AGGREGATES, "name", name, || {
            let spec = self.continuous_aggregates().spec(name);
            Ok(spec.as_ref().map(aggregate_to_json))
        })
    }

    /// Store the active version of the model `name`, or remove the model. No
    /// SQL function can use the other versions.
    pub(crate) fn save_model(&self, name: &str) -> crate::RedDBResult<()> {
        self.save_registration(MODELS, "model", name, || {
            let active = self.ml_runtime().registry().get_active(name).ok().flatten();
            active
                .map(|version| ::serde_json::from_str(&version.to_json()))
                .transpose()
                .map_err(|error| failed(MODELS, "saved", &error.to_string()))
        })
    }

    fn save_registration(
        &self,
        key: &str,
        id: &str,
        name: &str,
        current: impl FnOnce() -> crate::RedDBResult<Option<Json>>,
    ) -> crate::RedDBResult<()> {
        // There the registration lasts until the next restart, as before.
        if self.options.read_only || self.is_replica_role() {
            return Ok(());
        }
        let _one_at_a_time = SAVE.lock();
        let mut items = self.stored_registrations(key)?;
        let before = items.clone();
        let current = current()?;
        match (
            items
                .iter()
                .position(|item| item[id].as_str() == Some(name)),
            current,
        ) {
            (Some(at), Some(item)) => items[at] = item,
            (Some(at), None) => {
                items.remove(at);
            }
            (None, item) => items.extend(item),
        }
        if items == before {
            return Ok(());
        }
        let text = JsonValue::String(Json::Array(items).to_string());
        self.store
            .try_set_storage_metadata(key, &text)
            .and_then(|_| self.store.sync_control_metadata())
            .map_err(|error| failed(key, "saved", &error.to_string()))
    }

    fn stored_registrations(&self, key: &str) -> crate::RedDBResult<Vec<Json>> {
        let stored = match self.store.try_get_storage_metadata(key) {
            Ok(None) => return Ok(Vec::new()),
            Ok(Some(Value::Text(text))) => {
                ::serde_json::from_str(&text).map_err(|error| error.to_string())
            }
            Ok(Some(_)) => Err("not a text".to_string()),
            Err(error) => Err(error.to_string()),
        };
        stored.map_err(|error| failed(key, "read", &error))
    }
}

fn failed(key: &str, action: &str, error: &str) -> crate::RedDBError {
    tracing::error!(key, error, "stored registrations can't be {action}");
    crate::RedDBError::Query(format!(
        "the list '{key}' can't be {action}, so the change is lost at the next restart; see the \
         server log"
    ))
}

fn aggregate_to_json(spec: &ContinuousAggregateSpec) -> Json {
    let columns: Vec<Json> = spec
        .columns
        .iter()
        .map(|column| {
            ::serde_json::json!({
                "alias": column.alias,
                "source_column": column.source_column,
                "aggregate": format!("{:?}", column.agg).to_lowercase(),
            })
        })
        .collect();
    ::serde_json::json!({
        "name": spec.name,
        "source": spec.source,
        "bucket_size_ns": spec.bucket_size_ns,
        "columns": columns,
        "refresh_lag_ns": spec.refresh_lag_ns,
        "max_interval_per_job_ns": spec.max_interval_per_job_ns,
    })
}

fn aggregate_from_json(item: &Json) -> Option<ContinuousAggregateSpec> {
    let text = |item: &Json, field: &str| item[field].as_str().map(str::to_owned);
    Some(ContinuousAggregateSpec {
        name: text(item, "name")?,
        source: text(item, "source")?,
        bucket_size_ns: item["bucket_size_ns"].as_u64()?,
        columns: item["columns"]
            .as_array()?
            .iter()
            .map(|column| {
                Some(ContinuousAggregateColumn {
                    alias: text(column, "alias")?,
                    source_column: text(column, "source_column")?,
                    agg: AggregationType::from_str(column["aggregate"].as_str()?)?,
                })
            })
            .collect::<Option<_>>()?,
        refresh_lag_ns: item["refresh_lag_ns"].as_u64()?,
        max_interval_per_job_ns: item["max_interval_per_job_ns"].as_u64()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_aggregate_reads_back_as_it_was_stored() {
        for agg in ["avg", "min", "max", "sum", "count", "first", "last"] {
            let column = ContinuousAggregateColumn {
                alias: "a \"b\"".to_string(),
                source_column: "*".to_string(),
                agg: AggregationType::from_str(agg).expect(agg),
            };
            let spec = ContinuousAggregateSpec {
                name: "n".to_string(),
                source: "s".to_string(),
                bucket_size_ns: 300_000_000_001,
                columns: vec![column],
                refresh_lag_ns: 7,
                max_interval_per_job_ns: u64::MAX,
            };
            let text = aggregate_to_json(&spec).to_string();
            let read = ::serde_json::from_str(&text)
                .ok()
                .and_then(|item| aggregate_from_json(&item))
                .expect(&text);
            assert_eq!(format!("{read:?}"), format!("{spec:?}"));
        }
    }

    #[test]
    fn an_unreadable_list_is_not_replaced() {
        let db = RedDB::new();
        let broken = JsonValue::String("[{\"name\"".to_string());
        db.store
            .try_set_storage_metadata(AGGREGATES, &broken)
            .expect("store");
        let before = db.store.try_get_storage_metadata(AGGREGATES).expect("read");
        let spec = ContinuousAggregateSpec::from_durations("a", "s", "1m", vec![], "0s", "1d");
        db.continuous_aggregates().register(spec.expect("spec"));
        let error = db.save_aggregate("a").expect_err("the list is broken");
        assert!(error.to_string().contains("can't be read"), "{error}");
        let after = db.store.try_get_storage_metadata(AGGREGATES).expect("read");
        assert_eq!(after, before);
    }
}
