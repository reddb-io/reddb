//! Key-Value query builder
//!
//! Provides a fluent API for key-value operations on a collection.

use std::sync::Arc;

use crate::storage::query::unified::ExecutionError;
use crate::storage::unified::entity::{EntityData, UnifiedEntity};
use crate::storage::unified::manager::Versions;
use crate::storage::unified::store::UnifiedStore;
use reddb_types::Value;

use super::super::filters::{Filter, FilterAcceptor, WhereClause};
use super::super::types::{MatchComponents, QueryResult, ScoredMatch};

/// Builder for key-value operations on a collection.
///
/// Supports get, set, delete, list, and filtered scans.
///
/// # Examples
///
/// ```rust
/// use reddb_server::storage::{Query as Q, Store};
/// let store = std::sync::Arc::new(Store::new());
/// // Get a single value
/// let result = Q::kv("config").get("theme").execute(&store)?;
///
/// // List all KV pairs
/// let result = Q::kv("config").list().execute(&store)?;
///
/// // Filtered scan
/// let result = Q::kv("config").where_("value").equals("dark").execute(&store)?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone)]
pub struct KvQueryBuilder {
    pub(crate) collection: String,
    pub(crate) operation: KvOperation,
    pub(crate) filters: Vec<Filter>,
}

#[derive(Debug, Clone)]
pub enum KvOperation {
    /// Get a single key
    Get(String),
    /// Set a key to a value (upsert)
    Set(String, Value),
    /// Delete a key
    Delete(String),
    /// List/scan all KV pairs
    List,
}

impl KvQueryBuilder {
    pub fn new(collection: impl Into<String>) -> Self {
        Self {
            collection: collection.into(),
            operation: KvOperation::List,
            filters: Vec::new(),
        }
    }

    /// Get a single value by key
    pub fn get(mut self, key: impl Into<String>) -> Self {
        self.operation = KvOperation::Get(key.into());
        self
    }

    /// Set a key-value pair (creates or updates)
    pub fn set(mut self, key: impl Into<String>, value: Value) -> Self {
        self.operation = KvOperation::Set(key.into(), value);
        self
    }

    /// Delete a key
    pub fn delete(mut self, key: impl Into<String>) -> Self {
        self.operation = KvOperation::Delete(key.into());
        self
    }

    /// List all KV pairs in the collection
    pub fn list(mut self) -> Self {
        self.operation = KvOperation::List;
        self
    }

    /// Add a filter condition for list/scan operations
    pub fn where_(self, field: impl Into<String>) -> WhereClause<Self> {
        WhereClause::new(self, field.into())
    }

    /// Execute the KV operation
    pub fn execute(self, store: &Arc<UnifiedStore>) -> Result<QueryResult, ExecutionError> {
        execute_kv_query(self, store)
    }
}

impl FilterAcceptor for KvQueryBuilder {
    fn add_filter(&mut self, filter: Filter) {
        self.filters.push(filter);
    }
}

fn find_key<T>(
    store: &UnifiedStore,
    collection: &str,
    key: &str,
    project: impl Fn(&UnifiedEntity) -> T,
) -> Result<(Option<T>, usize), ExecutionError> {
    let mut scanned = 0;
    let mut found = None;
    if let Some(manager) = store.get_collection(collection) {
        manager
            .rows(Versions::Latest)
            .each(|entity| {
                scanned += 1;
                let stored = entity.data.as_row().and_then(|row| row.get_field("key"));
                if matches!(stored, Some(Value::Text(value)) if value.as_ref() == key) {
                    found = Some(project(entity));
                    return false;
                }
                true
            })
            .map_err(|error| ExecutionError::new(error.to_string()))?;
    }
    Ok((found, scanned))
}

fn kv_match(entity: UnifiedEntity) -> ScoredMatch {
    ScoredMatch {
        entity,
        score: 1.0,
        components: MatchComponents {
            structured_match: Some(1.0),
            filter_match: true,
            final_score: Some(1.0),
            ..Default::default()
        },
        path: None,
    }
}

/// Execute a KV query operation
fn execute_kv_query(
    query: KvQueryBuilder,
    store: &Arc<UnifiedStore>,
) -> Result<QueryResult, ExecutionError> {
    let start = std::time::Instant::now();

    match query.operation {
        KvOperation::Get(key) => {
            let (entity, scanned) = find_key(store, &query.collection, &key, Clone::clone)?;
            let matches = entity.into_iter().map(kv_match).collect();
            Ok(QueryResult {
                matches,
                scanned,
                execution_time_us: start.elapsed().as_micros() as u64,
                explanation: format!("KV get '{}' in {}", key, query.collection),
            })
        }
        KvOperation::Set(key, value) => {
            let (existing, _) = find_key(store, &query.collection, &key, |row| row.id)?;
            if let Some(id) = existing {
                store
                    .delete(&query.collection, id)
                    .map_err(|error| ExecutionError::new(error.to_string()))?;
            }

            // Insert the new KV pair as a row
            use crate::storage::unified::entity::{EntityKind, RowData};
            use std::collections::HashMap;

            let id = store.next_entity_id();
            let kind = EntityKind::TableRow {
                table: Arc::from(query.collection.as_str()),
                row_id: id.0,
            };
            let key_val = Value::text(key.clone());
            let columns = vec![key_val.clone(), value.clone()];
            let mut named = HashMap::new();
            named.insert("key".to_string(), key_val);
            named.insert("value".to_string(), value);
            let mut row_data = RowData::new(columns);
            row_data.named = Some(Box::new(named));

            let entity = UnifiedEntity::new(id, kind, EntityData::Row(row_data));
            let inserted_id = store
                .insert_auto(&query.collection, entity)
                .map_err(|e| ExecutionError::new(format!("{e:?}")))?;

            let matches = store
                .try_get(&query.collection, inserted_id, usize::MAX)
                .map_err(|error| ExecutionError::new(error.to_string()))?
                .into_iter()
                .map(kv_match)
                .collect();
            Ok(QueryResult {
                matches,
                scanned: 0,
                execution_time_us: start.elapsed().as_micros() as u64,
                explanation: format!("KV set '{}' in {}", key, query.collection),
            })
        }
        KvOperation::Delete(key) => {
            let (existing, scanned) = find_key(store, &query.collection, &key, |row| row.id)?;
            let deleted = match existing {
                Some(id) => store
                    .delete(&query.collection, id)
                    .map_err(|error| ExecutionError::new(error.to_string()))?,
                None => false,
            };
            Ok(QueryResult {
                matches: Vec::new(),
                scanned,
                execution_time_us: start.elapsed().as_micros() as u64,
                explanation: format!(
                    "KV delete '{}' in {} (deleted={})",
                    key, query.collection, deleted
                ),
            })
        }
        KvOperation::List => {
            let mut matches = Vec::new();
            let mut scanned = 0;
            if let Some(manager) = store.get_collection(&query.collection) {
                manager
                    .rows(Versions::Latest)
                    .each(|entity| {
                        scanned += 1;
                        if entity.data.as_row().is_some_and(|row| {
                            row.get_field("key").is_some() && row.get_field("value").is_some()
                        }) && super::super::helpers::apply_filters(entity, &query.filters)
                        {
                            matches.push(kv_match(entity.clone()));
                        }
                        true
                    })
                    .map_err(|error| ExecutionError::new(error.to_string()))?;
            }
            Ok(QueryResult {
                matches,
                scanned,
                execution_time_us: start.elapsed().as_micros() as u64,
                explanation: format!("KV list in {}", query.collection),
            })
        }
    }
}
