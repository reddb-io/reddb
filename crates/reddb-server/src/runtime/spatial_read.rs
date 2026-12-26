//! What `SEARCH SPATIAL` reads for its caller, with the rules of a `SELECT` of
//! the position column.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use reddb_rql::ast::{PolicyAction, SearchCommand};
use reddb_types::Value;

use super::impl_graph_commands::{entity_field, extract_geo_from_entity};
use super::rls_injection::RowPolicyScope;
use super::RedDBRuntime;
use crate::api::{RedDBError, RedDBResult};
use crate::catalog::CollectionModel;
use crate::storage::unified::entity::{EntityData, UnifiedEntity};

/// The collection and the position column of a `SEARCH SPATIAL`.
pub(crate) fn spatial_target(command: &SearchCommand) -> Option<(&str, &str)> {
    match command {
        SearchCommand::SpatialRadius {
            collection, column, ..
        }
        | SearchCommand::SpatialBbox {
            collection, column, ..
        }
        | SearchCommand::SpatialWithinPolygon {
            collection, column, ..
        }
        | SearchCommand::SpatialNearest {
            collection, column, ..
        } => Some((collection.as_str(), column.as_str())),
        _ => None,
    }
}

impl RedDBRuntime {
    /// Refuse a `SEARCH SPATIAL` of a caller who may not read `column` of
    /// `collection`, or who sees it masked.
    pub(crate) fn check_spatial_search(&self, collection: &str, column: &str) -> RedDBResult<()> {
        if super::impl_ddl::is_system_schema_name(collection) && !self.may_read_sensitive_config() {
            return Err(RedDBError::Query(format!(
                "permission denied: only an administrator can search `{collection}`"
            )));
        }
        self.check_collection_privilege(PolicyAction::Select, collection)?;
        self.check_columns_read(collection, [column])?;
        // The masks come after the rights.
        self.check_masked_outer_columns(collection, &BTreeSet::from([column.to_string()]))
    }

    /// Check the rights of the caller, and prepare the read of `collection`.
    /// Keep the answer until the last row is tested.
    pub(super) fn spatial_read<'a>(
        &'a self,
        collection: &'a str,
        column: &'a str,
    ) -> RedDBResult<SpatialRead<'a>> {
        self.check_spatial_search(collection, column)?;
        let policies = self.prepare_row_policies(collection, &[PolicyAction::Select])?;
        let db = self.inner.db.snapshot();
        let is_document = db
            .collection_contract_arc(collection)
            .is_some_and(|contract| contract.declared_model == CollectionModel::Document);
        // Another column can only stand in for a caller who sees all of them.
        let sees_every_column = self.denied_columns(collection).is_none()
            && self.masking_plan_for_caller(collection).is_none();
        Ok(SpatialRead {
            runtime: self,
            collection,
            column,
            columns: db
                .store()
                .get_collection(collection)
                .and_then(|manager| manager.column_schema()),
            any_position: !is_document && sees_every_column,
            limited: self.is_rls_enabled(collection),
            _policies: policies,
        })
    }
}

/// One `SEARCH SPATIAL` whose caller may read the position column.
pub(super) struct SpatialRead<'a> {
    runtime: &'a RedDBRuntime,
    collection: &'a str,
    column: &'a str,
    /// The names of the values of a row that is stored without names.
    columns: Option<Arc<Vec<String>>>,
    /// Whether a row without the column answers with another position it has.
    any_position: bool,
    limited: bool,
    _policies: Option<RowPolicyScope>,
}

impl SpatialRead<'_> {
    /// Whether row policies decide which rows the caller sees.
    pub(super) fn is_limited(&self) -> bool {
        self.limited
    }

    /// Drop the rows that the row policies hide. A policy can read other rows,
    /// so call this without a lock on the collection.
    pub(super) fn retain_allowed(&self, entities: &mut Vec<UnifiedEntity>) {
        if self.limited {
            let mut filters = HashMap::new();
            entities.retain(|entity| {
                self.runtime
                    .search_entity_rls_allowed(self.collection, entity, &mut filters)
            });
        }
    }

    /// Latitude and longitude of a row.
    pub(super) fn position(&self, entity: &UnifiedEntity) -> Option<(f64, f64)> {
        let value = super::index_store::index_field_value_from(self.column, |name| {
            self.field(entity, name)
        });
        if let Some(value) = value {
            return crate::geo::recognize_geo_value(&value);
        }
        match entity.data {
            EntityData::Row(_) | EntityData::Node(_) if self.any_position => {
                extract_geo_from_entity(entity)
            }
            _ => None,
        }
    }

    fn field<'e>(&self, entity: &'e UnifiedEntity, name: &str) -> Option<&'e Value> {
        let EntityData::Row(row) = &entity.data else {
            return entity_field(entity, name);
        };
        let columns = self.columns.as_deref();
        let index = columns.and_then(|columns| columns.iter().position(|column| column == name));
        row.get_field_at(index, name)
    }

    /// The id of a row and its distance from `(lat, lon)`.
    pub(super) fn hit(&self, entity: &UnifiedEntity, lat: f64, lon: f64) -> Option<(u64, f64)> {
        let (row_lat, row_lon) = self.position(entity)?;
        let distance = crate::geo::haversine_km(lat, lon, row_lat, row_lon);
        Some((entity.id.raw(), distance))
    }
}
