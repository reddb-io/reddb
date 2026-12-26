//! The condition of an event subscription: `WITH EVENTS ... WHERE <condition>`.
//!
//! A row passes exactly when a `DELETE` with the same condition would find it.
//! A condition that can't be tested lets no row pass: the server log and
//! `red.subscriptions` say why.

use super::authz::policy_columns::collect_filter_columns;
use super::dml_target_scan::DmlTargetScan;
use super::where_subquery::{any_expr, any_part, is_row_field};
use super::write_names::unknown_column;
use super::{RedDB, RedDBRuntime};
use crate::catalog::{SchemaMode, SubscriptionDescriptor, SubscriptionOperation};
use crate::physical::CollectionContract;
use crate::storage::UnifiedEntity;
use crate::{RedDBError, RedDBResult};
use reddb_rql::ast::{Expr, Filter};
use std::collections::{BTreeSet, HashSet};
use std::sync::{Mutex, OnceLock};

/// Prepare a condition for the rows of `collection`.
pub(super) fn event_filter(db: &RedDB, collection: &str, text: &str) -> RedDBResult<Filter> {
    let mut filter = reddb_rql::parser::parse_event_filter(text)
        .map_err(|error| RedDBError::Query(format!("invalid event filter: {error}")))?;
    let unsupported = |part: &Expr| matches!(part, Expr::Subquery { .. } | Expr::Parameter { .. });
    if any_expr(&filter, &|expr| any_part(expr, unsupported)) {
        return Err(RedDBError::Query(
            "invalid event filter: subqueries and parameters aren't supported here".to_string(),
        ));
    }
    super::query_exec::bind_typed_filter(db, collection, collection, &mut filter);
    super::query_exec::hide_nested_fields(db, collection, collection, &mut filter);
    Ok(filter)
}

/// Why the condition of `subscription` lets no row pass.
pub(super) fn event_filter_error(
    db: &RedDB,
    subscription: &SubscriptionDescriptor,
) -> Option<String> {
    let text = subscription.where_filter.as_deref()?;
    event_filter(db, &subscription.source, text)
        .err()
        .map(|error| error.to_string())
}

/// Look for names in the conditions of `subscriptions` that `contract` doesn't
/// declare. A row without the field has `NULL` there, so `NOT (typo = 1)` lets
/// every row pass. A `STRICT` table refuses such a name. In another table a later
/// row can have the field, so the answer only says it: a text for the message of
/// the statement, or nothing.
pub(super) fn check_event_names<'s>(
    contract: &CollectionContract,
    tenant_column: Option<&str>,
    subscriptions: impl IntoIterator<Item = &'s SubscriptionDescriptor>,
) -> RedDBResult<String> {
    let table = &contract.name;
    let columns = &contract.declared_columns;
    if !contract.declared_model.is_table() || columns.is_empty() {
        return Ok(String::new());
    }
    let mut names = BTreeSet::new();
    let texts = subscriptions
        .into_iter()
        .filter_map(|subscription| subscription.where_filter.as_deref());
    for text in texts {
        // Who tests the condition says what is wrong with it.
        if let Ok(filter) = reddb_rql::parser::parse_event_filter(text) {
            collect_filter_columns(&filter, table, None, &mut names);
        }
    }
    names.retain(|name| {
        let first = name.split('.').next().unwrap_or(name);
        let is_it = |known: &str| known == name || known == first;
        let is_known = is_row_field(name)
            || first == "body"
            || tenant_column.is_some_and(is_it)
            || columns.iter().any(|column| is_it(&column.name));
        !is_known
    });
    let Some(first) = names.first() else {
        return Ok(String::new());
    };
    if contract.schema_mode == SchemaMode::Strict {
        return Err(unknown_column(first, table));
    }
    let names: Vec<_> = names.iter().map(|name| format!("'{name}'")).collect();
    Ok(format!(
        "; the condition names {}, which '{table}' doesn't declare: a row without it has NULL there",
        names.join(", ")
    ))
}

/// An enabled subscription whose condition is ready to test rows.
pub(super) struct EventSubscription {
    pub(super) descriptor: SubscriptionDescriptor,
    filter: Option<Filter>,
}

impl EventSubscription {
    pub(super) fn accepts(
        &self,
        runtime: &RedDBRuntime,
        collection: &str,
        entity: &UnifiedEntity,
    ) -> bool {
        let Some(filter) = &self.filter else {
            return true;
        };
        DmlTargetScan::new(runtime, collection, Some(filter), None)
            .row_matches(entity)
            .unwrap_or_else(|error| {
                report(collection, &self.descriptor, &error, SKIPS_A_ROW);
                false
            })
    }
}

impl RedDBRuntime {
    /// Name each subscription that sends nothing, before its events are missed.
    pub(super) fn warn_about_event_filters(&self) -> usize {
        let mut broken = 0;
        for contract in self.db().collection_contracts() {
            for subscription in contract.subscriptions.iter().filter(|s| s.enabled) {
                let Some(text) = subscription.where_filter.as_deref() else {
                    continue;
                };
                if let Err(error) = event_filter(&self.db(), &contract.name, text) {
                    report(&contract.name, subscription, &error, SENDS_NOTHING);
                    broken += 1;
                }
            }
        }
        broken
    }

    /// The queue that gets the events of `table` whose condition names `column`.
    /// Without the column, `NOT (old = 1)` would let every row pass.
    pub(super) fn events_that_name(&self, table: &str, column: &str) -> Option<String> {
        let contract = self.db().collection_contract_arc(table)?;
        let names_it = |text: &str| {
            // One that can't be read lets no row pass.
            let Ok(filter) = reddb_rql::parser::parse_event_filter(text) else {
                return false;
            };
            let mut read = BTreeSet::new();
            collect_filter_columns(&filter, table, None, &mut read);
            read.iter().any(|name| {
                let first = name.split('.').next().unwrap_or(name);
                name.eq_ignore_ascii_case(column) || first.eq_ignore_ascii_case(column)
            })
        };
        let mut active = contract.subscriptions.iter().filter(|s| s.enabled);
        active
            .find(|s| s.where_filter.as_deref().is_some_and(names_it))
            .map(|s| s.target_queue.clone())
    }

    /// The subscriptions that want events for `operation` on `collection`.
    pub(super) fn event_subscriptions(
        &self,
        collection: &str,
        operation: SubscriptionOperation,
    ) -> Vec<EventSubscription> {
        let Some(contract) = self.db().collection_contract_arc(collection) else {
            return Vec::new();
        };
        contract
            .subscriptions
            .iter()
            .filter(|subscription| {
                subscription.enabled
                    && (subscription.ops_filter.is_empty()
                        || subscription.ops_filter.contains(&operation))
            })
            .filter_map(|subscription| {
                let filter = subscription
                    .where_filter
                    .as_deref()
                    .map(|text| event_filter(&self.db(), collection, text))
                    .transpose();
                match filter {
                    Ok(filter) => Some(EventSubscription {
                        descriptor: subscription.clone(),
                        filter,
                    }),
                    Err(error) => {
                        report(collection, subscription, &error, SENDS_NOTHING);
                        None
                    }
                }
            })
            .collect()
    }
}

const SENDS_NOTHING: &str =
    "this event subscription sends nothing, because its filter can't be tested: create it again";
const SKIPS_A_ROW: &str =
    "no event is sent for some rows, because the filter of this event subscription fails on them";

/// Log a condition that can't be tested, once for each subscription and start.
fn report(
    collection: &str,
    subscription: &SubscriptionDescriptor,
    error: &RedDBError,
    message: &str,
) {
    static REPORTED: OnceLock<Mutex<HashSet<[String; 4]>>> = OnceLock::new();
    let condition = subscription.where_filter.clone().unwrap_or_default();
    let key = [
        collection.to_string(),
        subscription.name.clone(),
        subscription.target_queue.clone(),
        condition,
    ];
    let mut reported = REPORTED
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if reported.insert(key) {
        tracing::warn!(
            collection,
            subscription = %subscription.name,
            queue = %subscription.target_queue,
            %error,
            "{message}"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::EntityKind;
    use crate::RedDBOptions;
    use reddb_types::Value;

    /// Earlier versions could store a condition that is not complete.
    #[test]
    fn a_stored_filter_that_cannot_be_tested_sends_nothing_and_says_so() {
        for (stored, works) in [
            ("no = 1", true),
            ("no = 1 TO other_queue", true),
            ("no = 1 ON ALL TENANTS", true),
            ("no IN ( 1", false),
            ("no = 1 REDACT ( note", false),
            ("no = 1 TO q REDACT ( note )", false),
            ("no IN ( SELECT no FROM t )", false),
        ] {
            let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
            let run = |sql: &str| runtime.execute_query(sql).expect(sql);
            run("CREATE TABLE t (no INT, note TEXT) WITH EVENTS TO q WHERE no = 1");
            let db = runtime.db();
            let mut contract = db.collection_contract("t").expect("contract");
            contract.subscriptions[0].where_filter = Some(stored.to_string());
            db.save_collection_contract(contract).expect("saved");

            run("INSERT INTO t (no, note) VALUES (1, 'a'), (2, 'b')");
            run("DELETE FROM t WHERE no > 0");
            let sent = db
                .store()
                .get_collection("q")
                .expect("queue")
                .query_all(|entity| matches!(entity.kind, EntityKind::QueueMessage { .. }))
                .len();
            assert_eq!(sent, if works { 2 } else { 0 }, "{stored}");

            assert_eq!(runtime.warn_about_event_filters(), usize::from(!works));
            let backfill = runtime.execute_query("EVENTS BACKFILL t TO q");
            assert_eq!(backfill.is_ok(), works, "{stored}");
            let shown = run("SELECT filter_error FROM red.subscriptions");
            let error = shown.result.records[0].get("filter_error").cloned();
            assert_eq!(
                matches!(error, Some(Value::Null)),
                works,
                "{stored}: {error:?}"
            );
        }
    }
}
