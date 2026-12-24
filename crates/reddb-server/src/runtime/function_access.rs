//! SQL functions that take the name of a collection as an argument. The checks
//! of the statement never see that name, so every call is checked here, with
//! the rights of the user who runs the statement.

use super::execution_context::{
    anonymous_request_active, begin_universal_source_read, current_auth_identity, current_tenant,
};
use super::expr_eval::aggregate_from_args;
use super::RedDBRuntime;
use crate::auth::{Role, UserId};
use crate::storage::RedDB;
use crate::{RedDBError, RedDBResult};
use reddb_rql::ast::{DeleteQuery, QueryExpr, TableQuery};
use reddb_types::Value;

const CHECKED: &[&str] = &[
    "TS_ADAPTIVE_WINDOW",
    "CA_REGISTER",
    "CA_DROP",
    "CA_STATE",
    "CA_REFRESH",
    "CA_QUERY",
    "HYPERTABLE_DROP_CHUNKS_BEFORE",
    "HYPERTABLE_SWEEP_EXPIRED",
    "HYPERTABLE_SWEEP_ALL_EXPIRED",
    "HYPERTABLE_SET_TTL",
    "MODEL_REGISTER",
    "MODEL_DROP",
];

/// Whether `name` runs only after `check_function_access`.
pub(super) fn is_checked(name: &str) -> bool {
    CHECKED.iter().any(|known| name.eq_ignore_ascii_case(known))
}

/// Refuse the call when the caller may not do with a statement what the
/// function does. `args` must be the values the function then runs with.
pub(super) fn check_function_access(db: &RedDB, name: &str, args: &[Value]) -> RedDBResult<()> {
    // Embedded use and servers without login have no caller to check.
    if current_auth_identity().is_none() && !anonymous_request_active() {
        return Ok(());
    }
    let caller = Caller {
        function: name,
        runtime: begin_universal_source_read().ok_or_else(|| {
            RedDBError::Query(format!(
                "permission denied: {name} cannot tell who runs the statement"
            ))
        })?,
    };
    let aggregates = db.continuous_aggregates();
    // With a missing or wrong argument, the function returns NULL.
    let first = text(args, 0);
    match (name, first) {
        ("TS_ADAPTIVE_WINDOW", Some(table)) => {
            caller.may_read(table, [1, 2, 4].into_iter().filter_map(|at| text(args, at)))
        }
        ("CA_REGISTER", Some(aggregate)) => {
            // It replaces an aggregate that has the same name. An application
            // that registers its own at every start takes nothing away.
            let same = aggregates.spec(aggregate) == aggregate_from_args(args).flatten()
                && matches!(aggregates.summary(aggregate), Some((_, 0)));
            if aggregates.spec(aggregate).is_some() && !same {
                caller.may_change("drop", aggregate)?;
            }
            match text(args, 1) {
                Some(source) => caller.may_aggregate(source, text(args, 5)),
                None => Ok(()),
            }
        }
        ("CA_STATE" | "CA_REFRESH" | "CA_QUERY", Some(aggregate)) => {
            match aggregates.spec(aggregate) {
                Some(spec) => caller.may_aggregate(
                    &spec.source,
                    spec.columns
                        .iter()
                        .map(|column| column.source_column.as_str()),
                ),
                None => Ok(()),
            }
        }
        ("CA_DROP" | "MODEL_DROP", Some(object)) => caller.may_change("drop", object),
        ("HYPERTABLE_SWEEP_ALL_EXPIRED", _) => db
            .hypertables()
            .list()
            .iter()
            .try_for_each(|table| caller.may_delete_chunks(&table.name)),
        // Without a TTL no row expires.
        ("HYPERTABLE_SET_TTL", Some(table)) if matches!(args.get(1), None | Some(Value::Null)) => {
            caller.may_change("alter", table)
        }
        (name, Some(table)) if name.starts_with("HYPERTABLE_") => caller.may_delete_chunks(table),
        (_, Some(object)) => caller.may_change("alter", object),
        (_, None) => Ok(()),
    }
}

fn text(args: &[Value], at: usize) -> Option<&str> {
    match args.get(at) {
        Some(Value::Text(text)) => Some(text.as_ref()),
        _ => None,
    }
}

fn denied(reason: String) -> RedDBError {
    RedDBError::Query(format!("permission denied: {reason}"))
}

struct Caller<'a> {
    function: &'a str,
    runtime: RedDBRuntime,
}

impl Caller<'_> {
    /// An aggregate also reads the time of each row, from a fixed column.
    fn may_aggregate<'c>(
        &self,
        source: &str,
        columns: impl IntoIterator<Item = &'c str>,
    ) -> RedDBResult<()> {
        let columns = columns.into_iter().filter(|column| *column != "*");
        self.may_read(source, columns.chain(["ts", "timestamp"]))
    }

    /// The function reads every stored row as it is, so it can neither apply
    /// the row policies nor mask a value.
    fn may_read<'c>(&self, table: &str, columns: impl Iterator<Item = &'c str>) -> RedDBResult<()> {
        let (function, runtime) = (self.function, &self.runtime);
        let select = QueryExpr::Table(TableQuery::new(table));
        runtime.validate_vault_table_access(&select)?;
        runtime.check_query_privilege(&select).map_err(denied)?;
        if runtime.is_rls_enabled(table) {
            return Err(RedDBError::Query(format!(
                "permission denied: {function} reads all rows of `{table}`, which has tenancy or row policies; use SELECT"
            )));
        }
        let columns: Vec<&str> = columns.filter(|column| !column.is_empty()).collect();
        if let Some(plan) = runtime.masking_plan_for_caller(table) {
            if let Some(column) = columns.iter().find(|column| plan.covers(column)) {
                return Err(RedDBError::Query(format!(
                    "permission denied: {function} cannot mask column `{column}` of `{table}`; use SELECT"
                )));
            }
        }
        // Some of these reads ignore the case of a name; policies do not.
        let stored = match runtime.db().store().get_collection(table) {
            Some(_) => runtime.table_all_projection_columns(table)?,
            None => Vec::new(),
        };
        let mut names: Vec<String> = stored
            .into_iter()
            .filter(|stored| columns.iter().any(|name| stored.eq_ignore_ascii_case(name)))
            .collect();
        for column in columns {
            names.extend([column.to_string(), column.to_ascii_lowercase()]);
        }
        runtime.check_insert_conflict_select_columns(table, names)
    }

    fn may_delete_chunks(&self, table: &str) -> RedDBResult<()> {
        self.may_change("alter", table)?;
        let delete = QueryExpr::Delete(DeleteQuery {
            table: table.to_string(),
            source: None,
            where_expr: None,
            filter: None,
            returning: None,
            suppress_events: false,
        });
        self.runtime.check_query_privilege(&delete).map_err(denied)
    }

    fn may_change(&self, action: &str, object: &str) -> RedDBResult<()> {
        let Some(auth_store) = self.runtime.inner.auth_store.read().clone() else {
            return Ok(());
        };
        self.runtime
            .check_guarded_change(
                &auth_store,
                action,
                &[object],
                super::authz::privilege::Change::Alters,
            )
            .map_err(denied)?;
        let Some((username, role)) = current_auth_identity() else {
            return Ok(());
        };
        let tenant = current_tenant();
        self.runtime
            .check_ddl_object_privilege(
                &auth_store,
                &UserId::from_parts(tenant.as_deref(), &username),
                role,
                tenant.as_deref(),
                &username,
                action,
                "collection",
                object,
                Role::Write,
            )
            .map_err(denied)
    }
}
