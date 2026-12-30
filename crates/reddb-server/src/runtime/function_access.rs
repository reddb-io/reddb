use super::authz::privilege::not_created_by_own_tenant;
use super::execution_context::{
    anonymous_request_active, begin_universal_source_read, caller_account, current_auth_identity,
    current_tenant,
};
use super::expr_eval::aggregate_from_args;
use super::RedDBRuntime;
use crate::auth::Role;
use crate::storage::RedDB;
use crate::{RedDBError, RedDBResult};
use reddb_rql::ast::{QueryExpr, TableQuery};
use reddb_types::Value;

const CHECKED: &[&str] = &[
    "TS_ADAPTIVE_WINDOW",
    "TS_ADAPTIVE_RESET",
    "CA_REGISTER",
    "CA_DROP",
    "CA_STATE",
    "CA_REFRESH",
    "CA_QUERY",
    "HYPERTABLE_DROP_CHUNKS_BEFORE",
    "HYPERTABLE_SWEEP_EXPIRED",
    "HYPERTABLE_SWEEP_ALL_EXPIRED",
    "HYPERTABLE_SET_TTL",
    "HYPERTABLE_GET_TTL",
    "HYPERTABLE_SHOW_CHUNKS",
    "HYPERTABLE_CHUNKS_EXPIRING_WITHIN",
    "HYPERTABLE_PRUNE_CHUNKS",
    "LIST_HYPERTABLES",
    "SHOW_HYPERTABLES",
    "CA_LIST",
    "MODEL_REGISTER",
    "MODEL_DROP",
];

pub(super) fn is_checked(name: &str) -> bool {
    CHECKED.iter().any(|known| name.eq_ignore_ascii_case(known))
}

pub(super) fn check_function_access(db: &RedDB, name: &str, args: &[Value]) -> RedDBResult<()> {
    let Some(caller) = Caller::of_statement(name)? else {
        return Ok(());
    };
    let aggregates = db.continuous_aggregates();
    let first = text(args, 0);
    match (name, first) {
        ("TS_ADAPTIVE_WINDOW", Some(table)) => {
            caller.may_read(table, [1, 2, 4].into_iter().filter_map(|at| text(args, at)))
        }
        ("TS_ADAPTIVE_RESET", _) => caller
            .runtime
            .check_config_write_privilege("runtime.timeseries.adaptive_regions.mode"),
        ("CA_REGISTER", Some(aggregate)) => {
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
        ("LIST_HYPERTABLES" | "SHOW_HYPERTABLES" | "CA_LIST", _) => Ok(()),
        (
            "HYPERTABLE_GET_TTL"
            | "HYPERTABLE_SHOW_CHUNKS"
            | "HYPERTABLE_CHUNKS_EXPIRING_WITHIN"
            | "HYPERTABLE_PRUNE_CHUNKS",
            Some(table),
        ) => caller.may_select(table),
        ("CA_DROP" | "MODEL_DROP", Some(object)) => caller.may_change("drop", object),
        ("HYPERTABLE_SWEEP_ALL_EXPIRED", _) => sweepable_hypertables(db).map(drop),
        (_, Some(object)) => caller.may_change("alter", object),
        (_, None) => Ok(()),
    }
}

pub(super) fn sweepable_hypertables(db: &RedDB) -> RedDBResult<Vec<String>> {
    let names = db.hypertables().list().into_iter().map(|table| table.name);
    let Some(caller) = Caller::of_statement("HYPERTABLE_SWEEP_ALL_EXPIRED")? else {
        return Ok(names.collect());
    };
    let mut sweepable = Vec::new();
    for name in names {
        match caller.may_change("alter", &name) {
            Ok(()) => sweepable.push(name),
            Err(_) if not_created_by_own_tenant(db, &name) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(sweepable)
}

pub(super) fn readable_names(db: &RedDB, name: &str, names: Value) -> RedDBResult<Value> {
    let Some(caller) = Caller::of_statement(name)? else {
        return Ok(names);
    };
    let Value::Array(mut names) = names else {
        return Ok(Value::Null);
    };
    let aggregates = db.continuous_aggregates();
    names.retain(|listed| {
        let Value::Text(listed) = listed else {
            return false;
        };
        if name == "CA_LIST" {
            aggregates
                .spec(listed)
                .is_some_and(|spec| caller.may_select(&spec.source).is_ok())
        } else {
            caller.may_select(listed).is_ok()
        }
    });
    Ok(Value::Array(names))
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

impl<'a> Caller<'a> {
    fn of_statement(function: &'a str) -> RedDBResult<Option<Self>> {
        if current_auth_identity().is_none() && !anonymous_request_active() {
            return Ok(None);
        }
        let runtime = begin_universal_source_read().ok_or_else(|| {
            RedDBError::Query(format!(
                "permission denied: {function} cannot tell who runs the statement"
            ))
        })?;
        Ok(Some(Self { function, runtime }))
    }

    fn may_select(&self, table: &str) -> RedDBResult<()> {
        let select = QueryExpr::Table(TableQuery::new(table));
        self.runtime.validate_vault_table_access(&select)?;
        self.runtime.check_query_privilege(&select).map_err(denied)
    }

    fn may_aggregate<'c>(
        &self,
        source: &str,
        columns: impl IntoIterator<Item = &'c str>,
    ) -> RedDBResult<()> {
        let columns = columns.into_iter().filter(|column| *column != "*");
        self.may_read(source, columns.chain(["ts", "timestamp"]))
    }

    fn may_read<'c>(&self, table: &str, columns: impl Iterator<Item = &'c str>) -> RedDBResult<()> {
        let (function, runtime) = (self.function, &self.runtime);
        self.may_select(table)?;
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
                &caller_account(&username),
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
