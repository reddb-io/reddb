//! Runtime ordering: ORDER BY comparison, sort, and top-K.
//!
//! Extracted from `join_filter.rs` as part of the join_filter
//! directory refactor (parent re-exports the whole module).
use super::*;

pub(crate) fn compare_runtime_order(
    left: &UnifiedRecord,
    right: &UnifiedRecord,
    clauses: &[OrderByClause],
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> Ordering {
    compare_runtime_order_with_db(None, left, right, clauses, table_name, table_alias)
}

pub(crate) fn compare_runtime_order_with_db(
    db: Option<&RedDB>,
    left: &UnifiedRecord,
    right: &UnifiedRecord,
    clauses: &[OrderByClause],
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> Ordering {
    let host = RuntimeOrderingHost {
        db,
        table_name,
        table_alias,
    };
    reddb_engine::query::runtime::ordering::compare_runtime_order_with_host(
        &host,
        left,
        right,
        clauses,
        table_name,
        table_alias,
    )
}

pub(crate) fn sort_records_by_order_by(
    records: &mut Vec<UnifiedRecord>,
    order_by: &[OrderByClause],
    table_name: Option<&str>,
    table_alias: Option<&str>,
) {
    sort_records_by_order_by_with_db(None, records, order_by, table_name, table_alias)
}

pub(crate) fn sort_records_by_order_by_with_db(
    db: Option<&RedDB>,
    records: &mut Vec<UnifiedRecord>,
    order_by: &[OrderByClause],
    table_name: Option<&str>,
    table_alias: Option<&str>,
) {
    let host = RuntimeOrderingHost {
        db,
        table_name,
        table_alias,
    };
    reddb_engine::query::runtime::ordering::sort_records_by_order_by_with_host(
        &host,
        records,
        order_by,
        table_name,
        table_alias,
    )
}

/// Whether the `REDDB_DISABLE_TOPK` kill-switch is set. Cached so a
/// `std::env::var` lookup doesn't land in the per-query hot path once
/// the binary is warm.
pub(crate) fn topk_disabled() -> bool {
    static FLAG: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *FLAG.get_or_init(|| {
        std::env::var("REDDB_DISABLE_TOPK")
            .ok()
            .map(|v| matches!(v.as_str(), "1" | "true" | "on" | "yes"))
            .unwrap_or(false)
    })
}

pub(crate) fn sort_or_top_k_records_with_db(
    db: Option<&RedDB>,
    records: &mut Vec<UnifiedRecord>,
    order_by: &[OrderByClause],
    offset: Option<u64>,
    limit: Option<u64>,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) {
    let host = RuntimeOrderingHost {
        db,
        table_name,
        table_alias,
    };
    reddb_engine::query::runtime::ordering::sort_or_top_k_records_with_host(
        &host,
        records,
        order_by,
        offset,
        limit,
        table_name,
        table_alias,
    )
}

pub(crate) fn top_k_records_by_order_by_with_db(
    db: Option<&RedDB>,
    records: &mut Vec<UnifiedRecord>,
    order_by: &[OrderByClause],
    k: usize,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) {
    let host = RuntimeOrderingHost {
        db,
        table_name,
        table_alias,
    };
    reddb_engine::query::runtime::ordering::top_k_records_by_order_by_with_host(
        &host,
        records,
        order_by,
        k,
        table_name,
        table_alias,
    )
}

pub(crate) fn compare_runtime_optional_values(
    left: Option<&Value>,
    right: Option<&Value>,
    nulls_first: bool,
) -> Ordering {
    reddb_engine::query::runtime::ordering::compare_runtime_optional_values(
        &crate::runtime::execution_context::secret_query_input,
        left,
        right,
        nulls_first,
    )
}

pub(crate) fn try_sort_records_by_order_by_with_db(
    db: Option<&RedDB>,
    records: &mut Vec<UnifiedRecord>,
    order_by: &[OrderByClause],
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> crate::RedDBResult<()> {
    let host = RuntimeOrderingHost {
        db,
        table_name,
        table_alias,
    };
    reddb_engine::query::runtime::ordering::try_sort_records_by_order_by_with_host(
        &host,
        records,
        order_by,
        table_name,
        table_alias,
    )
}

pub(crate) fn try_sort_or_top_k_records_with_db(
    db: Option<&RedDB>,
    records: &mut Vec<UnifiedRecord>,
    order_by: &[OrderByClause],
    offset: Option<u64>,
    limit: Option<u64>,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> crate::RedDBResult<()> {
    let host = RuntimeOrderingHost {
        db,
        table_name,
        table_alias,
    };
    reddb_engine::query::runtime::ordering::try_sort_or_top_k_records_with_host(
        &host,
        records,
        order_by,
        offset,
        limit,
        table_name,
        table_alias,
    )
}

struct RankedRecord<'a> {
    clauses: &'a [OrderByClause],
    keys: Vec<Option<Value>>,
    position: usize,
    record: UnifiedRecord,
}

impl Ord for RankedRecord<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        for ((left, right), clause) in self.keys.iter().zip(&other.keys).zip(self.clauses) {
            let order =
                reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed(
                    &crate::runtime::execution_context::secret_query_input,
                    left.as_ref(),
                    right.as_ref(),
                    clause.ascending,
                    clause.nulls_first,
                );
            if order != Ordering::Equal {
                return order;
            }
        }
        self.position.cmp(&other.position)
    }
}

impl PartialOrd for RankedRecord<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for RankedRecord<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for RankedRecord<'_> {}

pub(in crate::runtime) struct FilteredTopK<'a> {
    host: RuntimeOrderingHost<'a>,
    clauses: &'a [OrderByClause],
    window: usize,
    ceiling: usize,
    seen: usize,
    scratch: Vec<Option<Value>>,
    best: std::collections::BinaryHeap<RankedRecord<'a>>,
}

impl<'a> FilteredTopK<'a> {
    pub(in crate::runtime) fn new(
        db: &'a RedDB,
        clauses: &'a [OrderByClause],
        table_name: &'a str,
        table_alias: &'a str,
        window: usize,
    ) -> crate::RedDBResult<Self> {
        let ceiling = crate::runtime::materialization_limit::max_materialized_rows(db)?;
        Ok(Self {
            host: RuntimeOrderingHost {
                db: Some(db),
                table_name: Some(table_name),
                table_alias: Some(table_alias),
            },
            clauses,
            window,
            ceiling,
            seen: 0,
            scratch: Vec::new(),
            best: std::collections::BinaryHeap::with_capacity(window.min(ceiling)),
        })
    }

    pub(in crate::runtime) fn push(&mut self, record: UnifiedRecord) -> crate::RedDBResult<()> {
        use reddb_engine::query::runtime::ordering::FallibleOrderingHost;

        if self.window == 0 {
            return Ok(());
        }
        if self.best.len() < self.window {
            crate::runtime::materialization_limit::check(
                "sort",
                self.best.len() + 1,
                self.ceiling,
            )?;
        }
        self.scratch.clear();
        for clause in self.clauses {
            self.scratch.push(self.host.try_resolve_field(
                &record,
                &clause.field,
                self.host.table_name,
                self.host.table_alias,
            )?);
        }
        let candidate = RankedRecord {
            clauses: self.clauses,
            keys: std::mem::take(&mut self.scratch),
            position: self.seen,
            record,
        };
        self.seen += 1;
        if self.best.len() < self.window {
            self.best.push(candidate);
        } else if let Some(mut worst) = self.best.peek_mut() {
            self.scratch = if candidate < *worst {
                std::mem::replace(&mut *worst, candidate).keys
            } else {
                candidate.keys
            };
        }
        Ok(())
    }

    pub(in crate::runtime) fn finish(self) -> Vec<UnifiedRecord> {
        self.best
            .into_sorted_vec()
            .into_iter()
            .map(|entry| entry.record)
            .collect()
    }
}

struct RuntimeOrderingHost<'a> {
    db: Option<&'a RedDB>,
    table_name: Option<&'a str>,
    table_alias: Option<&'a str>,
}

impl reddb_engine::query::runtime::ordering::OrderingHost for RuntimeOrderingHost<'_> {
    fn evaluate_expression(
        &self,
        expression: &reddb_rql::ast::Expr,
        record: &UnifiedRecord,
    ) -> Option<Value> {
        super::expr_eval::evaluate_runtime_expr_with_db(
            self.db,
            expression,
            record,
            self.table_name,
            self.table_alias,
        )
    }
    fn secret_query_input(&self, value: Value) -> Option<Value> {
        crate::runtime::execution_context::secret_query_input(value)
    }
    fn record_identity_key(&self, record: &UnifiedRecord) -> String {
        runtime_record_identity_key(record)
    }
    fn topk_disabled(&self) -> bool {
        topk_disabled()
    }
}

impl reddb_engine::query::runtime::ordering::FallibleOrderingHost for RuntimeOrderingHost<'_> {
    type Error = crate::RedDBError;
    fn try_resolve_field(
        &self,
        record: &UnifiedRecord,
        field: &FieldRef,
        table_name: Option<&str>,
        table_alias: Option<&str>,
    ) -> crate::RedDBResult<Option<Value>> {
        let value = resolve_runtime_field(record, field, table_name, table_alias);
        if let Some(secret @ Value::Secret(_)) = value.as_ref() {
            // Keep an unreadable ciphertext incomparable, as before. A read
            // allowance failure is an operating error, never a missing key.
            if let Some(decoded) = try_secret_runtime_input(secret.clone())? {
                return Ok(Some(decoded));
            }
        }
        Ok(value)
    }
    fn try_evaluate_expression(
        &self,
        expression: &reddb_rql::ast::Expr,
        record: &UnifiedRecord,
    ) -> crate::RedDBResult<Option<Value>> {
        super::expr_eval::try_evaluate_runtime_expr_with_db(
            self.db,
            expression,
            record,
            self.table_name,
            self.table_alias,
        )
    }
}
