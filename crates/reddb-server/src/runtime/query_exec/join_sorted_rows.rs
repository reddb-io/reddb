//! `ORDER BY` of a join, with only the rows in memory that can be in the answer.
//!
//! `LIMIT` and `OFFSET` run directly after the sort. With `LIMIT 10 OFFSET 5`,
//! only the first 15 rows of the order can reach the answer. A row that comes
//! after 15 others is dropped while the join still runs.

use super::*;
use std::cell::OnceCell;

/// At least so many rows come in before the ones that cannot win are dropped.
const MIN_SPARE_ROWS: usize = 1024;

struct SortedRow {
    /// The values of `ORDER BY`, read once.
    keys: Vec<Option<Value>>,
    /// Orders the rows with equal keys. Built only for them.
    identity: OnceCell<String>,
    /// The place in the join, for rows that are equal in everything else.
    position: usize,
    record: UnifiedRecord,
}

impl SortedRow {
    fn identity(&self) -> &str {
        self.identity
            .get_or_init(|| runtime_record_identity_key(&self.record))
    }

    fn compare(&self, other: &Self, clauses: &[OrderByClause]) -> Ordering {
        for ((clause, left), right) in clauses.iter().zip(&self.keys).zip(&other.keys) {
            let ordering =
                reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed(
                    &crate::runtime::execution_context::secret_query_input,
                    left.as_ref(),
                    right.as_ref(),
                    clause.ascending,
                    clause.nulls_first,
                );
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        self.identity()
            .cmp(other.identity())
            .then(self.position.cmp(&other.position))
    }
}

pub(super) struct SortedRows<'a> {
    db: &'a RedDB,
    query: &'a JoinQuery,
    /// `LIMIT` plus `OFFSET`.
    keep: usize,
    rows: Vec<SortedRow>,
    /// The first `keep` rows are the best ones so far, and the worst of them is
    /// the last one.
    pruned: bool,
    next_position: usize,
    left_key: Option<(&'a str, String)>,
}

/// Only a bare, qualified left column survives merging without evaluation.
/// If its value is absent, the merged record can use the other side's value.
fn left_order_key(query: &JoinQuery) -> Option<(&str, String)> {
    let [clause] = query.order_by.as_slice() else {
        return None;
    };
    let (QueryExpr::Table(left), QueryExpr::Table(right)) =
        (query.left.as_ref(), query.right.as_ref())
    else {
        return None;
    };
    let FieldRef::TableColumn { table, column } = &clause.field else {
        return None;
    };
    if query.limit.is_none()
        || clause.expr.is_some()
        || !matches!(query.join_type, JoinType::Inner)
        || table.is_empty()
        || column.starts_with('_')
        || column.contains('.')
        || table != left.alias.as_ref().unwrap_or(&left.table)
        || table == right.alias.as_ref().unwrap_or(&right.table)
        || !matches!(
            reddb_rql::sql_lowering::effective_table_projections(left).as_slice(),
            [] | [Projection::All]
        )
    {
        return None;
    }
    Some((column.as_str(), format!("{table}.{column}")))
}

impl<'a> SortedRows<'a> {
    pub(super) fn new(db: &'a RedDB, query: &'a JoinQuery) -> Self {
        let keep = query.limit.map_or(usize::MAX, |limit| {
            usize::try_from(limit.saturating_add(query.offset.unwrap_or(0))).unwrap_or(usize::MAX)
        });
        Self {
            db,
            query,
            keep,
            rows: Vec::new(),
            pruned: false,
            next_position: 0,
            left_key: left_order_key(query),
        }
    }

    fn keys(&self, record: &UnifiedRecord) -> Vec<Option<Value>> {
        let (left_name, left_alias, right_name, right_alias) =
            runtime_join_table_context(self.query);
        self.query
            .order_by
            .iter()
            .map(|clause| match &clause.expr {
                Some(expr) => crate::runtime::expr_eval::evaluate_runtime_expr_with_db(
                    Some(self.db),
                    expr,
                    record,
                    left_name,
                    left_alias,
                ),
                None => resolve_runtime_join_field(
                    record,
                    &clause.field,
                    left_name,
                    left_alias,
                    right_name,
                    right_alias,
                ),
            })
            .collect()
    }

    fn prune(&mut self) {
        let clauses = &self.query.order_by;
        self.rows
            .select_nth_unstable_by(self.keep - 1, |left, right| left.compare(right, clauses));
        self.rows.truncate(self.keep);
        self.pruned = true;
    }

    pub(super) fn finish(mut self) -> Vec<UnifiedRecord> {
        #[cfg(test)]
        super::super::table::web_visits::record(5, self.next_position);
        let clauses = &self.query.order_by;
        self.rows
            .sort_unstable_by(|left, right| left.compare(right, clauses));
        self.rows.truncate(self.keep);
        self.rows.into_iter().map(|row| row.record).collect()
    }
}

impl JoinOutput for SortedRows<'_> {
    fn can_skip_pair(&self, left: &UnifiedRecord, right: &UnifiedRecord) -> bool {
        let Some((column, qualified)) = &self.left_key else {
            return false;
        };
        if !self.pruned || left.contains_column(qualified) || right.contains_column(qualified) {
            return false;
        }
        let Some(value @ (Value::Integer(_) | Value::BigInt(_))) = left.get(column) else {
            return false;
        };
        let Some(worst @ (Value::Integer(_) | Value::BigInt(_))) =
            self.rows[self.keep - 1].keys[0].as_ref()
        else {
            return false;
        };
        let clause = &self.query.order_by[0];
        // Ties still need the identity and position of the merged record.
        reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed(
            &Some,
            Some(value),
            Some(worst),
            clause.ascending,
            clause.nulls_first,
        )
        .is_gt()
    }

    fn push(&mut self, record: UnifiedRecord) -> RedDBResult<()> {
        if self.keep == 0 {
            return Ok(());
        }
        let row = SortedRow {
            keys: self.keys(&record),
            identity: OnceCell::new(),
            position: self.next_position,
            record,
        };
        self.next_position += 1;
        if self.pruned
            && row
                .compare(&self.rows[self.keep - 1], &self.query.order_by)
                .is_gt()
        {
            return Ok(());
        }
        self.rows.push(row);
        if self.rows.len() >= self.keep.saturating_add(self.keep.max(MIN_SPARE_ROWS)) {
            self.prune();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runtime() -> RedDBRuntime {
        RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime")
    }

    fn join_query(sql: &str) -> JoinQuery {
        match reddb_rql::modes::parse_multi(sql).expect(sql) {
            QueryExpr::Join(query) => query,
            other => panic!("{sql}: {other:?}"),
        }
    }

    /// The order without a limit: compare two rows by the values of `ORDER BY`,
    /// then by their identity, and keep the order of the join otherwise.
    fn full_order(rows: &[UnifiedRecord], query: &JoinQuery) -> Vec<Option<Value>> {
        let mut rows = rows.to_vec();
        rows.sort_by(|left, right| {
            for clause in &query.order_by {
                let FieldRef::TableColumn { column, .. } = &clause.field else {
                    panic!("a column is expected");
                };
                let ordering =
                    reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed(
                        &Some,
                        left.get(column),
                        right.get(column),
                        clause.ascending,
                        clause.nulls_first,
                    );
                if ordering != Ordering::Equal {
                    return ordering;
                }
            }
            runtime_record_identity_key(left).cmp(&runtime_record_identity_key(right))
        });
        rows.iter().map(|row| row.get("place").cloned()).collect()
    }

    #[test]
    fn a_limit_returns_the_first_rows_of_the_full_order() {
        let runtime = runtime();
        let db = runtime.inner.db.snapshot();
        let rows: Vec<UnifiedRecord> = (0..7_000_i64)
            .map(|place| {
                // Many equal values, NULLs and missing values.
                let mixed = (place * 7_919) % 7_000;
                let mut row = UnifiedRecord::with_capacity(4);
                row.set("place", Value::Integer(place));
                row.set("rid", Value::Integer(mixed / 3));
                match mixed % 41 {
                    0 => {}
                    1 => row.set("k", Value::Null),
                    k => row.set("k", Value::Integer(k)),
                }
                row.set("s", Value::text(format!("s{}", mixed % 13)));
                row
            })
            .collect();
        for order in [
            "a.k",
            "a.k DESC",
            "a.k NULLS FIRST",
            "a.k DESC NULLS LAST",
            "a.s DESC, a.k",
            "a.k, a.s DESC",
        ] {
            for window in [
                "",
                " LIMIT 0",
                " LIMIT 1",
                " LIMIT 10",
                " LIMIT 10 OFFSET 5",
                " LIMIT 1500 OFFSET 700",
                " LIMIT 6999",
                " LIMIT 9000",
            ] {
                let sql =
                    format!("SELECT a.k, b.n FROM a JOIN b ON a.k = b.k ORDER BY {order}{window}");
                let query = join_query(&sql);
                let mut sorted = SortedRows::new(db.as_ref(), &query);
                for row in &rows {
                    sorted.push(row.clone()).expect("push");
                    assert!(sorted.rows.len() <= sorted.keep.max(MIN_SPARE_ROWS).saturating_mul(2));
                }
                let places: Vec<_> = sorted
                    .finish()
                    .iter()
                    .map(|row| row.get("place").cloned())
                    .collect();
                let mut expected = full_order(&rows, &query);
                if let Some(limit) = query.limit {
                    expected.truncate((limit + query.offset.unwrap_or(0)) as usize);
                }
                assert!(places == expected, "{sql}");
            }
        }
    }

    #[test]
    fn skip_only_pairs_strictly_beyond_the_limit_and_offset() {
        let runtime = runtime();
        let query =
            join_query("SELECT a.id FROM a JOIN b ON a.g = b.g ORDER BY a.id LIMIT 2 OFFSET 1");
        let db = runtime.db();
        let mut rows = SortedRows::new(&db, &query);
        let row = |id| {
            let mut record = UnifiedRecord::new();
            record.set("id", Value::Integer(id));
            record
        };
        let right = UnifiedRecord::new();
        assert!(!rows.can_skip_pair(&row(3), &right));
        for id in 0..1200 {
            rows.push(row(id)).unwrap();
        }
        assert!(rows.can_skip_pair(&row(3), &right));
        assert!(!rows.can_skip_pair(&row(2), &right));
        assert!(!rows.can_skip_pair(&row(1), &right));
        assert!(!rows.can_skip_pair(&UnifiedRecord::new(), &row(4)));
        let mut other = row(5);
        other.set("a.id", Value::Integer(1));
        assert!(!rows.can_skip_pair(&row(3), &other));
    }

    #[test]
    fn every_join_with_a_limit_returns_a_part_of_the_answer_without_it() {
        let runtime = runtime();
        let answer = |sql: &str| {
            let result = runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .result;
            result
                .records
                .iter()
                .map(|row| format!("{:?}", ["id", "g", "n"].map(|name| row.get(name))))
                .collect::<Vec<_>>()
        };
        for sql in [
            "CREATE TABLE a (id INT, g INT, s TEXT)",
            "CREATE TABLE b (g INT, n INT, t TEXT)",
        ] {
            answer(sql);
        }
        for block in 0..2 {
            let left: Vec<_> = (block * 100..block * 100 + 100)
                .map(|id| match id % 10 {
                    0 => format!("({id}, NULL, 's{}')", id % 3),
                    _ => format!("({id}, {}, 's{}')", id % 40, id % 3),
                })
                .collect();
            answer(&format!(
                "INSERT INTO a (id, g, s) VALUES {}",
                left.join(", ")
            ));
        }
        let right: Vec<_> = (0..100)
            .map(|n| match n % 25 {
                0 => format!("(NULL, {n}, '{n}')"),
                _ => format!("({}, {n}, '{}')", n % 50, n % 50),
            })
            .collect();
        answer(&format!(
            "INSERT INTO b (g, n, t) VALUES {}",
            right.join(", ")
        ));
        for from in [
            "a JOIN b ON a.g = b.g",
            "a LEFT JOIN b ON a.g = b.g",
            "a RIGHT JOIN b ON a.g = b.g",
            "a FULL JOIN b ON a.g = b.g",
            "a CROSS JOIN b",
            "a JOIN b ON a.g = b.t",
            "a JOIN b ON a.g = b.g WHERE a.id > 50 AND b.n < 80",
            "a LEFT JOIN b ON a.g = b.g WHERE b.n IS NULL",
        ] {
            for order in ["a.s, a.g DESC", "b.n DESC, a.id", "a.id + b.n, a.id"] {
                let sql = format!("SELECT a.id AS id, a.g AS g, b.n AS n FROM {from}");
                let all = answer(&format!("{sql} ORDER BY {order}"));
                let mut plain = answer(&sql);
                let mut rows = all.clone();
                plain.sort();
                rows.sort();
                assert!(rows == plain, "{sql} ORDER BY {order}");
                for (limit, offset) in [(0, 0), (1, 0), (10, 0), (10, 7), (1_200, 30)] {
                    let part = format!("{sql} ORDER BY {order} LIMIT {limit} OFFSET {offset}");
                    let expected: Vec<_> = all.iter().skip(offset).take(limit).cloned().collect();
                    assert!(answer(&part) == expected, "{part}");
                }
            }
        }
    }
}
