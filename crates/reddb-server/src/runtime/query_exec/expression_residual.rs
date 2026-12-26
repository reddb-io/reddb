//! Indexed reads for a WHERE whose expression predicates trail its plain
//! AND conjuncts (#3074).
//!
//! `WHERE environment = 'stg' AND … AND COALESCE(reconcile_after, '') <= $1`
//! used to read the whole table: one `CompareExpr` anywhere in the filter
//! made the optimistic indexed read ineligible. Here the plain conjuncts name
//! the candidate rows through the lookups the sorted-index and hash paths
//! use, and the canonical table plan applies the complete WHERE, the expression
//! conjuncts included, then ORDER BY and the window, to those candidates
//! exactly as it does to every row of a full scan.
//!
//! [`lookup_filter`] admits a filter when:
//! - it is an AND of conjuncts and every `CompareExpr` is one of them, never
//!   under OR or NOT;
//! - every expression conjunct follows every plain conjunct. A row the index
//!   does not name fails a plain conjunct, and the full scan stops at that
//!   conjunct before it reaches any expression. The expressions are thus
//!   evaluated on exactly the rows the full scan evaluates them on, with the
//!   same results and the same errors;
//! - the expressions are pure: columns, literals, bound parameters,
//!   operators, CAST, CASE, the deterministic built-ins in
//!   [`PURE_SCALAR_FUNCTIONS`] and the [`SESSION_VALUES`]. A writer racing the optimistic read repeats
//!   it, so anything with an effect, a cost or a subquery keeps the old path;
//! - some plain conjunct names a column an index of the table covers.

use super::super::index_store::IndexStore;
use super::*;
use crate::storage::unified::hash_index::HashCandidates;

pub(crate) fn index_trace_enabled() -> bool {
    #[cfg(not(test))]
    {
        static TRACE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *TRACE.get_or_init(|| std::env::var("REDDB_INDEX_TRACE").as_deref() == Ok("1"))
    }
    #[cfg(test)]
    {
        std::env::var("REDDB_INDEX_TRACE").as_deref() == Ok("1")
    }
}

thread_local! {
    /// Reads this thread answered from index candidates under an expression
    /// residual.
    pub(crate) static EXPRESSION_RESIDUAL_READS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// Deterministic scalar built-ins without effects, context reads or cost.
/// Both the typed evaluator and its fallback resolve these names to built-in
/// code only.
const PURE_SCALAR_FUNCTIONS: &[&str] = &[
    "ABS",
    "CEIL",
    "CHARACTER_LENGTH",
    "CHAR_LENGTH",
    "COALESCE",
    "CONCAT",
    "FLOOR",
    "LEFT",
    "LENGTH",
    "LOWER",
    "LTRIM",
    "OCTET_LENGTH",
    "RIGHT",
    "ROUND",
    "RTRIM",
    "SUBSTR",
    "SUBSTRING",
    "TRIM",
    "UPPER",
];

/// Functions without arguments that name the caller. A statement has one caller,
/// so they give every row the same value. The index never sees that value: each
/// candidate is tested with the function itself, like a row of a full scan.
const SESSION_VALUES: &[&str] = &[
    "CURRENT_ROLE",
    "CURRENT_TENANT",
    "CURRENT_USER",
    "SESSION_USER",
    "USER",
];

fn is_session_value(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::FunctionCall { name, args, .. }
            if args.is_empty()
                && SESSION_VALUES
                    .iter()
                    .any(|value| name.eq_ignore_ascii_case(value))
    )
}

/// Whether `filter` compares stored values with a [`SESSION_VALUES`] function
/// and does nothing else but plain tests, like most row policies.
fn is_session_test(filter: &Filter) -> bool {
    fn operand(expr: &Expr) -> bool {
        matches!(expr, Expr::Column { .. } | Expr::Literal { .. }) || is_session_value(expr)
    }
    fn only_plain_and_session(filter: &Filter) -> bool {
        match filter {
            Filter::And(left, right) | Filter::Or(left, right) => {
                only_plain_and_session(left) && only_plain_and_session(right)
            }
            Filter::Not(inner) => only_plain_and_session(inner),
            Filter::CompareExpr { lhs, rhs, .. } => operand(lhs) && operand(rhs),
            Filter::Compare { .. }
            | Filter::In { .. }
            | Filter::Between { .. }
            | Filter::IsNull(_)
            | Filter::IsNotNull(_) => true,
            _ => false,
        }
    }
    super::table::runtime_filter_contains_compare_expr(filter) && only_plain_and_session(filter)
}

/// The plain conjuncts of `filter`, when nothing but [`is_session_test`]
/// follows them. An index can name the candidates of these conjuncts; the
/// caller tests each one with all of `filter`.
pub(crate) fn before_session_tests(filter: &Filter) -> Option<Filter> {
    let conjuncts = conjuncts(filter);
    let plain = conjuncts
        .iter()
        .take_while(|conjunct| !super::table::runtime_filter_contains_compare_expr(conjunct))
        .count();
    let (plain, tests) = conjuncts.split_at(plain);
    if tests.is_empty() || !tests.iter().all(|test| is_session_test(test)) {
        return None;
    }
    all_of(plain)
}

fn all_of(conjuncts: &[&Filter]) -> Option<Filter> {
    conjuncts
        .iter()
        .map(|conjunct| (*conjunct).clone())
        .reduce(|left, right| Filter::And(Box::new(left), Box::new(right)))
}

/// Whether evaluating `expr` twice for the same row is unobservable.
pub(super) fn pure_scalar_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal { .. } | Expr::Column { .. } | Expr::Parameter { .. } => true,
        Expr::BinaryOp { lhs, rhs, .. } => pure_scalar_expr(lhs) && pure_scalar_expr(rhs),
        Expr::UnaryOp { operand, .. }
        | Expr::IsNull { operand, .. }
        | Expr::Cast { inner: operand, .. } => pure_scalar_expr(operand),
        Expr::InList { target, values, .. } => {
            pure_scalar_expr(target) && values.iter().all(pure_scalar_expr)
        }
        Expr::Between {
            target, low, high, ..
        } => pure_scalar_expr(target) && pure_scalar_expr(low) && pure_scalar_expr(high),
        Expr::Case {
            branches, else_, ..
        } => {
            branches
                .iter()
                .all(|(condition, value)| pure_scalar_expr(condition) && pure_scalar_expr(value))
                && else_.as_deref().is_none_or(pure_scalar_expr)
        }
        expr if is_session_value(expr) => true,
        Expr::FunctionCall { name, args, .. } => {
            (name == crate::runtime::rule_columns::FUNCTION
                || name == crate::runtime::rule_columns::ADMITS
                || name == crate::runtime::rule_columns::BOTH
                || name == crate::runtime::rule_columns::GUARD
                || PURE_SCALAR_FUNCTIONS
                    .iter()
                    .any(|pure| name.eq_ignore_ascii_case(pure)))
                && args.iter().all(pure_scalar_expr)
        }
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => false,
    }
}

/// The conjuncts of `filter` in evaluation order.
fn conjuncts(filter: &Filter) -> Vec<&Filter> {
    let mut pending = vec![filter];
    let mut leaves = Vec::new();
    while let Some(filter) = pending.pop() {
        match filter {
            Filter::And(left, right) => {
                pending.push(right);
                pending.push(left);
            }
            other => leaves.push(other),
        }
    }
    leaves
}

fn names_indexed_column(filter: &Filter, indexed: &std::collections::HashSet<String>) -> bool {
    match filter {
        Filter::Compare { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => {
            matches!(field, FieldRef::TableColumn { column, .. } if indexed.contains(column))
        }
        _ => false,
    }
}

/// The plain conjuncts of `filter` that name its index candidates, when
/// `filter` ends in pure expression conjuncts the module documentation
/// admits. `None` leaves the query on the path it took before.
pub(super) fn lookup_filter(filter: &Filter, table: &str, store: &IndexStore) -> Option<Filter> {
    let mut plain = Vec::new();
    let mut expressions = false;
    for conjunct in conjuncts(filter) {
        match conjunct {
            Filter::CompareExpr { lhs, rhs, .. } => {
                if !pure_scalar_expr(lhs) || !pure_scalar_expr(rhs) {
                    return None;
                }
                expressions = true;
            }
            _ if is_session_test(conjunct) => expressions = true,
            // An expression under OR or NOT, or a plain test after an
            // expression, would change which rows evaluate the expression.
            _ if expressions || super::table::runtime_filter_contains_compare_expr(conjunct) => {
                return None;
            }
            _ => plain.push(conjunct),
        }
    }
    if !expressions {
        return None;
    }
    let indexed = store.indexed_columns_set(table);
    if !plain
        .iter()
        .any(|conjunct| names_indexed_column(conjunct, &indexed))
    {
        return None;
    }
    all_of(&plain)
}

/// Candidate rows for `lookup`, from the lookups the sorted-index and hash
/// paths use: a superset of the rows `lookup` admits, or `None` when no index
/// answers it. Admission failures are authoritative. `every_row`: the
/// statement does not stop at a `LIMIT`.
pub(super) fn candidates(
    lookup: &Filter,
    table: &str,
    store: &IndexStore,
    every_row: bool,
) -> RedDBResult<Option<HashCandidates>> {
    let mut ids = store.paged_btree_lookup_for_query(table, lookup, &[])?.0;
    if ids.is_none() {
        ids = super::indexed_scan::try_sorted_index_lookup(lookup, table, store, None)?;
    }
    if ids.is_none() {
        if let Some((column, key)) = super::helpers::extract_index_candidate(lookup) {
            if let Some(index) = store.find_hash_index_for_column(table, &column) {
                let found = store
                    .hash_lookup(table, index.hash_lookup_name().as_ref(), &key)
                    .map_err(|error| {
                        RedDBError::Internal(format!("hash index lookup failed: {error}"))
                    })?;
                // A miss does not rule out rows equal to the literal under
                // SQL coercion: only a hit names candidates.
                ids = (!found.is_empty()).then_some(found);
            }
        }
    }
    if ids.is_none() && every_row {
        ids = store.paged_btree_wide_lookup(table, lookup)?;
    }
    if index_trace_enabled() {
        eprintln!(
            "expression_residual_lookup table={table} filter={lookup:?} candidates={:?}",
            ids.as_ref().map(|ids| ids.len())
        );
    }
    if ids.is_some() {
        EXPRESSION_RESIDUAL_READS.with(|reads| reads.set(reads.get() + 1));
    }
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::EXPRESSION_RESIDUAL_READS;
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;

    /// The plain conjuncts of the STG reconcile query (#3074).
    const BASE: &str = "environment = 'stg' AND park_id = 'p1' \
                        AND completed_at IS NULL AND streamed_at IS NOT NULL";

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Path {
        /// Index candidates under the expression residual.
        Indexed,
        /// The read the query took before #3074.
        Old,
        /// Either; only the result is checked.
        Any,
    }

    struct Case {
        sql: String,
        params: Vec<Value>,
        path: Path,
    }

    fn case(sql: &str, path: Path) -> Case {
        Case {
            sql: sql.replace("{base}", BASE),
            params: Vec::new(),
            path,
        }
    }

    fn cases() -> Vec<Case> {
        use Path::{Any, Indexed, Old};
        let mut cases = vec![
            // Controls without expressions: the paths they took before.
            case("SELECT * FROM {t} WHERE {base}", Any),
            case(
                "SELECT * FROM {t} WHERE {base} AND reconcile_after IS NULL",
                Any,
            ),
            // COALESCE over NULL, empty, past, boundary and future values.
            case(
                "SELECT * FROM {t} WHERE {base} \
                 AND COALESCE(reconcile_after, '') <= '2026-11-15T00:00:00Z'",
                Indexed,
            ),
            case(
                "SELECT * FROM {t} WHERE {base} AND COALESCE(reconcile_after, '') = ''",
                Indexed,
            ),
            case(
                "SELECT * FROM {t} WHERE {base} \
                 AND COALESCE(reconcile_after, '9999') > '2026-11-15T00:00:00Z'",
                Indexed,
            ),
            case(
                "SELECT * FROM {t} WHERE {base} AND UPPER(environment) = 'STG'",
                Indexed,
            ),
            // Expressions over columns no index covers.
            case(
                "SELECT id, note FROM {t} WHERE {base} AND UPPER(note) = 'HELLO'",
                Indexed,
            ),
            case(
                "SELECT id FROM {t} WHERE {base} AND LENGTH(note) > 4",
                Indexed,
            ),
            case(
                "SELECT id, attempts FROM {t} WHERE {base} AND CAST(attempts AS TEXT) = '2'",
                Indexed,
            ),
            case(
                "SELECT id FROM {t} WHERE {base} AND attempts * 2 >= 4",
                Indexed,
            ),
            // NULL semantics.
            case(
                "SELECT id FROM {t} WHERE {base} AND COALESCE(note, 'none') = 'none'",
                Indexed,
            ),
            case(
                "SELECT id FROM {t} WHERE {base} AND COALESCE(attempts, -1) < 0",
                Indexed,
            ),
            // The parser may lower NOT IN to a negated filter: either path.
            case(
                "SELECT id FROM {t} WHERE {base} AND UPPER(note) NOT IN ('HELLO', 'OTHER')",
                Any,
            ),
            case(
                "SELECT id FROM {t} WHERE {base} \
                 AND CASE WHEN attempts IS NULL THEN 0 ELSE attempts END >= 1",
                Indexed,
            ),
            // A plain test no index answers, then two expressions.
            case(
                "SELECT id FROM {t} WHERE {base} AND attempts >= 1 AND UPPER(note) = 'HELLO'",
                Indexed,
            ),
            case(
                "SELECT id FROM {t} WHERE {base} AND UPPER(note) = 'HELLO' \
                 AND COALESCE(reconcile_after, '') <> ''",
                Indexed,
            ),
            // ORDER BY and the window run over the candidates.
            case(
                "SELECT id, window_start FROM {t} WHERE {base} \
                 AND COALESCE(reconcile_after, '') <= '2026-11-15T00:00:00Z' \
                 ORDER BY window_start DESC, id LIMIT 3",
                Indexed,
            ),
            case(
                "SELECT id, reconcile_after FROM {t} WHERE {base} \
                 AND COALESCE(reconcile_after, '') <= '2026-12-31T00:00:00Z' \
                 ORDER BY reconcile_after, id LIMIT 4 OFFSET 1",
                Indexed,
            ),
            // A range on the index after the equality prefix.
            case(
                "SELECT id FROM {t} WHERE environment = 'stg' AND park_id = 'p2' \
                 AND completed_at IS NULL AND streamed_at IS NOT NULL \
                 AND window_start >= '2026-11-10' \
                 AND COALESCE(reconcile_after, '') <= '2026-11-15T00:00:00Z'",
                Indexed,
            ),
            // The expression fails on exactly the rows it failed on before.
            case(
                "SELECT id FROM {t} WHERE {base} AND 1 / (attempts - attempts) > 0",
                Indexed,
            ),
            case(
                "SELECT id FROM {t} WHERE environment = 'nowhere' AND park_id = 'p1' \
                 AND 1 / (attempts - attempts) > 0",
                Any,
            ),
            // An expression under OR or NOT.
            case(
                "SELECT id FROM {t} WHERE {base} AND (UPPER(note) = 'HELLO' OR attempts = 3)",
                Old,
            ),
            case(
                "SELECT id FROM {t} WHERE UPPER(note) = 'HELLO' OR park_id = 'p1'",
                Old,
            ),
            case(
                "SELECT id FROM {t} WHERE {base} AND NOT (UPPER(note) = 'HELLO')",
                Old,
            ),
            // An expression before a plain test.
            case(
                "SELECT id FROM {t} WHERE UPPER(environment) = 'STG' AND park_id = 'p1' \
                 AND completed_at IS NULL",
                Old,
            ),
            // No plain test an index covers.
            case(
                "SELECT id FROM {t} WHERE attempts >= 0 AND UPPER(note) = 'HELLO'",
                Old,
            ),
            // A function outside the pure set.
            case(
                "SELECT id FROM {t} WHERE {base} AND REVERSE(note) = 'olleh'",
                Old,
            ),
        ];
        let params = |values: [&str; 3]| values.map(Value::text).to_vec();
        cases.push(Case {
            sql: "SELECT id, reconcile_after FROM {t} WHERE environment = $1 AND park_id = $2 \
                  AND completed_at IS NULL AND streamed_at IS NOT NULL \
                  AND COALESCE(reconcile_after, '') <= $3"
                .into(),
            params: params(["stg", "p1", "2026-11-15T00:00:00Z"]),
            path: Indexed,
        });
        cases.push(Case {
            sql: "SELECT id, note FROM {t} WHERE environment = $1 AND park_id = $2 \
                  AND completed_at IS NULL AND streamed_at IS NOT NULL \
                  AND UPPER(note) = UPPER($3)"
                .into(),
            params: params(["stg", "p2", "hello"]),
            path: Indexed,
        });
        cases
    }

    fn reads() -> u64 {
        EXPRESSION_RESIDUAL_READS.with(|reads| reads.get())
    }

    /// The operators of a plan from its root, with the scan labels that
    /// execute alike folded together.
    fn operators(node: &crate::storage::query::planner::CanonicalLogicalNode) -> Vec<String> {
        let mut operators = Vec::new();
        let mut node = Some(node);
        while let Some(current) = node {
            operators.push(match current.operator.as_str() {
                "table_scan" | "index_seek" | "index_skip_scan" => "scan".to_string(),
                other => other.to_string(),
            });
            node = current.children.first();
        }
        operators
    }

    /// The candidate plan runs the operators the scan's plan runs.
    fn assert_plans_match(runtime: &RedDBRuntime, cases: &[Case]) {
        use crate::storage::query::planner::CanonicalPlanner;
        use reddb_rql::ast::QueryExpr;
        let db = runtime.db();
        let planner = CanonicalPlanner::new(&db);
        for case in cases {
            let sql = case.sql.replace("{t}", "jobs");
            let QueryExpr::Table(query) = reddb_rql::parser::parse(&sql).expect("parse").query
            else {
                panic!("table query: {sql}")
            };
            let scan = planner.build(&QueryExpr::Table(query.clone()));
            let candidates = planner.build_over_candidates(&query, 1);
            assert_eq!(operators(&candidates.root), operators(&scan.root), "{sql}");
        }
    }

    fn exec(runtime: &RedDBRuntime, sql: &str) {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }

    /// The columns and rows of a read, each row rendered field by field, or
    /// its error. Rows are sorted unless the query orders them. Without
    /// ORDER BY the columns of `SELECT *` are sampled from rows in an
    /// unspecified order, and a row an UPDATE rewrote names a column the
    /// others lack, so those are not compared.
    fn observe(
        runtime: &RedDBRuntime,
        sql: &str,
        params: &[Value],
    ) -> Result<(Vec<String>, Vec<String>), String> {
        runtime.invalidate_result_cache();
        let result = runtime
            .execute_query_with_params(sql, params)
            .map_err(|error| error.to_string())?
            .result;
        let mut rows = result
            .records
            .iter()
            .map(|record| {
                let mut values = record
                    .iter_fields()
                    .map(|(name, value)| format!("{name}={value:?}"))
                    .collect::<Vec<_>>();
                values.sort();
                values.join(", ")
            })
            .collect::<Vec<_>>();
        let ordered = sql.contains("ORDER BY");
        if !ordered {
            rows.sort();
        }
        let columns = if ordered || !sql.starts_with("SELECT * ") {
            result.columns
        } else {
            Vec::new()
        };
        Ok((columns, rows))
    }

    /// `observe`, checking which read answered.
    fn observe_indexed(
        runtime: &RedDBRuntime,
        case: &Case,
    ) -> Result<(Vec<String>, Vec<String>), String> {
        let sql = case.sql.replace("{t}", "jobs");
        let before = reads();
        let observed = observe(runtime, &sql, &case.params);
        let indexed = reads() > before;
        match case.path {
            Path::Indexed => assert!(indexed, "expected index candidates: {sql}"),
            Path::Old => assert!(!indexed, "expected the previous read: {sql}"),
            Path::Any => {}
        }
        observed
    }

    fn rows() -> Vec<String> {
        (0..400)
            .map(|i| {
                let text = |value: Option<String>| {
                    value.map_or_else(|| "NULL".to_string(), |value| format!("'{value}'"))
                };
                let environment = if i % 7 == 0 { "prd" } else { "stg" };
                let completed_at =
                    (i % 3 != 0).then(|| format!("2026-11-{:02}T00:00:00Z", 1 + i % 28));
                let streamed_at =
                    (i % 4 != 1).then(|| format!("2026-11-{:02}T01:00:00Z", 1 + i % 27));
                let window_start = format!("2026-11-{:02}T{:02}:00:00Z", 1 + i % 28, i % 24);
                let reconcile_after = match (i / 5) % 5 {
                    0 => None,
                    1 => Some(String::new()),
                    2 => Some("2026-10-01T00:00:00Z".to_string()),
                    3 => Some("2026-12-31T00:00:00Z".to_string()),
                    _ => Some("2026-11-15T00:00:00Z".to_string()),
                };
                let attempts = if i % 6 == 0 {
                    "NULL".to_string()
                } else {
                    (i % 4).to_string()
                };
                let note = match (i / 25) % 4 {
                    0 => None,
                    1 => Some("hello"),
                    2 => Some("HeLLo"),
                    _ => Some("other"),
                };
                format!(
                    "('job-{i:04}', '{environment}', 'p{}', {}, {}, '{window_start}', {}, {attempts}, {})",
                    i % 5,
                    text(completed_at),
                    text(streamed_at),
                    text(reconcile_after),
                    text(note.map(str::to_string)),
                )
            })
            .collect()
    }

    fn create_and_fill(runtime: &RedDBRuntime, table: &str) {
        exec(
            runtime,
            &format!(
                "CREATE TABLE {table} (id TEXT PRIMARY KEY, environment TEXT, park_id TEXT, \
                 completed_at TEXT, streamed_at TEXT, window_start TEXT, reconcile_after TEXT, \
                 attempts INTEGER, note TEXT)"
            ),
        );
        for batch in rows().chunks(100) {
            exec(
                runtime,
                &format!(
                    "INSERT INTO {table} (id, environment, park_id, completed_at, streamed_at, \
                     window_start, reconcile_after, attempts, note) VALUES {}",
                    batch.join(", ")
                ),
            );
        }
    }

    /// Results with indexes equal the full-scan results, before and after
    /// changes the published indexes have not seen.
    fn differential(runtime: &RedDBRuntime, indexes: &[&str], checkpoint: bool) {
        create_and_fill(runtime, "jobs");
        if checkpoint {
            runtime.checkpoint().expect("rows on disk");
        }
        let cases = cases();
        let scanned = cases
            .iter()
            .map(|case| {
                let before = reads();
                let observed = observe(runtime, &case.sql.replace("{t}", "jobs"), &case.params);
                assert_eq!(reads(), before, "no index yet: {}", case.sql);
                observed
            })
            .collect::<Vec<_>>();
        assert!(
            scanned
                .iter()
                .filter_map(|observed| observed.as_ref().ok())
                .any(|(_, rows)| rows.len() > 1),
            "the fixture must select rows"
        );
        assert!(
            scanned.iter().any(Result::is_err),
            "the fixture must make an expression fail"
        );
        for index in indexes {
            exec(runtime, index);
        }
        if checkpoint {
            runtime.checkpoint().expect("indexes on disk");
        }
        assert_plans_match(runtime, &cases);
        for (case, expected) in cases.iter().zip(&scanned) {
            let actual = observe_indexed(runtime, case);
            assert_eq!(&actual, expected, "{}", case.sql);
        }

        for statement in [
            "INSERT INTO {t} (id, environment, park_id, completed_at, streamed_at, window_start, \
             reconcile_after, attempts, note) VALUES ('job-late', 'stg', 'p1', NULL, \
             '2026-11-02T00:00:00Z', '2026-11-30T00:00:00Z', NULL, 2, 'Hello')",
            "UPDATE {t} SET reconcile_after = '2026-12-31T00:00:00Z' WHERE id = 'job-0006'",
            "UPDATE {t} SET completed_at = '2026-11-20T00:00:00Z' WHERE id = 'job-0066'",
            "DELETE FROM {t} WHERE id = 'job-0036'",
        ] {
            exec(runtime, &statement.replace("{t}", "jobs"));
        }
        let indexed = cases
            .iter()
            .map(|case| observe_indexed(runtime, case))
            .collect::<Vec<_>>();
        // Without its indexes the table is scanned, as before #3074.
        for index in indexes {
            let name = index.split_whitespace().nth(2).expect("index name");
            exec(runtime, &format!("DROP INDEX {name} ON jobs"));
        }
        let mut mismatches = Vec::new();
        for (case, actual) in cases.iter().zip(&indexed) {
            let before = reads();
            let expected = observe(runtime, &case.sql.replace("{t}", "jobs"), &case.params);
            assert_eq!(reads(), before, "no index left: {}", case.sql);
            if *actual != expected {
                mismatches.push(format!(
                    "{}\n  indexed: {actual:?}\n  scanned: {expected:?}",
                    case.sql
                ));
            }
        }
        assert!(
            mismatches.is_empty(),
            "after changes:\n{}",
            mismatches.join("\n")
        );
    }

    #[test]
    fn expression_residual_matches_the_scan_over_resident_indexes() {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        differential(
            &runtime,
            &[
                "CREATE INDEX jobs_environment ON jobs (environment) USING HASH",
                "CREATE INDEX jobs_window_start ON jobs (window_start) USING BTREE",
            ],
            false,
        );
    }

    #[test]
    fn expression_residual_matches_the_scan_over_paged_composite_indexes() {
        let directory = tempfile::tempdir().expect("directory");
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("jobs.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("runtime");
        drop(runtime.background_tasks.take());
        differential(
            &runtime,
            &[
                "CREATE INDEX jobs_window ON jobs \
                 (environment, park_id, completed_at, streamed_at, window_start, id)",
                "CREATE INDEX jobs_reconcile ON jobs \
                 (environment, park_id, completed_at, streamed_at, reconcile_after, id)",
            ],
            true,
        );
    }

    #[test]
    fn only_trailing_pure_expression_conjuncts_are_admitted() {
        use reddb_rql::ast::QueryExpr;
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        exec(&runtime, "CREATE TABLE t (a TEXT, b TEXT, c INTEGER)");
        exec(&runtime, "CREATE INDEX t_a ON t (a) USING HASH");
        let store = runtime.index_store_ref();
        let lookup = |predicate: &str| {
            let sql = format!("SELECT a FROM t WHERE {predicate}");
            let QueryExpr::Table(query) = reddb_rql::parser::parse(&sql).expect("parse").query
            else {
                panic!("table query")
            };
            let filter = reddb_rql::sql_lowering::effective_table_filter(&query).expect("filter");
            super::lookup_filter(&filter, "t", store).map(|lookup| format!("{lookup:?}"))
        };
        let plain = lookup("a = 'x' AND c > 1").map(|_| ());
        assert_eq!(
            plain, None,
            "a filter without expressions is not this path's"
        );
        let admitted = lookup("a = 'x' AND c > 1 AND UPPER(b) = 'Y' AND COALESCE(c, 0) + 1 > 2")
            .expect("trailing pure expressions");
        assert!(!admitted.contains("CompareExpr"), "{admitted}");
        assert!(
            admitted.contains("\"a\"") && admitted.contains("\"c\""),
            "{admitted}"
        );
        for session in [
            "a = 'x' AND b = CURRENT_TENANT()",
            "a = 'x' AND CURRENT_USER() = b AND UPPER(b) = 'Y'",
            "a = 'x' AND (b = SESSION_USER() OR c = 1)",
            "a = 'x' AND NOT (b = CURRENT_ROLE())",
        ] {
            let admitted = lookup(session).expect(session);
            assert!(
                !admitted.contains("CURRENT") && !admitted.contains("SESSION"),
                "{admitted}"
            );
        }
        for rejected in [
            "UPPER(b) = 'Y' AND a = 'x'",
            "a = 'x' AND (UPPER(b) = 'Y' OR c = 1)",
            "a = 'x' AND NOT (UPPER(b) = 'Y')",
            "a = 'x' AND UPPER(b) = 'Y' AND c > 1",
            "c > 1 AND UPPER(b) = 'Y'",
            "a = 'x' AND EMBED(b) IS NOT NULL",
            "a = 'x' AND (b = CURRENT_USER() OR UPPER(b) = 'Y')",
            "b = CURRENT_TENANT() AND a = 'x'",
            "a = 'x' AND PG_TRY_ADVISORY_LOCK(c) = true",
        ] {
            assert_eq!(lookup(rejected), None, "{rejected}");
        }
    }
}
