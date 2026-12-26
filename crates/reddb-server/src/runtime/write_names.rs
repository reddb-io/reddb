//! Refuse an UPDATE or DELETE with a name that doesn't exist (B-534, B-422).
//!
//! Every row reads such a name as `NULL`, so `NOT IN`, `NOT` and `IS NULL`
//! would accept all of them, and the statement would change the whole table.
//!
//! 1. A table name or alias counts only as the statement writes it, and a
//!    `STRICT` table has only its declared columns. Anything else is refused.
//!    See [`Spelling`] for the places that read a name in any case.
//! 2. In other tables a row can have a field that nobody declared. A name is
//!    refused there only if no row has the field, the statement doesn't set the
//!    field itself, and the statement would change a row because of that. So
//!    `SET flag = 1 WHERE flag IS NULL` works, and `WHERE idd = 5` finds no row.
//!    This runs the condition once more, so a condition with a function that
//!    does something, such as `EMBED`, is not checked.

use std::rc::Rc;
use std::sync::Arc;

use reddb_engine::query::parameters::{visit_expr, visit_query_expr};
use reddb_engine::query::runtime::field_resolution::parse_runtime_document_path;
use reddb_rql::ast::{
    BinOp, Expr, FieldRef, Filter, OrderByClause, QueryExpr, SelectItem, TableQuery, TableSource,
    UnaryOp, EXISTS_EXPR,
};
use reddb_rql::known_functions::answers_anew;
use reddb_rql::sql_lowering::{expr_to_filter, filter_to_expr};

use super::impl_core_outer_scope::{
    relation_scopes_for_query, selects_in_from, table_scopes, SelectReads,
};
use super::where_subquery::{any_part, is_row_field, output_columns};
use super::RedDBRuntime;
use crate::catalog::SchemaMode;
use crate::physical::CollectionContract;
use crate::{RedDBError, RedDBResult};

/// What the names of a write say. [`Self::settle`] tells it, and only a caller
/// who may run the statement may know it.
#[derive(Default)]
pub(super) struct WriteNames {
    refused: Option<RedDBError>,
    unsure: Option<UnsureWrite>,
}

/// A write that can change rows because no row has one of `fields`.
struct UnsureWrite {
    table: String,
    condition: Expr,
    fields: Vec<UnsureField>,
}

/// A field that no table declares, but that a row can have.
struct UnsureField {
    /// As the statement writes it.
    name: String,
    /// As a row has it: the whole name, and the object that it starts with.
    path: String,
    object: String,
    /// The tables that it can belong to, the innermost first.
    tables: Vec<String>,
    /// The tables of each SELECT around it, and of the write.
    around: Vec<Vec<String>>,
}

impl WriteNames {
    /// Call it after the rights check: it says which fields the tables have.
    pub(super) fn settle(self, runtime: &RedDBRuntime) -> RedDBResult<()> {
        match (self.refused, self.unsure) {
            (Some(error), _) => Err(error),
            (None, Some(write)) => write.settle(runtime),
            (None, None) => Ok(()),
        }
    }
}

impl UnsureWrite {
    fn settle(self, runtime: &RedDBRuntime) -> RedDBResult<()> {
        let mut missing = None;
        for field in &self.fields {
            let Some(table) = field.missing_in(runtime)? else {
                continue;
            };
            // Until the write has its lock, more rows lose the value.
            for table in &field.tables {
                if field.is_being_dropped(runtime, table)? {
                    return Err(unknown_column(&field.name, table));
                }
            }
            missing = missing.or(Some((field, table)));
        }
        let Some((field, table)) = missing else {
            return Ok(());
        };
        let filter = Some(expr_to_filter(&self.condition));
        match runtime.finds_visible_row(&self.table, filter, Some(self.condition))? {
            Some(true) => Err(unknown_column(&field.name, table)),
            _ => Ok(()),
        }
    }
}

impl UnsureField {
    /// The table that has rows, but none with this field.
    fn missing_in(&self, runtime: &RedDBRuntime) -> RedDBResult<Option<&str>> {
        for table in &self.tables {
            let has_it = !self.is_being_dropped(runtime, table)?
                && (runtime.a_row_has(table, &self.object)?
                    || runtime.a_row_has(table, &self.path)?);
            if has_it {
                return Ok(None);
            }
        }
        // Nothing reads the field in a SELECT without rows. There another name
        // would change nothing.
        for tables in &self.around {
            if runtime.first_with_rows(tables)?.is_none() {
                return Ok(None);
            }
        }
        runtime.first_with_rows(&self.tables)
    }

    /// Whether this is a dropped column whose values are being removed from the
    /// rows of `table`.
    fn is_being_dropped(&self, runtime: &RedDBRuntime, table: &str) -> RedDBResult<bool> {
        Ok(runtime.is_being_dropped(table, &self.object)?
            || runtime.is_being_dropped(table, &self.path)?)
    }
}

fn unknown_column(name: &str, table: &str) -> RedDBError {
    RedDBError::Query(format!("unknown column '{name}' in table '{table}'"))
}

/// A table or a SELECT that a field can name.
struct Relation {
    names: Vec<String>,
    /// `None` if its columns come from somewhere else than one stored table.
    table: Option<String>,
    /// How many SELECTs are around it.
    depth: usize,
}

impl Relation {
    fn written(table: &str) -> Self {
        Self {
            names: vec![table.to_string()],
            table: Some(table.to_string()),
            depth: 0,
        }
    }

    fn add_from(query: &QueryExpr, depth: usize, found: &mut Vec<Rc<Self>>) {
        let relation = match query {
            QueryExpr::Join(join) => {
                Self::add_from(&join.left, depth, found);
                Self::add_from(&join.right, depth, found);
                return;
            }
            QueryExpr::Table(table) => {
                let mut names = table_scopes(table);
                // A WITH name is already replaced by its SELECT.
                if let Some(name) = table.table.strip_prefix("__cte_") {
                    names.push(name.to_string());
                }
                let is_stored = matches!(table.source, None | Some(TableSource::Name(_)))
                    && table.expand.is_none()
                    && table.sessionize.is_none();
                Self {
                    names,
                    table: is_stored.then(|| table.table.clone()),
                    depth,
                }
            }
            other => Self {
                names: relation_scopes_for_query(other),
                table: None,
                depth,
            },
        };
        found.push(Rc::new(relation));
    }
}

/// The relations around a field, the innermost first.
type Scope = Rc<[Rc<Relation>]>;

/// Whether the place of a field finds the innermost table by its name in
/// another case too. Conditions and joins read such a name as `NULL`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Spelling {
    Exact,
    AnyCase,
    /// The list of a SELECT: any case, but not for documents and the like.
    AnyCaseInTable,
}

#[derive(Default)]
struct Fields {
    found: Vec<(FieldRef, Scope, Spelling)>,
}

impl Fields {
    /// Every field of `expr`, also those of its SELECTs.
    fn all(&mut self, expr: &Expr, scope: &Scope, spelling: Spelling) {
        visit_expr(expr, &mut |part| match part {
            Expr::Column { field, .. } => self.add(field, scope, spelling),
            Expr::Subquery { query, .. } => self.select(&query.query, scope, true),
            _ => {}
        });
    }

    fn add(&mut self, field: &FieldRef, scope: &Scope, spelling: Spelling) {
        self.found.push((field.clone(), Rc::clone(scope), spelling));
    }

    /// The fields that can make `condition` accept a row that lacks them. With
    /// `negated`, a `NOT` stands around it.
    fn accepting(&mut self, condition: &Expr, negated: bool, scope: &Scope) {
        match condition {
            Expr::BinaryOp {
                op: BinOp::And | BinOp::Or,
                lhs,
                rhs,
                ..
            } => {
                self.accepting(lhs, negated, scope);
                self.accepting(rhs, negated, scope);
            }
            Expr::UnaryOp {
                op: UnaryOp::Not,
                operand,
                ..
            } => self.accepting(operand, !negated, scope),
            Expr::BinaryOp { op, lhs, rhs, .. } => {
                // `f IS NOT DISTINCT FROM NULL` is `f IS NULL`.
                let accepts = op.is_distinctness_comparison() || (*op == BinOp::Ne) != negated;
                self.compared([&**lhs, &**rhs], accepts, scope);
            }
            Expr::IsNull {
                operand,
                negated: is_not,
                ..
            } => self.compared([&**operand], *is_not == negated, scope),
            Expr::InList {
                target,
                values,
                negated: is_not,
                ..
            } => {
                let parts = std::iter::once(&**target).chain(values);
                self.compared(parts, *is_not != negated, scope);
            }
            Expr::Between {
                target,
                low,
                high,
                negated: is_not,
                ..
            } => self.compared([&**target, &**low, &**high], *is_not != negated, scope),
            Expr::FunctionCall { name, args, .. }
                if name == EXISTS_EXPR
                    || matches!(
                        name.as_str(),
                        "LIKE" | "ILIKE" | "STARTS_WITH" | "ENDS_WITH" | "CONTAINS"
                    ) =>
            {
                self.compared(args, negated, scope)
            }
            Expr::Column { .. } => self.compared([condition], negated, scope),
            other => self.compared([other], true, scope),
        }
    }

    /// `accepts`: a `NULL` among `parts` can make the comparison true.
    fn compared<'e>(
        &mut self,
        parts: impl IntoIterator<Item = &'e Expr>,
        accepts: bool,
        scope: &Scope,
    ) {
        for part in parts {
            // A function such as COALESCE can make any value of a NULL.
            if accepts || !stays_null(part) {
                self.all(part, scope, Spelling::Exact);
                continue;
            }
            visit_expr(part, &mut |part| {
                if let Expr::Subquery { query, .. } = part {
                    self.select(&query.query, scope, false);
                }
            });
        }
    }

    /// `all`: every field counts, because the SELECT without its rows can also
    /// change the answer. Otherwise only those that add rows to it.
    fn select(&mut self, query: &QueryExpr, outer: &Scope, all: bool) {
        let mut relations = Vec::new();
        let depth = outer.first().map_or(0, |relation| relation.depth + 1);
        Relation::add_from(query, depth, &mut relations);
        relations.extend(outer.iter().cloned());
        let scope: Scope = relations.into();
        if all {
            let reads = SelectReads::of(query);
            let mut before = reads.fields;
            let mut after = Spelling::Exact;
            if let QueryExpr::Table(table) = query {
                let mut rest = table.clone();
                rest.select_items = Vec::new();
                before = SelectReads::of(&QueryExpr::Table(rest)).fields;
                after = Spelling::AnyCase;
                for item in &table.select_items {
                    let SelectItem::Expr { expr, .. } = item else {
                        continue;
                    };
                    visit_expr(expr, &mut |part| {
                        if let Expr::Column { field, .. } = part {
                            self.add(field, &scope, Spelling::AnyCaseInTable);
                        }
                    });
                }
            }
            for field in &before {
                self.add(field, &scope, Spelling::Exact);
            }
            for field in &reads.fields_after_grouping {
                if !is_output(query, field) {
                    self.add(field, &scope, after);
                }
            }
            for select in &reads.subqueries {
                self.select(select, &scope, true);
            }
        } else {
            for condition in conditions(query) {
                self.accepting(&condition, false, &scope);
            }
            for item in output_columns(query) {
                if let SelectItem::Expr { expr, .. } = item {
                    self.compared([expr], false, &scope);
                }
            }
        }
        let around = match query {
            QueryExpr::Join(join) if join.lateral => &scope,
            _ => outer,
        };
        for select in selects_in_from(query) {
            self.select(select, around, all);
        }
    }
}

/// Whether `expr` is `NULL` as soon as one of its columns is.
fn stays_null(expr: &Expr) -> bool {
    match expr {
        Expr::Column { .. }
        | Expr::Literal { .. }
        | Expr::Parameter { .. }
        | Expr::Subquery { .. } => true,
        Expr::Cast { inner, .. } => stays_null(inner),
        Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand,
            ..
        } => stays_null(operand),
        Expr::BinaryOp {
            op: BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod,
            lhs,
            rhs,
            ..
        } => stays_null(lhs) && stays_null(rhs),
        _ => false,
    }
}

/// The WHERE and HAVING of a SELECT.
fn conditions(query: &QueryExpr) -> Vec<Expr> {
    let of = |expr: &Option<Expr>, filter: &Option<Filter>| {
        expr.clone().or_else(|| filter.as_ref().map(filter_to_expr))
    };
    match query {
        QueryExpr::Table(table) => of(&table.where_expr, &table.filter)
            .into_iter()
            .chain(of(&table.having_expr, &table.having))
            .collect(),
        QueryExpr::Join(join) => of(&None, &join.filter)
            .into_iter()
            .chain(join.having.clone())
            .collect(),
        _ => Vec::new(),
    }
}

/// In GROUP BY, HAVING and ORDER BY a name can also be a column of the answer.
pub(super) fn is_output(query: &QueryExpr, field: &FieldRef) -> bool {
    let FieldRef::TableColumn { table, column } = field else {
        return false;
    };
    table.is_empty()
        && output_columns(query).iter().any(
            |item| matches!(item, SelectItem::Expr { alias: Some(alias), .. } if alias == column),
        )
}

/// SELECTs and views inside each other. Deeper ones are not looked at.
const MAX_DEPTH: usize = 32;

/// Whether a second call of the function `name` can cost or change something.
fn is_effect(name: &str) -> bool {
    const ONLY_READ: [&str; 10] = [
        "CONFIG",
        "CURRENT_DATE",
        "CURRENT_TIME",
        "CURRENT_TIMESTAMP",
        "GEN_RANDOM_UUID",
        "KV",
        "NOW",
        "UUIDV7",
        "UUID_V7",
        "__KV_REF",
    ];
    // An AI provider is asked again, even if its answer stays the same.
    name.eq_ignore_ascii_case("EMBED")
        || (answers_anew(name)
            && !ONLY_READ
                .iter()
                .any(|known| name.eq_ignore_ascii_case(known)))
}

/// What a name means.
enum Meaning {
    Known,
    Unsure(UnsureField),
}

impl RedDBRuntime {
    /// Look at the names of an UPDATE or DELETE. Views must still have their
    /// names.
    pub(super) fn check_write_names(&self, query: &QueryExpr) -> WriteNames {
        let (table, filter, where_expr, set, order_by) = match query {
            // With another table, the statement checks its own names.
            QueryExpr::Update(update) if update.source.is_none() => (
                &update.table,
                &update.filter,
                &update.where_expr,
                &update.assignment_exprs[..],
                &update.order_by[..],
            ),
            QueryExpr::Delete(delete) if delete.source.is_none() => (
                &delete.table,
                &delete.filter,
                &delete.where_expr,
                &[][..],
                &[][..],
            ),
            _ => return WriteNames::default(),
        };
        let is_whole = where_expr.is_some() || filter.is_none();
        if is_whole && self.has_only_own_columns(table, where_expr.as_ref(), set, order_by) {
            return WriteNames::default();
        }
        let condition = where_expr
            .clone()
            .or_else(|| filter.as_ref().map(filter_to_expr));
        let scope: Scope = Rc::new([Rc::new(Relation::written(table))]);

        let mut fields = Fields::default();
        let values = set.iter().map(|(_, value)| value);
        let keys = order_by.iter().filter_map(|key| key.expr.as_ref());
        for expr in condition.iter().chain(keys) {
            fields.all(expr, &scope, Spelling::Exact);
        }
        for value in values {
            fields.all(value, &scope, Spelling::AnyCase);
        }
        for key in order_by.iter().filter(|key| key.expr.is_none()) {
            fields.add(&key.field, &scope, Spelling::Exact);
        }
        for (field, scope, spelling) in &fields.found {
            if let Err(error) = self.meaning(field, scope, *spelling) {
                return WriteNames {
                    refused: Some(error),
                    ..WriteNames::default()
                };
            }
        }

        let Some(condition) = condition else {
            return WriteNames::default();
        };
        // One server of a cluster doesn't know the rows of the others.
        #[cfg(not(target_family = "wasm"))]
        if self.cluster_coordinator().is_some() {
            return WriteNames::default();
        }
        let mut accepting = Fields::default();
        accepting.accepting(&condition, false, &scope);
        let mut fields: Vec<UnsureField> = Vec::new();
        for (field, scope, spelling) in &accepting.found {
            let Ok(Meaning::Unsure(field)) = self.meaning(field, scope, *spelling) else {
                continue;
            };
            let is_set = field.tables.contains(table)
                && set.iter().any(|(column, _)| {
                    *column == field.object || *column == field.path || *column == field.name
                });
            let is_new = fields
                .iter()
                .all(|known| known.path != field.path || known.tables != field.tables);
            if !is_set && is_new {
                fields.push(field);
            }
        }
        let is_checked = !fields.is_empty() && !self.has_effect(&condition, 0);
        let unsure = is_checked.then(|| UnsureWrite {
            table: table.clone(),
            condition,
            fields,
        });
        WriteNames {
            unsure,
            ..WriteNames::default()
        }
    }

    /// Whether a write names only declared columns of its own table. Nearly
    /// every one does, and then there is nothing to look up for each name.
    fn has_only_own_columns(
        &self,
        table: &str,
        condition: Option<&Expr>,
        set: &[(String, Expr)],
        order_by: &[OrderByClause],
    ) -> bool {
        let written = Relation::written(table);
        let Some((_, contract)) = self.stored_table(&written) else {
            return false;
        };
        let is_own = |field: &FieldRef| match field {
            FieldRef::TableColumn { table: of, column } => {
                (of.is_empty() || of == table)
                    && !column.contains('.')
                    && contract.declared_columns.iter().any(|c| c.name == *column)
            }
            _ => false,
        };
        let mut all = order_by
            .iter()
            .all(|key| key.expr.is_some() || is_own(&key.field));
        let keys = order_by.iter().filter_map(|key| key.expr.as_ref());
        let values = set.iter().map(|(_, value)| value);
        for expr in condition.into_iter().chain(keys).chain(values) {
            visit_expr(expr, &mut |part| match part {
                Expr::Column { field, .. } => all &= is_own(field),
                Expr::Subquery { .. } => all = false,
                _ => {}
            });
        }
        all
    }

    /// Whether `expr`, or a SELECT in it, calls a function that must not run a
    /// second time. `depth` counts the SELECTs and views around it.
    fn has_effect(&self, expr: &Expr, depth: usize) -> bool {
        any_part(expr, |part| match part {
            Expr::FunctionCall { name, .. } => is_effect(name),
            Expr::Subquery { query, .. } => self.select_has_effect(&query.query, depth + 1),
            _ => false,
        })
    }

    fn select_has_effect(&self, query: &QueryExpr, depth: usize) -> bool {
        // A view can name itself after a change of names.
        if depth > MAX_DEPTH {
            return true;
        }
        let mut found = conditions(query)
            .iter()
            .any(|expr| self.has_effect(expr, depth));
        // It also enters the parts of each expression.
        visit_query_expr(query, &mut |part| {
            found = found
                || match part {
                    Expr::FunctionCall { name, .. } => is_effect(name),
                    Expr::Subquery { query, .. } => self.select_has_effect(&query.query, depth + 1),
                    _ => false,
                }
        });
        let view = match query {
            QueryExpr::Table(table) => self.inner.views.read().get(&table.table).cloned(),
            _ => None,
        };
        found
            || view.is_some_and(|view| self.select_has_effect(&view.query, depth + 1))
            || selects_in_from(query)
                .into_iter()
                .any(|select| self.select_has_effect(select, depth + 1))
    }

    fn meaning(
        &self,
        field: &FieldRef,
        scope: &[Rc<Relation>],
        spelling: Spelling,
    ) -> RedDBResult<Meaning> {
        let FieldRef::TableColumn { table, column } = field else {
            return Ok(Meaning::Known);
        };
        let name = if table.is_empty() {
            column.clone()
        } else {
            format!("{table}.{column}")
        };
        // The name of a table can have a dot too: the longest one is meant, and
        // of two equal ones the innermost.
        let mut named: Option<(&Rc<Relation>, &str)> = None;
        for relation in scope {
            for known in &relation.names {
                let rest = name.strip_prefix(known.as_str());
                if let Some(rest) = rest.and_then(|rest| rest.strip_prefix('.')) {
                    if named.is_none_or(|(_, shortest)| rest.len() < shortest.len()) {
                        named = Some((relation, rest));
                    }
                }
            }
        }
        let (relations, path) = match named {
            Some((relation, path)) => (std::slice::from_ref(relation), path),
            None => (scope, name.as_str()),
        };
        // A CROSS JOIN has an empty condition.
        if is_row_field(path) || matches!(path, "body" | "*" | "") || path.starts_with("body.") {
            return Ok(Meaning::Known);
        }
        let object = parse_runtime_document_path(path)
            .first()
            .map_or_else(|| path.to_string(), String::clone);
        let is_name = |column: &str| column == object || column == path;

        let mut has_unknown_columns = false;
        let mut strict = None;
        let mut unsure = Vec::new();
        for relation in relations {
            let Some((table, contract)) = self.stored_table(relation) else {
                has_unknown_columns = true;
                continue;
            };
            let tenant = self.tenant_column(table);
            if contract.declared_columns.iter().any(|c| is_name(&c.name))
                || tenant.as_deref().is_some_and(is_name)
            {
                return Ok(Meaning::Known);
            }
            if contract.schema_mode == SchemaMode::Strict && !contract.declared_columns.is_empty() {
                strict = strict.or(Some(table));
            } else {
                unsure.push(table.to_string());
            }
        }
        if named.is_none() {
            let in_another_case = |known: &&String| {
                name.get(..known.len())
                    .is_some_and(|start| start.eq_ignore_ascii_case(known))
                    && name[known.len()..].starts_with('.')
            };
            let own = scope.first().filter(|own| match spelling {
                Spelling::Exact => false,
                Spelling::AnyCase => true,
                Spelling::AnyCaseInTable => !self.is_other_collection(own),
            });
            if own.is_some_and(|own| own.names.iter().any(|name| in_another_case(&name))) {
                return Ok(Meaning::Known);
            }
            let mut names = scope.iter().flat_map(|relation| &relation.names);
            if let Some(known) = names.find(in_another_case) {
                return Err(RedDBError::Query(format!(
                    "unknown table or alias in '{name}'; upper and lower case count, and this statement calls it '{known}'"
                )));
            }
        }
        match strict {
            _ if has_unknown_columns => Ok(Meaning::Known),
            Some(table) if unsure.is_empty() => Err(unknown_column(&name, table)),
            _ => Ok(Meaning::Unsure(UnsureField {
                path: path.to_string(),
                object,
                name,
                tables: unsure,
                around: self.tables_around(scope),
            })),
        }
    }

    /// The tables of each SELECT in `scope`. One that reads something else, such
    /// as a view, is left out.
    fn tables_around(&self, scope: &[Rc<Relation>]) -> Vec<Vec<String>> {
        let views = self.inner.views.read();
        scope
            .chunk_by(|a, b| a.depth == b.depth)
            .filter_map(|relations| {
                let tables = relations.iter().map(|relation| relation.table.clone());
                let tables: Vec<String> = tables.collect::<Option<_>>()?;
                let has_view = tables.iter().any(|table| views.contains_key(table));
                (!has_view).then_some(tables)
            })
            .collect()
    }

    /// The first of `tables` in which the caller sees a row.
    fn first_with_rows<'t>(&self, tables: &'t [String]) -> RedDBResult<Option<&'t str>> {
        for table in tables {
            if self.finds_visible_row(table, None, None)? == Some(true) {
                return Ok(Some(table.as_str()));
            }
        }
        Ok(None)
    }

    /// Whether `relation` is a collection of documents, points or the like.
    fn is_other_collection(&self, relation: &Relation) -> bool {
        relation.table.as_deref().is_some_and(|table| {
            let is_view = self.inner.views.read().contains_key(table);
            !is_view
                && self
                    .db()
                    .collection_contract_arc(table)
                    .is_some_and(|contract| !contract.declared_model.is_table())
        })
    }

    /// `None` for a view, for documents, points and the like, and for a table
    /// that this server doesn't know.
    fn stored_table<'r>(
        &self,
        relation: &'r Relation,
    ) -> Option<(&'r str, Arc<CollectionContract>)> {
        let table = relation.table.as_deref()?;
        if self.inner.views.read().contains_key(table) {
            return None;
        }
        let contract = self.db().collection_contract_arc(table)?;
        contract
            .declared_model
            .is_table()
            .then_some((table, contract))
    }

    /// Whether a row of `table` has `field`. If the table has row policies, only
    /// the rows that the caller sees count.
    fn a_row_has(&self, table: &str, field: &str) -> RedDBResult<bool> {
        if self.is_rls_enabled(table) {
            let has_field = Filter::IsNotNull(FieldRef::column("", field));
            let found = self.finds_visible_row(table, Some(has_field), None)?;
            // Who may not read the table gets no answer about it.
            return Ok(found.unwrap_or(true));
        }
        match self.db().store().get_collection(table) {
            Some(rows) => rows
                .has_row_field(field)
                .map_err(|error| RedDBError::Internal(error.to_string())),
            None => Ok(true),
        }
    }

    /// Whether a SELECT of the caller finds a row. `None` if it can't run: the
    /// caller never wrote it, and the write itself says what is wrong with it.
    fn finds_visible_row(
        &self,
        table: &str,
        filter: Option<Filter>,
        where_expr: Option<Expr>,
    ) -> RedDBResult<Option<bool>> {
        let mut query = TableQuery::new(table);
        query.select_items = vec![SelectItem::Expr {
            expr: Expr::lit(reddb_types::Value::Integer(1)),
            alias: Some("found".to_string()),
        }];
        query.filter = filter;
        query.where_expr = where_expr;
        query.limit = Some(1);
        match self.execute_query_expr(QueryExpr::Table(query)) {
            Ok(answer) => Ok(Some(!answer.result.records.is_empty())),
            Err(RedDBError::Query(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }
}
