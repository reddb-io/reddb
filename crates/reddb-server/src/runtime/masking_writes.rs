use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use reddb_engine::query::parameters::visit_expr;
use reddb_rql::ast::{
    AlterOperation, AlterTableQuery, CreateViewQuery, Expr, FieldRef, InsertQuery,
    OnConflictAction, QueryExpr, SelectItem, SqlDmlSource, TableSource, UpdateQuery, MASKED_EXPR,
};
use reddb_types::catalog::SubscriptionDescriptor;

use super::authz::denied_columns::{is_path, readable_names};
use super::authz::policy_columns::collect_filter_columns;
use super::authz::privilege::collect_nested_read_tables;
use super::execution_context::current_caller_is_privileged;
use super::impl_core_result_cache_scopes::{collect_table_refs, reads_universal_source};
use super::masking::{canonical_masking_table_key, TableMaskingPlan};
use super::virtual_columns::expand_with_marks;
use super::RedDBRuntime;
use crate::api::{RedDBError, RedDBResult};

struct Relation<'a> {
    runtime: &'a RedDBRuntime,
    table: &'a str,
    alias: Option<&'a str>,
    plan: Option<TableMaskingPlan>,
}

impl Relation<'_> {
    fn is_named(&self, qualifier: &str) -> bool {
        let table = self.table.rsplit('.').next().unwrap_or(self.table);
        qualifier.eq_ignore_ascii_case(table)
            || self
                .alias
                .is_some_and(|alias| qualifier.eq_ignore_ascii_case(alias))
    }
    fn masks(&self, column: &str) -> bool {
        self.plan.as_ref().is_some_and(|plan| plan.covers(column))
    }
    fn masks_any(&self, name: &str) -> bool {
        self.plan.as_ref().is_some_and(|plan| {
            let mut names = readable_names(name, plan.holds_documents()).into_iter();
            names.any(|name| plan.covers(&name))
        })
    }
}

fn column_name(field: &FieldRef) -> Option<String> {
    let (qualifier, column) = match field {
        FieldRef::TableColumn { table, column } => (table, column),
        FieldRef::NodeProperty { alias, property } | FieldRef::EdgeProperty { alias, property } => {
            (alias, property)
        }
        FieldRef::NodeId { .. } => return None,
    };
    Some(if qualifier.is_empty() {
        column.clone()
    } else {
        format!("{qualifier}.{column}")
    })
}

fn strip_qualifier<'a>(name: &'a str, qualifier: &str) -> Option<&'a str> {
    let (first, rest) = name.split_once('.')?;
    first.eq_ignore_ascii_case(qualifier).then_some(rest)
}

fn reads_masked(name: &str, relations: &[Relation<'_>]) -> bool {
    let name = strip_qualifier(name, "public").unwrap_or(name);
    if relations.iter().any(|relation| relation.masks(name)) {
        return true;
    }
    if let Some((qualifier, column)) = name.split_once('.') {
        let named = || {
            relations
                .iter()
                .filter(|relation| relation.is_named(qualifier))
        };
        if named().any(|relation| relation.masks_any(column)) {
            return true;
        }
        let has_column = |relation: &Relation<'_>| {
            relations.len() == 1
                || (!is_path(column) && relation.runtime.declares_column(relation.table, column))
        };
        if named().next().is_some() && named().all(has_column) {
            return false;
        }
    }
    relations.iter().any(|relation| relation.masks_any(name))
}

fn find_column(expr: &Expr, masked: impl Fn(&str) -> bool) -> Option<String> {
    let mut found = None;
    visit_expr(expr, &mut |node| {
        if let (None, Expr::Column { field, .. }) = (&found, node) {
            found = column_name(field).filter(|name| masked(name));
        }
    });
    found
}

fn unredacted<'a>(plan: &'a TableMaskingPlan, redact: &[String]) -> Vec<&'a str> {
    let redacts = |column: &str| {
        redact.iter().any(|field| {
            let field = if plan.holds_documents() {
                strip_qualifier(field, "body").unwrap_or(field)
            } else {
                field.as_str()
            };
            field == "*"
                || field.eq_ignore_ascii_case(column)
                || (plan.holds_documents() && field.eq_ignore_ascii_case("body"))
        })
    };
    plan.masked_columns()
        .filter(|column| !redacts(column))
        .collect()
}

fn copy_refusal(table: &str, column: &str) -> String {
    format!(
        "the statement copies `{column}` in `{table}`, which is masked for you; it needs UNMASK on that column"
    )
}

fn condition_refusal(column: &str) -> String {
    format!(
        "the statement chooses rows by `{column}`, which is masked for you; it needs UNMASK on that column"
    )
}

fn check_events(
    table: &str,
    plan: Option<&TableMaskingPlan>,
    subscription: &SubscriptionDescriptor,
) -> Result<(), String> {
    let shown = plan.map_or_else(Vec::new, |plan| {
        unredacted(plan, &subscription.redact_fields)
    });
    if shown.is_empty() {
        return Ok(());
    }
    Err(format!(
        "events of `{table}` would carry `{}`, which is masked for you; add it to REDACT, or it needs UNMASK on that column",
        shown.join("`, `")
    ))
}

impl RedDBRuntime {
    pub(crate) fn check_masked_columns(&self, expr: &QueryExpr) -> Result<(), String> {
        if let QueryExpr::CreateTable(create) = expr {
            if !create.subscriptions.is_empty() {
                let plan = self.masking_plan_of_new_table(create);
                for subscription in &create.subscriptions {
                    check_events(&create.name, plan.as_ref(), subscription)?;
                }
            }
            return Ok(());
        }
        if !self.has_masked_tables() {
            return Ok(());
        }
        if !self.inner.views.read().is_empty() {
            let read = match expr {
                QueryExpr::DropView(_) | QueryExpr::RefreshMaterializedView(_) => Vec::new(),
                QueryExpr::CreateView(create) => tables_of(&create.query),
                _ => tables_of(expr),
            };
            let read: Vec<&str> = read.iter().map(String::as_str).collect();
            self.check_masked_views(&read)?;
        }
        self.check_masked_condition(expr)?;
        match expr {
            QueryExpr::Update(update) => self.check_masked_update(update),
            QueryExpr::Insert(insert) => self.check_masked_upsert(insert),
            QueryExpr::AlterTable(alter) => {
                let Some(plan) = self.masking_plan_for_caller(&alter.name) else {
                    return Ok(());
                };
                for operation in &alter.operations {
                    match operation {
                        AlterOperation::DropColumnMasking { column }
                        | AlterOperation::SetColumnMasking { column, .. }
                        | AlterOperation::DropColumn(column)
                        | AlterOperation::RenameColumn { from: column, .. }
                            if plan.function_for(column).is_some() =>
                        {
                            return Err(format!(
                                "column `{column}` of `{}` is masked for you; changing it needs UNMASK on that column",
                                alter.name
                            ));
                        }
                        AlterOperation::EnableEvents(subscription)
                        | AlterOperation::AddSubscription {
                            descriptor: subscription,
                            ..
                        } => check_events(&alter.name, Some(&plan), subscription)?,
                        _ => {}
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
    pub(crate) fn check_masked_column_stays(&self, alter: &AlterTableQuery) -> RedDBResult<()> {
        for (index, operation) in alter.operations.iter().enumerate() {
            let (AlterOperation::DropColumn(column)
            | AlterOperation::RenameColumn { from: column, .. }) = operation
            else {
                continue;
            };
            let lifted = alter.operations[..index].iter().any(|earlier| {
                matches!(earlier, AlterOperation::DropColumnMasking { column: name } if name == column)
            });
            crate::bail_if!(!lifted && self.is_masked_column(&alter.name, column), InvalidOperation, "column `{column}` of `{0}` is masked and the stored rows keep its value; to change it anyway, first remove the mask with ALTER TABLE {0} ... DROP MASKED, which makes the stored value readable",
                    alter.name);
        }
        Ok(())
    }
    fn relation<'a>(&'a self, table: &'a str, alias: Option<&'a str>) -> Relation<'a> {
        Relation {
            runtime: self,
            table,
            alias,
            plan: self.masking_plan_for_caller(table),
        }
    }
    fn written_relations<'a>(
        &'a self,
        table: &'a str,
        source: Option<&'a SqlDmlSource>,
    ) -> Vec<Relation<'a>> {
        let target_alias = source.and_then(|source| source.target_alias.as_deref());
        let mut relations = vec![self.relation(table, target_alias)];
        if let Some(source) = source {
            relations.push(self.relation(&source.table, source.alias.as_deref()));
        }
        relations
    }
    fn check_masked_condition(&self, expr: &QueryExpr) -> Result<(), String> {
        let (table, source, filter, condition, order_by) = match expr {
            QueryExpr::Update(update) => (
                &update.table,
                update.source.as_ref(),
                update.filter.as_ref(),
                update.where_expr.as_ref(),
                &update.order_by[..],
            ),
            QueryExpr::Delete(delete) => (
                &delete.table,
                delete.source.as_ref(),
                delete.filter.as_ref(),
                delete.where_expr.as_ref(),
                Default::default(),
            ),
            QueryExpr::Insert(insert) => {
                let Some(clause) = insert.on_conflict.as_ref() else {
                    return Ok(());
                };
                if let Some(target_pred) = clause.target_predicate.as_deref() {
                    let relations = self.written_relations(&insert.table, None);
                    if let Some(column) =
                        find_column(target_pred, |name| reads_masked(name, &relations))
                    {
                        return Err(condition_refusal(&column));
                    }
                }
                match &clause.action {
                    OnConflictAction::DoUpdate { predicate, .. } => (
                        &insert.table,
                        None,
                        None,
                        predicate.as_ref(),
                        Default::default(),
                    ),
                    _ => return Ok(()),
                }
            }
            _ => return Ok(()),
        };
        let relations = self.written_relations(table, source);
        let masked = |name: &str| reads_masked(name, &relations);
        let mut names = BTreeSet::new();
        if let Some(filter) = filter {
            collect_filter_columns(filter, "", None, &mut names);
        }
        for order in order_by {
            match &order.expr {
                Some(expr) => names.extend(find_column(expr, masked)),
                None => names.extend(column_name(&order.field)),
            }
        }
        names.extend(condition.and_then(|condition| find_column(condition, masked)));
        match names.iter().find(|name| masked(name)) {
            None => Ok(()),
            Some(column) => Err(condition_refusal(column)),
        }
    }
    pub(crate) fn check_masked_outer_columns(
        &self,
        table: &str,
        columns: &BTreeSet<String>,
    ) -> RedDBResult<()> {
        let target = [self.relation(table, None)];
        match columns.iter().find(|name| reads_masked(name, &target)) {
            None => Ok(()),
            Some(column) => Err(crate::err!(
                Query,
                "permission denied: {}",
                condition_refusal(column)
            )),
        }
    }
    fn check_masked_update(&self, update: &UpdateQuery) -> Result<(), String> {
        let relations = self.written_relations(&update.table, update.source.as_ref());
        for (index, (column, value)) in update.assignment_exprs.iter().enumerate() {
            let compound = matches!(update.compound_assignment_ops.get(index), Some(Some(_)));
            let read = find_column(value, |name| reads_masked(name, &relations))
                .or_else(|| (compound && relations[0].masks(column)).then(|| column.clone()));
            if let Some(column) = read {
                return Err(copy_refusal(&update.table, &column));
            }
        }
        Ok(())
    }
    fn check_masked_upsert(&self, insert: &InsertQuery) -> Result<(), String> {
        let Some(OnConflictAction::DoUpdate { assignments, .. }) =
            insert.on_conflict.as_ref().map(|clause| &clause.action)
        else {
            return Ok(());
        };
        let target = [self.relation(&insert.table, None)];
        for (_, value) in assignments {
            let read = find_column(value, |name| match strip_qualifier(name, "excluded") {
                Some(column) => insert.source.as_deref().is_some_and(|source| {
                    let position = insert
                        .columns
                        .iter()
                        .position(|name| name.eq_ignore_ascii_case(column));
                    self.selects_masked(source, position)
                }),
                None => reads_masked(name, &target),
            });
            if let Some(column) = read {
                return Err(copy_refusal(&insert.table, &column));
            }
        }
        Ok(())
    }
    fn selects_masked(&self, body: &QueryExpr, position: Option<usize>) -> bool {
        let Ok(mut body) = self.rewrite_view_refs(body.clone()) else {
            return true;
        };
        if reads_universal_source(&body) {
            return true;
        }
        let tables = tables_of(&body);
        let mut masked = false;
        for table in &tables {
            if !self.is_known_relation(table) {
                return true;
            }
            masked |= self.masking_plan_for_caller(table).is_some();
        }
        if !masked {
            return false;
        }
        let QueryExpr::Table(table) = &mut body else {
            return true;
        };
        let plan = self.masking_plan_for_caller(&table.table);
        if !matches!(table.source, None | Some(TableSource::Name(_)))
            || expand_with_marks(self, table, plan.as_ref()).is_err()
        {
            return true;
        }
        let items = match position {
            Some(position) => table.select_items.get(position..=position),
            None => Some(&table.select_items[..]),
        };
        let relations = [self.relation(&table.table, table.alias.as_deref())];
        items.is_none_or(|items| {
            items.is_empty()
                || items.iter().any(|item| {
                    let SelectItem::Expr { expr, .. } = item else {
                        return true;
                    };
                    let mut hides = false;
                    visit_expr(expr, &mut |node| {
                        hides |= match node {
                            Expr::Subquery { .. } => true,
                            Expr::FunctionCall { name, .. } => name == MASKED_EXPR,
                            _ => false,
                        };
                    });
                    hides || find_column(expr, |name| reads_masked(name, &relations)).is_some()
                })
        })
    }
    fn is_known_relation(&self, name: &str) -> bool {
        let db = self.inner.db.snapshot();
        db.store().get_collection(name).is_some()
            || db.collection_contract_arc(name).is_some()
            || super::red_schema::is_virtual_table(name)
            || self.inner.foreign_tables.is_foreign_table(name)
    }
    pub(crate) fn masked_views(&self, names: Option<&[&str]>) -> Vec<String> {
        if !self.has_masked_tables() || current_caller_is_privileged() {
            return Vec::new();
        }
        let asked = |view: &CreateViewQuery| {
            view.materialized
                && names.is_none_or(|names| names.iter().any(|name| same_table(name, &view.name)))
        };
        let views = {
            let views = self.inner.views.read();
            if !views.values().any(|view| asked(view)) {
                return Vec::new();
            }
            views.clone()
        };
        views
            .values()
            .filter(|view| {
                asked(view)
                    && reaches(&views, &view.query, &mut |body| {
                        self.selects_masked(body, None)
                    })
            })
            .map(|view| view.name.clone())
            .collect()
    }
    pub(crate) fn check_masked_views(&self, names: &[&str]) -> Result<(), String> {
        match self.masked_views(Some(names)).first() {
            None => Ok(()),
            Some(view) => Err(format!(
                "materialized view `{view}` can hold values of columns that are masked for you; reading it needs UNMASK on those columns"
            )),
        }
    }
    pub(crate) fn check_masked_source_stays(&self, name: &str) -> RedDBResult<()> {
        if !self.has_masked_tables() {
            return Ok(());
        }
        let views = self.inner.views.read().clone();
        let masked = self.is_masked_table(name)
            || views.values().any(|view| {
                same_table(name, &view.name)
                    && reaches(&views, &view.query, &mut |body| {
                        tables_of(body)
                            .iter()
                            .any(|table| self.is_masked_table(table))
                    })
            });
        let kept = views.values().find(|view| {
            masked
                && view.materialized
                && !same_table(name, &view.name)
                && reaches(&views, &view.query, &mut |body| {
                    tables_of(body).iter().any(|table| {
                        same_table(name, table)
                            || !(self.is_known_relation(table) || views.contains_key(table))
                    })
                })
        });
        match kept {
            None => Ok(()),
            Some(view) => Err(crate::err!(InvalidOperation, "materialized view `{}` can hold values of columns masked in `{name}`; drop that view first",
                view.name)),
        }
    }
}

type Views = HashMap<String, Arc<CreateViewQuery>>;

fn same_table(left: &str, right: &str) -> bool {
    canonical_masking_table_key(left) == canonical_masking_table_key(right)
}

pub(super) fn same_body(left: &QueryExpr, right: &QueryExpr) -> bool {
    let text = |body: &QueryExpr| {
        let text = format!("{body:?}");
        let mut parts = text.split("Span { start: ");
        let mut kept = parts.next().unwrap_or_default().to_string();
        for part in parts {
            kept.push_str(part.split_once(" } }").map_or(part, |(_, rest)| rest));
        }
        kept
    };
    text(left) == text(right)
}

fn tables_of(body: &QueryExpr) -> Vec<String> {
    let mut tables = collect_table_refs(body);
    collect_nested_read_tables(body, &mut tables);
    tables
}

fn reaches(views: &Views, body: &QueryExpr, found: &mut dyn FnMut(&QueryExpr) -> bool) -> bool {
    let mut seen = HashSet::new();
    let mut pending = vec![body];
    while let Some(body) = pending.pop() {
        if found(body) {
            return true;
        }
        for table in tables_of(body) {
            pending.extend(
                views
                    .values()
                    .filter(|view| same_table(&table, &view.name) && seen.insert(&view.name))
                    .map(|view| &*view.query),
            );
        }
    }
    false
}

#[cfg(test)]
#[path = "masking_writes_tests.rs"]
mod tests;
