//! `body.note` in the `SET` list of a write to documents.
//!
//! A document is stored under the name `body`, so `body.note` is its field
//! `note`, as in a `SELECT`. Taken as a path inside the document, `SET
//! body.note = 'b'` made a field `body` in it, and every later read of `body`
//! returned that field instead of the document.
//!
//! A document can have a field `body` of its own. `body.body` and
//! `body.body.note` name that one and stay as they are here.

use reddb_rql::ast::{visit_expr, Expr, FieldRef, OnConflictAction, QueryExpr};
use reddb_rql::parser::for_each_column;

use super::impl_dml_ttl::resolve_sql_ttl_metadata_key;
use super::RedDBRuntime;
use crate::api::{RedDBError, RedDBResult};
use crate::catalog::CollectionModel;

const EXCLUDED: &str = "excluded";

impl RedDBRuntime {
    /// Write `note` for `body.note` in the `SET` list of an UPDATE and of `ON
    /// CONFLICT DO UPDATE`, on both sides of the `=`.
    pub(super) fn resolve_body_fields(&self, expr: &mut QueryExpr) {
        let joined = matches!(expr, QueryExpr::Update(q) if q.source.is_some());
        let (table, target, taken, assignments, literals) = match expr {
            QueryExpr::Update(q) => {
                let source = q.source.as_ref();
                let alias = source.and_then(|s| s.target_alias.as_ref());
                (
                    &q.table,
                    alias.unwrap_or(&q.table).clone(),
                    source.is_some_and(|s| s.alias.as_ref().unwrap_or(&s.table) == "body"),
                    &mut q.assignment_exprs,
                    Some(&mut q.assignments),
                )
            }
            QueryExpr::Insert(q) => match q.on_conflict.as_mut().map(|clause| &mut clause.action) {
                Some(OnConflictAction::DoUpdate { assignments, .. }) => {
                    (&q.table, q.table.clone(), false, assignments, None)
                }
                _ => return,
            },
            _ => return,
        };
        let field = |field: &FieldRef| resolved(field, &target, taken);
        let mut found = false;
        for (name, value) in assignments.iter() {
            found |= field_of_document(name).is_some();
            visit_expr(value, &mut |part| {
                found |= matches!(part, Expr::Column { field: read, .. } if field(read).is_some());
            });
        }
        if !found || !self.has_documents(table) {
            return;
        }
        for (name, value) in assignments {
            rename(name);
            let mut json = false;
            if !joined {
                visit_expr(value, &mut |part| {
                    if let Expr::FunctionCall { name, .. } = part {
                        json |= matches!(
                            name.to_ascii_uppercase().as_str(),
                            "JSON_TYPEOF"
                                | "JSONB_TYPEOF"
                                | "JSON_EXTRACT_PATH_TEXT"
                                | "JSONB_EXTRACT_PATH_TEXT"
                                | "JSON_BUILD_OBJECT"
                                | "JSON_BUILD_ARRAY"
                        );
                    }
                });
            }
            for_each_column(value, &mut |part| {
                let Expr::Column { field: read, .. } = part else {
                    return;
                };
                let Some(new) = field(read) else { return };
                *read = new;
                if json && matches!(read, FieldRef::TableColumn {table, ..} if table == &target) {
                    *part = Expr::FunctionCall {
                        name: reddb_rql::ast::DOCUMENT_FIELD_EXPR.into(),
                        args: vec![part.clone()],
                        span: reddb_rql::ast::Span::synthetic(),
                    };
                }
            });
        }
        for (name, _) in literals.into_iter().flatten() {
            rename(name);
        }
    }

    /// Refuse `SET body._ttl` and the two others. Such a field ends the
    /// document as soon as a client sends it back with a `PATCH`, or copies it
    /// into a table with `INSERT … SELECT`.
    pub(super) fn refuse_lifetime_fields(&self, expr: &QueryExpr) -> RedDBResult<()> {
        let (table, assignments) = match expr {
            QueryExpr::Update(q) => (&q.table, &q.assignment_exprs),
            QueryExpr::Insert(q) => match q.on_conflict.as_ref().map(|clause| &clause.action) {
                Some(OnConflictAction::DoUpdate { assignments, .. }) => (&q.table, assignments),
                _ => return Ok(()),
            },
            _ => return Ok(()),
        };
        let lifetime = assignments.iter().find_map(|(name, _)| {
            field_of_document(name).filter(|field| resolve_sql_ttl_metadata_key(field).is_some())
        });
        match lifetime {
            Some(field) if self.has_documents(table) => Err(RedDBError::Query(format!(
                "SET body.{field} is not possible: write SET {field} to set how long the \
                 document lives, or use another name for the field"
            ))),
            _ => Ok(()),
        }
    }

    fn has_documents(&self, table: &str) -> bool {
        self.db()
            .collection_contract_arc(table)
            .is_some_and(|contract| contract.declared_model == CollectionModel::Document)
    }
}

/// `_ttl` alone sets how long the row lives, so `body._ttl` keeps its name until
/// it is refused.
fn rename(name: &mut String) {
    if let Some(field) = field_of_document(name) {
        if resolve_sql_ttl_metadata_key(field).is_none() {
            *name = field.to_owned();
        }
    }
}

/// `note` for `body.note`.
fn field_of_document(name: &str) -> Option<&str> {
    let field = name.strip_prefix("body.")?;
    (field != "body" && !field.starts_with("body.")).then_some(field)
}

/// The same field without `body`. `target` is the name of the changed table in
/// the statement. `taken` says that another table is called `body`.
fn resolved(field: &FieldRef, target: &str, taken: bool) -> Option<FieldRef> {
    let FieldRef::TableColumn { table, column } = field else {
        return None;
    };
    if table == target || table.eq_ignore_ascii_case(EXCLUDED) {
        return Some(FieldRef::column(table, field_of_document(column)?));
    }
    // With the table name, because the first part of a path could be the name
    // of a table too.
    (table == "body" && !taken && column != "body" && !column.starts_with("body."))
        .then(|| FieldRef::column(target, column))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_first_body_is_the_document() {
        for (name, field) in [
            ("body.note", Some("note")),
            ("body.pay.net", Some("pay.net")),
            ("body.pay.body", Some("pay.body")),
            ("body", None),
            ("body.body", None),
            ("body.body.note", None),
            ("note", None),
            ("bodyguard.note", None),
        ] {
            assert_eq!(field_of_document(name), field, "{name}");
        }
    }

    #[test]
    fn a_read_field_keeps_its_table() {
        for (table, column, taken, expected) in [
            ("body", "n", false, Some(("docs", "n"))),
            ("body", "pay.net", false, Some(("docs", "pay.net"))),
            ("body", "body.n", false, None),
            ("body", "n", true, None),
            ("docs", "body.n", true, Some(("docs", "n"))),
            ("docs", "n", false, None),
            ("EXCLUDED", "body.n", false, Some(("EXCLUDED", "n"))),
            ("s", "body.n", false, None),
            ("", "n", false, None),
        ] {
            assert_eq!(
                resolved(&FieldRef::column(table, column), "docs", taken),
                expected.map(|(table, column)| FieldRef::column(table, column)),
                "{table}.{column}"
            );
        }
    }
}
