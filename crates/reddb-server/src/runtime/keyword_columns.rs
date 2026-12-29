//! Column names that are keywords.
//!
//! The parser gives a keyword without quotes in its own spelling: `level`
//! arrives as `LEVEL`. When the table declares that column in another spelling,
//! the statement means the declared column. Without this, the value is stored
//! beside it, where no rule of the column sees it.
use super::index_columns::{is_keyword_in_capitals, split_root};
use super::RedDBRuntime;
use crate::physical::CollectionContract;
use reddb_rql::ast::{QueryExpr, ReturningItem};

impl RedDBRuntime {
    /// Give the keyword names of a write the spelling that its table declares.
    /// Must run before the rights and masks of the columns are checked.
    ///
    /// A name in quotes, a name that the table declares as it stands and a name
    /// that it doesn't declare at all stay as they are.
    ///
    /// Also gives the fields of documents their names without `body.`.
    pub(crate) fn resolve_keyword_columns(&self, mut expr: QueryExpr) -> QueryExpr {
        self.resolve_body_fields(&mut expr);
        let (table, names) = match &expr {
            QueryExpr::Insert(q) => (&q.table, &q.keyword_names),
            QueryExpr::Update(q) => (&q.table, &q.keyword_names),
            QueryExpr::Delete(q) => (&q.table, &q.keyword_names),
            _ => return expr,
        };
        if names.is_empty() {
            return expr;
        }
        let Some(contract) = self.db().collection_contract_arc(table) else {
            return expr;
        };
        let renames: Vec<(String, String)> = names
            .iter()
            .filter_map(|name| {
                let declared = declared_name(column_names(&contract), name)?;
                Some((name.clone(), declared.to_owned()))
            })
            .collect();
        for (name, declared) in &renames {
            match &mut expr {
                QueryExpr::Insert(q) => {
                    rename_column(&mut q.columns, name, declared);
                    if let Some(target) = q.on_conflict.as_mut().and_then(|c| c.target.as_mut()) {
                        rename_column(target, name, declared);
                    }
                    rename_returning(&mut q.returning, name, declared);
                }
                QueryExpr::Update(q) => {
                    if let Some(insert) = q.source.as_mut().and_then(|s| s.merge_insert.as_mut()) {
                        rename_column(&mut insert.columns, name, declared);
                    }
                    rename_returning(&mut q.returning, name, declared);
                }
                QueryExpr::Delete(q) => rename_returning(&mut q.returning, name, declared),
                _ => {}
            }
        }
        expr
    }

    /// The column of `TENANT BY (key)` under the name that `table` declares.
    pub(super) fn tenant_column_name(&self, table: &str, column: &str) -> String {
        match self.db().collection_contract_arc(table) {
            Some(contract) => declared_tenant_column(column_names(&contract), column),
            None => column.to_owned(),
        }
    }
}

pub(crate) fn column_names(contract: &CollectionContract) -> impl Iterator<Item = &str> + Clone {
    let columns = contract.declared_columns.iter();
    columns.map(|column| column.name.as_str())
}

/// `column` of a tenancy, with the name that the table declares for it.
///
/// Under another name, a row without a tenant gets it in a second field, and
/// the policy hides the row from its own tenant. Up to v1.62.26 the name was
/// saved as `KEY`. Only the first name of a path is looked up.
pub(crate) fn declared_tenant_column<'a>(
    declared: impl Iterator<Item = &'a str> + Clone,
    column: &str,
) -> String {
    let (root, path) = split_root(column);
    match declared_name(declared, root) {
        Some(name) if is_keyword_in_capitals(root) => format!("{name}{path}"),
        _ => column.to_owned(),
    }
}

/// The one declared column that differs from `name` only in case. Nothing if
/// `name` itself is declared.
fn declared_name<'a>(
    declared: impl Iterator<Item = &'a str> + Clone,
    name: &str,
) -> Option<&'a str> {
    if declared.clone().any(|column| column == name) {
        return None;
    }
    let mut found = declared.filter(|column| column.eq_ignore_ascii_case(name));
    let column = found.next()?;
    found.next().is_none().then_some(column)
}

/// A list that also has the name in quotes, or the declared spelling, means two
/// different fields. It stays as it is.
fn rename_column(columns: &mut [String], name: &str, declared: &str) {
    if columns.iter().any(|column| column == declared) {
        return;
    }
    let mut same = columns.iter_mut().filter(|column| *column == name);
    if let (Some(column), None) = (same.next(), same.next()) {
        *column = declared.to_owned();
    }
}

fn rename_returning(items: &mut Option<Vec<ReturningItem>>, name: &str, declared: &str) {
    for item in items.iter_mut().flatten() {
        if let ReturningItem::Column(column) = item {
            if column == name {
                *column = declared.to_owned();
            }
        }
    }
}
