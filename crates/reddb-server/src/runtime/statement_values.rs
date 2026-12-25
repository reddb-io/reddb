//! Values that a statement gets from outside of its tables: a secret from the
//! vault, and the embedding of a constant text from an AI provider.
//!
//! A scan keeps rows locked while it tests them. Reading a secret waits for a
//! write in progress, and that write can need the same rows: then both wait
//! forever (B-840). A provider can take seconds. So a statement gets these
//! values before it reads its first row, and each of them once.
use super::execution_context::{keep_embedding, try_current_secret_value};
use super::where_subquery::{any_expr, any_part};
use crate::RedDBResult;
use reddb_engine::query::parameters::{visit_expr, visit_query_expr};
use reddb_rql::ast::{Expr, Filter, OnConflictAction, QueryExpr};
use reddb_types::Value;
use std::cell::RefCell;

#[derive(Default)]
struct Wanted {
    secrets: Vec<String>,
    embeddings: Vec<(Value, Option<Value>)>,
}

impl Wanted {
    fn add(&mut self, part: &Expr) {
        match part {
            Expr::Subquery { query, .. } => self.add_query(&query.query),
            Expr::FunctionCall { name, args, .. } if name.eq_ignore_ascii_case("__SECRET_REF") => {
                let path = args.first().and_then(super::expr_eval::expr_path_text);
                self.secrets.extend(path);
            }
            Expr::FunctionCall { name, args, .. } if name.eq_ignore_ascii_case("EMBED") => {
                let constant = |arg: &Expr| match arg {
                    Expr::Literal { value, .. } => Some(value.clone()),
                    _ => None,
                };
                let Some(text) = args.first().and_then(constant) else {
                    return;
                };
                let provider = args.get(1).and_then(constant);
                if provider.is_some() || args.len() < 2 {
                    self.embeddings.push((text, provider));
                }
            }
            _ => {}
        }
    }

    fn add_all(&mut self, expr: &Expr) {
        visit_expr(expr, &mut |part| self.add(part));
    }

    fn add_query(&mut self, query: &QueryExpr) {
        let QueryExpr::Insert(insert) = query else {
            return visit_query_expr(query, &mut |part| self.add(part));
        };
        // The values of an INSERT are worked out before it locks anything.
        if let Some(source) = &insert.source {
            self.add_query(source);
        }
        if let Some(OnConflictAction::DoUpdate {
            assignments,
            predicate,
        }) = insert.on_conflict.as_ref().map(|clause| &clause.action)
        {
            for expr in assignments.iter().map(|(_, expr)| expr).chain(predicate) {
                self.add_all(expr);
            }
        }
    }

    fn get(self) -> RedDBResult<()> {
        for path in &self.secrets {
            try_current_secret_value(path)?;
        }
        for (text, provider) in self.embeddings {
            let embedding = super::expr_eval::embed_text(&text, provider.as_ref())?;
            keep_embedding(text, provider, embedding);
        }
        Ok(())
    }
}

/// Gets the values that `query` needs. Call it when the caller may run the
/// statement, and before the statement reads or locks rows.
pub(super) fn prepare(query: &QueryExpr) -> RedDBResult<()> {
    let mut wanted = Wanted::default();
    wanted.add_query(query);
    wanted.get()
}

/// The same for the condition of a row policy.
pub(super) fn prepare_condition(condition: &Filter) -> RedDBResult<()> {
    let wanted = RefCell::new(Wanted::default());
    any_expr(condition, &|expr| {
        wanted.borrow_mut().add_all(expr);
        false
    });
    wanted.into_inner().get()
}

/// Whether `expr` needs a value from outside of the tables.
pub(super) fn needs_preparation(expr: &Expr) -> bool {
    any_part(expr, |part| {
        matches!(part, Expr::FunctionCall { name, .. }
            if name.eq_ignore_ascii_case("__SECRET_REF") || name.eq_ignore_ascii_case("EMBED"))
    })
}
