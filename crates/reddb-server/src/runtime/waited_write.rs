//! An UPDATE or DELETE that waited for an ALTER TABLE (B-1192).
//!
//! When it was written, all its columns were there. A column that the ALTER
//! TABLE removed or renamed would read as `NULL` in every row, so a condition
//! such as `NOT (old = 1)` would accept all of them. The statement is refused
//! instead. The client can send it again: then it is a statement about the
//! table as it is now.
//!
//! What goes away is noted by name. The definitions don't tell it: rows can
//! have a field that no table declares, and a new column can have the name of
//! the old one.

use std::collections::VecDeque;

use parking_lot::RwLock;
use reddb_rql::ast::{AlterOperation, AlterTableQuery, QueryExpr};
use reddb_rql::{Lexer, Token};

use super::authz::privilege::collect_nested_reads;
use super::impl_core::collections_referenced;
use super::RedDBRuntime;
use crate::{RedDBError, RedDBResult};

/// No statement waits for more changes than this. If one does, it is refused.
const MOST_NOTES: usize = 1_024;

/// The columns and tables that went away. In memory only, because no statement
/// waits across a restart.
#[derive(Default)]
pub(super) struct LostNames(RwLock<Notes>);

#[derive(Default)]
struct Notes {
    /// The newest is the last.
    notes: VecDeque<Note>,
    /// The number of the newest note that was thrown away.
    thrown_away: u64,
}

#[derive(Clone)]
struct Note {
    /// A statement with a smaller number of the definitions began before this.
    definitions: u64,
    table: String,
    /// `None` if the whole table went away.
    column: Option<String>,
}

impl LostNames {
    fn add(&self, note: Note) {
        let mut known = self.0.write();
        known.notes.push_back(note);
        if known.notes.len() > MOST_NOTES {
            if let Some(oldest) = known.notes.pop_front() {
                known.thrown_away = known.thrown_away.max(oldest.definitions);
            }
        }
    }

    /// What went away after `definitions`, or `None` if nobody knows any more.
    fn since(&self, definitions: u64) -> Option<Vec<Note>> {
        let known = self.0.read();
        let newer = known.notes.iter().filter(|n| n.definitions > definitions);
        (known.thrown_away <= definitions).then(|| newer.cloned().collect())
    }
}

impl RedDBRuntime {
    /// Note the columns that `query` dropped or renamed, also if it failed later
    /// on. Call it when the definition has changed, still with its lock.
    pub(super) fn note_lost_columns(&self, query: &AlterTableQuery) {
        for operation in &query.operations {
            if let AlterOperation::DropColumn(column)
            | AlterOperation::RenameColumn { from: column, .. } = operation
            {
                self.note_lost(&query.name, Some(column.clone()));
            }
        }
    }

    /// Note that `table` was dropped. A new one can have its name.
    pub(super) fn note_lost_table(&self, table: &str) {
        self.note_lost(table, None);
    }

    fn note_lost(&self, table: &str, column: Option<String>) {
        // Whoever began before this line has a smaller number.
        self.invalidate_plan_cache();
        self.inner.lost_names.add(Note {
            definitions: self.ddl_epoch(),
            table: table.to_string(),
            column,
        });
    }

    /// Refuse `expr`, an UPDATE or DELETE with the text `sql`, if it names
    /// something that went away since it began with `definitions`. Call it with
    /// the lock, as the last of the checks.
    pub(super) fn refuse_lost_names(
        &self,
        definitions: u64,
        sql: &str,
        expr: &QueryExpr,
    ) -> RedDBResult<()> {
        if !matches!(expr, QueryExpr::Update(_) | QueryExpr::Delete(_)) {
            return Ok(());
        }
        // We hold the statement lock. A drop or rename advances the epoch
        // before releasing its lock, including between retries of a write.
        if self.ddl_epoch() == definitions {
            return Ok(());
        }
        let Some(lost) = self.inner.lost_names.since(definitions) else {
            return Err(RedDBError::Query(
                "too many tables changed while this statement waited; run it again".into(),
            ));
        };
        if lost.is_empty() {
            return Ok(());
        }
        let mut tables = collections_referenced(expr);
        collect_nested_reads(expr, &mut tables);
        for Note { table, column, .. } in lost {
            if !self.is_table_behind(&table, tables.clone()) {
                continue;
            }
            let says = |name: &str| names(sql, |word| is_name_of(word, name));
            let is_own = tables.contains(&table) && says(&table);
            let error = match column {
                Some(column) if is_own && says(&column) => format!(
                    "unknown column '{column}' in table '{table}': it was dropped or renamed while this statement waited"
                ),
                Some(column) if !says(&column) && !self.names_a_view(sql) => continue,
                // Without a new table the statement says itself what is missing.
                None if self.db().store().get_collection(&table).is_none() => continue,
                None if is_own => format!(
                    "table '{table}' was dropped and created again while this statement waited; run it again"
                ),
                // The statement doesn't say these names, so the error doesn't.
                _ => "a table behind a view of this statement was changed while the statement waited; run it again".to_string(),
            };
            return Err(RedDBError::Query(error));
        }
        Ok(())
    }

    /// Whether `sql` reads a view, which can name columns that `sql` doesn't.
    fn names_a_view(&self, sql: &str) -> bool {
        let views = self.inner.views.read();
        names(sql, |word| views.keys().any(|view| is_name_of(word, view)))
    }
}

/// `a.b` can be written with one name in quotes, or as two names.
fn is_name_of(word: &str, name: &str) -> bool {
    let first = name.split('.').next().unwrap_or(name);
    word.eq_ignore_ascii_case(name) || word.eq_ignore_ascii_case(first)
}

/// Whether a word of `sql` outside its text values is one that `is_it` accepts.
/// The word may also mean something else there, such as an alias. That is
/// refused too: to look at each place of a statement could miss one, and then
/// all rows change.
fn names(sql: &str, is_it: impl Fn(&str) -> bool) -> bool {
    let mut lexer = Lexer::new(sql);
    loop {
        let Ok(part) = lexer.next_token() else {
            return true;
        };
        let found = match &part.token {
            Token::Eof => return false,
            Token::String(_) | Token::JsonLiteral(_) => false,
            Token::Ident(name) | Token::QuotedIdent(name) => is_it(name),
            // A keyword can be the name of a column too.
            _ => sql
                .get(part.start.offset as usize..part.end.offset as usize)
                .is_some_and(&is_it),
        };
        if found {
            return true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{is_name_of, LostNames, Note, MOST_NOTES};

    fn names(sql: &str, column: &str) -> bool {
        super::names(sql, |word| is_name_of(word, column))
    }

    #[test]
    fn a_column_is_found_in_every_place_but_a_text() {
        for sql in [
            "DELETE FROM t WHERE NOT (old = 1)",
            "DELETE FROM t WHERE t.OLD IS NULL",
            "DELETE FROM t WHERE \"old\" IS NULL",
            "DELETE FROM t WHERE old.part = 'x'",
            "UPDATE t SET old = 1",
            "UPDATE t SET a = 1 ORDER BY old LIMIT 1 RETURNING id",
            "UPDATE t SET a = 1 RETURNING old",
            "DELETE FROM t WHERE id IN (SELECT id FROM u JOIN v ON u.id = v.old)",
        ] {
            assert!(names(sql, "old"), "{sql}");
        }
        for sql in [
            "DELETE FROM t WHERE name = 'old'",
            "DELETE FROM t WHERE older = 1 -- old",
            "UPDATE t SET doc = {\"old\": 1}",
        ] {
            assert!(!names(sql, "old"), "{sql}");
        }
        assert!(names("DELETE FROM t WHERE level = 1", "level"));
        assert!(names("DELETE FROM t WHERE a.b IS NULL", "a.b"));
        assert!(names("DELETE FROM t WHERE \"a.b\" IS NULL", "a.b"));
        assert!(names("DELETE FROM t WHERE  Key  IS NULL", "key"));
    }

    #[test]
    fn a_statement_from_before_a_forgotten_note_is_not_let_through() {
        let lost = LostNames::default();
        for definitions in 1..=MOST_NOTES as u64 + 5 {
            lost.add(Note {
                definitions,
                table: "t".into(),
                column: None,
            });
        }
        assert!(lost.since(4).is_none());
        assert_eq!(lost.since(5).expect("all are there").len(), MOST_NOTES);
        assert_eq!(lost.since(MOST_NOTES as u64 + 4).expect("one").len(), 1);
        assert!(lost.since(u64::MAX).expect("none").is_empty());
    }
}
