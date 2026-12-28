//! The transaction commands that nearly every client sends, known without the
//! parser.

use reddb_rql::ast::TxnControl;

/// `BEGIN`, `START TRANSACTION`, `COMMIT` or `ROLLBACK` with nothing else in the
/// text than `WORK` or `TRANSACTION`. Everything else is for the parser:
/// options, a savepoint, a comment, a `;`.
pub(super) fn plain_transaction_command(query: &str) -> Option<TxnControl> {
    let mut words = query.split_ascii_whitespace();
    let first = words.next()?;
    let is = |word: &str, name: &str| word.eq_ignore_ascii_case(name);
    let command = if is(first, "BEGIN") || is(first, "START") {
        TxnControl::Begin(None)
    } else if is(first, "COMMIT") {
        TxnControl::Commit
    } else if is(first, "ROLLBACK") {
        TxnControl::Rollback
    } else {
        return None;
    };
    let whole = match words.next() {
        Some(word) => is(word, "TRANSACTION") || is(word, "WORK") && !is(first, "START"),
        None => !is(first, "START"),
    };
    (whole && words.next().is_none()).then_some(command)
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::ast::QueryExpr;
    use reddb_rql::modes::{detect_mode, parse_multi, QueryMode};

    #[test]
    fn a_plain_command_means_what_the_parser_says() {
        for query in [
            "BEGIN",
            "begin",
            "  Begin Work ",
            "BEGIN TRANSACTION",
            "START TRANSACTION",
            "COMMIT",
            "commit work",
            "COMMIT\nTRANSACTION",
            "ROLLBACK",
            "ROLLBACK TRANSACTION",
        ] {
            let command = plain_transaction_command(query).expect(query);
            let parsed = parse_multi(query).expect(query);
            let QueryExpr::TransactionControl(parsed) = parsed else {
                panic!("{query}: {parsed:?}");
            };
            assert_eq!(command, parsed, "{query}");
            assert_eq!(detect_mode(query), QueryMode::Sql, "{query}");
        }
    }

    #[test]
    fn everything_else_goes_to_the_parser() {
        for query in [
            "",
            ";",
            "START",
            "START WORK",
            "BEGIN;",
            "COMMIT ;",
            "BEGIN READ ONLY",
            "BEGIN ISOLATION LEVEL SERIALIZABLE",
            "BEGIN TRANSACTION READ WRITE",
            "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
            "BEGIN; SELECT 1",
            "COMMIT; BEGIN",
            "COMMIT;;",
            "BEGIN -- a comment",
            "/* a comment */ COMMIT",
            "COMMIT /* a comment */",
            "COMMIT PREPARED 'a'",
            "ROLLBACK PREPARED 'a'",
            "COMMIT AND CHAIN",
            "ROLLBACK TO a",
            "ROLLBACK WORK TO SAVEPOINT a",
            "ROLLBACK MIGRATION a",
            "SAVEPOINT a",
            "RELEASE a",
            "BEGINNING",
            "\"BEGIN\"",
            "WITHIN TENANT 'a' BEGIN",
            "SELECT 'BEGIN'",
        ] {
            assert_eq!(plain_transaction_command(query), None, "{query}");
        }
    }
}
