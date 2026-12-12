//! Pinned parse-error message snapshots (issue #87).

mod support {
    pub mod parser_hardening;
}

use reddb_rql::parser::ParserLimits;
use support::parser_hardening::fmt_limits_error;

parse_error_snaps! {
    eof_after_select => "SELECT",
    eof_after_from => "SELECT * FROM",
    eof_mid_where => "SELECT * FROM t WHERE",
    eof_after_insert_into => "INSERT INTO",
    eof_after_update_set => "UPDATE t SET",
    unbalanced_lparen => "SELECT (((1 FROM t",
    unbalanced_rparen => "SELECT 1)) FROM t",
    unbalanced_brackets => "SELECT a[1 FROM t",
    dangling_comma_select => "SELECT a, b, FROM t",
    dangling_comma_insert_cols => "INSERT INTO t (a, b,) VALUES (1, 2)",
    dangling_comma_insert_values => "INSERT INTO t (a, b) VALUES (1, 2,)",
    dangling_comma_orderby => "SELECT * FROM t ORDER BY a,",
    missing_from_keyword => "SELECT a, b WHERE x = 1",
    missing_set_keyword => "UPDATE t a = 1",
    missing_into_keyword => "INSERT t (a) VALUES (1)",
    missing_values_keyword => "INSERT INTO t (a) (1)",
    reserved_word_as_table => "SELECT * FROM SELECT",
    reserved_word_as_column => "SELECT FROM FROM t",
    reserved_word_as_alias_target => "SELECT a AS WHERE FROM t",
    leading_number_in_ident => "SELECT 1abc FROM t",
    bare_garbage_punct => "@#$%^&*()_+|}{:?><",
    unterminated_string => "SELECT 'unterminated FROM t",
    only_whitespace => "    \n\t  ",
    empty_input => "",
    invalid_operator_chain => "SELECT * FROM t WHERE x === 1",
    double_where => "SELECT * FROM t WHERE x = 1 WHERE y = 2",
    limit_without_value => "SELECT * FROM t LIMIT",
    limit_negative_text => "SELECT * FROM t LIMIT abc",
    orderby_without_column => "SELECT * FROM t ORDER BY",
    groupby_without_column => "SELECT * FROM t GROUP BY",
    insert_arity_mismatch => "INSERT INTO t (a, b) VALUES (1)",
    update_missing_target => "UPDATE SET a = 1",
    delete_missing_table => "DELETE FROM",
}

#[test]
fn dos_input_too_large_message_is_pinned() {
    let limits = ParserLimits {
        max_input_bytes: 16,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "dos_input_too_large",
        fmt_limits_error("SELECT * FROM very_long_input", limits, false)
    );
}

#[test]
fn dos_identifier_too_long_message_is_pinned() {
    let limits = ParserLimits {
        max_identifier_chars: 8,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "dos_identifier_too_long",
        fmt_limits_error("SELECT * FROM userstable_long_ident", limits, true)
    );
}

#[test]
fn dos_depth_limit_message_is_pinned() {
    let limits = ParserLimits {
        max_depth: 4,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "dos_depth_limit",
        fmt_limits_error("SELECT (((((1))))) FROM t", limits, true)
    );
}
