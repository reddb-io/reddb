//! Pinned migration-DSL parse-error snapshots (issue #88).

mod support {
    pub mod parser_hardening;
}

use reddb_rql::parser::ParserLimits;
use support::parser_hardening::fmt_limits_error;

parse_error_snaps! {
    create_migration_eof_after_keyword => "CREATE MIGRATION",
    create_migration_missing_name => "CREATE MIGRATION DEPENDS ON x",
    create_migration_eof_after_depends_on => "CREATE MIGRATION m1 DEPENDS ON",
    create_migration_dangling_depends_comma => "CREATE MIGRATION m1 DEPENDS ON a, AS CREATE TABLE t (id INTEGER)",
    create_migration_bad_column_type => "CREATE MIGRATION m1 AS CREATE TABLE t (id NOTATYPE)",
    create_migration_dangling_column_comma => "CREATE MIGRATION m1 AS CREATE TABLE t (id INTEGER,)",
    create_migration_unbalanced_paren_body => "CREATE MIGRATION m1 AS CREATE TABLE t (id INTEGER",
    create_migration_garbage_after_name => "CREATE MIGRATION m1 @#$%",
    create_migration_only_keyword => "CREATE",
    create_migration_reserved_word_as_name => "CREATE MIGRATION SELECT AS CREATE TABLE t (id INTEGER)",
    apply_migration_eof => "APPLY MIGRATION",
    apply_migration_missing_keyword => "APPLY m1",
    apply_migration_for_no_tenant => "APPLY MIGRATION m1 FOR",
    apply_migration_for_tenant_no_id => "APPLY MIGRATION m1 FOR TENANT",
    apply_migration_garbage => "APPLY MIGRATION @#$%",
    rollback_migration_eof => "ROLLBACK MIGRATION",
    rollback_migration_missing_name_eof => "ROLLBACK MIGRATION ",
    rollback_migration_garbage_name => "ROLLBACK MIGRATION @#$%",
    explain_migration_eof => "EXPLAIN MIGRATION",
    explain_migration_missing_keyword => "EXPLAIN MIGRATION 12345",
}

#[test]
fn migration_dos_input_too_large_message_is_pinned() {
    let limits = ParserLimits {
        max_input_bytes: 16,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "migration_dos_input_too_large",
        fmt_limits_error(
            "CREATE MIGRATION m1 AS CREATE TABLE t (id INTEGER)",
            limits,
            false
        )
    );
}

#[test]
fn migration_dos_identifier_too_long_message_is_pinned() {
    let limits = ParserLimits {
        max_identifier_chars: 8,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "migration_dos_identifier_too_long",
        fmt_limits_error(
            "CREATE MIGRATION migration_name_long_long_long",
            limits,
            true
        )
    );
}

#[test]
fn migration_dos_depth_limit_message_is_pinned() {
    let limits = ParserLimits {
        max_depth: 4,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "migration_dos_depth_limit",
        fmt_limits_error(
            "CREATE MIGRATION m1 AS SELECT (((((1))))) FROM t",
            limits,
            true
        )
    );
}
