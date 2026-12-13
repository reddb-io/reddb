//! Pinned queue-DSL parse-error snapshots (issue #103).

mod support {
    pub mod parser_hardening;
}

use reddb_rql::parser::ParserLimits;
use support::parser_hardening::{fmt_limits_error, secret_redactor};

parse_error_snaps! {
    redacted;
    create_queue_eof_after_keyword => "CREATE QUEUE",
    create_queue_missing_name_max_size => "CREATE QUEUE MAX_SIZE 100",
    create_queue_max_size_eof => "CREATE QUEUE q MAX_SIZE",
    create_queue_max_size_non_numeric => "CREATE QUEUE q MAX_SIZE forever",
    create_queue_max_size_zero_rejected => "CREATE QUEUE q MAX_SIZE 0",
    create_queue_with_ttl_no_value => "CREATE QUEUE q WITH TTL",
    create_queue_with_dlq_no_name => "CREATE QUEUE q WITH DLQ",
    create_queue_garbage_after_name => "CREATE QUEUE q @#$%",
    queue_push_eof => "QUEUE PUSH",
    queue_push_missing_payload => "QUEUE PUSH q",
    queue_push_unterminated_string => "QUEUE PUSH q 'no closing",
    queue_push_priority_no_value => "QUEUE PUSH q 'x' PRIORITY",
    queue_pop_eof => "QUEUE POP",
    queue_pop_count_no_value => "QUEUE POP q COUNT",
    queue_group_create_eof => "QUEUE GROUP CREATE",
    queue_read_missing_group_keyword => "QUEUE READ q workers",
    queue_claim_missing_min_idle => "QUEUE CLAIM q GROUP g CONSUMER c",
    queue_unknown_subcommand => "QUEUE FROBNICATE q",
}

#[test]
fn queue_dos_input_too_large_message_is_pinned() {
    let _g = secret_redactor::install_redactions();
    let limits = ParserLimits {
        max_input_bytes: 16,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "queue_dos_input_too_large",
        fmt_limits_error("CREATE QUEUE tasks MAX_SIZE 1000 PRIORITY", limits, true)
    );
}

#[test]
fn queue_dos_identifier_too_long_message_is_pinned() {
    let _g = secret_redactor::install_redactions();
    let limits = ParserLimits {
        max_identifier_chars: 8,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "queue_dos_identifier_too_long",
        fmt_limits_error("CREATE QUEUE queue_name_long_long", limits, true)
    );
}
