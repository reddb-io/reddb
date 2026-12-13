//! Pinned ASK / SEARCH CONTEXT parse-error snapshots (issue #101).
//! Filename stays `ask_snapshots.rs` (not `ask_parser_snapshots.rs`) so `sk_snapshots`
//! stays below the 16-char api-key redactor regex in snapshot headers.

mod support {
    pub mod parser_hardening;
}

use reddb_rql::parser::ParserLimits;
use support::parser_hardening::{fmt_limits_error, secret_redactor};

parse_error_snaps! {
    redacted;
    ask_eof_after_keyword => "ASK",
    ask_missing_question => "ASK USING openai",
    ask_unterminated_string => "ASK 'open question without closing quote",
    ask_using_no_provider => "ASK 'q' USING",
    ask_model_no_string => "ASK 'q' MODEL",
    ask_model_unquoted_ident => "ASK 'q' MODEL gpt4",
    ask_depth_no_int => "ASK 'q' DEPTH",
    ask_depth_negative => "ASK 'q' DEPTH -1",
    ask_limit_garbage => "ASK 'q' LIMIT @#$%",
    ask_collection_no_ident => "ASK 'q' COLLECTION",
    ask_garbage_after_question => "ASK 'q' @#$%",
    ask_as_rql_removed => "ASK 'who owns passport FDD-12313?' AS RQL",
    ask_execute_removed => "ASK 'list travelers' EXECUTE",
    ask_plan_specified_twice => "ASK 'q' PLAN PLAN",
    search_context_eof => "SEARCH CONTEXT",
    search_context_missing_string => "SEARCH CONTEXT FIELD x",
    search_context_unterminated_string => "SEARCH CONTEXT 'open",
    search_context_field_no_ident => "SEARCH CONTEXT 'q' FIELD",
    search_context_collection_no_ident => "SEARCH CONTEXT 'q' COLLECTION",
}

#[test]
fn ask_dos_input_too_large_message_is_pinned() {
    let _g = secret_redactor::install_redactions();
    let limits = ParserLimits {
        max_input_bytes: 16,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "ask_dos_input_too_large",
        fmt_limits_error(
            "ASK 'this is too long for the limit' USING openai",
            limits,
            false
        )
    );
}

#[test]
fn ask_dos_identifier_too_long_message_is_pinned() {
    let _g = secret_redactor::install_redactions();
    let limits = ParserLimits {
        max_identifier_chars: 8,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "ask_dos_identifier_too_long",
        fmt_limits_error("ASK 'q' USING provider_name_long_long_long", limits, true)
    );
}
