mod support {
    pub mod parser_hardening;
}

use reddb_rql::parser;
use support::parser_hardening::secret_redactor;

fn fmt_parse_error(input: &str) -> String {
    match parser::parse(input) {
        Ok(_) => format!("UNEXPECTED OK\ninput: {:?}\n", input),
        Err(e) => format!("input: {:?}\nkind:  {:?}\nerror: {}\n", input, e.kind, e),
    }
}

macro_rules! snap {
    ($name:ident, $input:expr) => {
        #[test]
        fn $name() {
            let _guard = secret_redactor::install_redactions();
            insta::assert_snapshot!(stringify!($name), fmt_parse_error($input));
        }
    };
}

snap!(ask_eof_after_keyword, "ASK");
snap!(ask_missing_question, "ASK USING openai");
snap!(
    ask_unterminated_string,
    "ASK 'open question without closing quote"
);
snap!(ask_using_no_provider, "ASK 'q' USING");
snap!(ask_model_no_string, "ASK 'q' MODEL");
snap!(ask_model_unquoted_ident, "ASK 'q' MODEL gpt4");
snap!(ask_depth_no_int, "ASK 'q' DEPTH");
snap!(ask_depth_negative, "ASK 'q' DEPTH -1");
snap!(ask_limit_garbage, "ASK 'q' LIMIT @#$%");
snap!(ask_collection_no_ident, "ASK 'q' COLLECTION");
snap!(ask_garbage_after_question, "ASK 'q' @#$%");

snap!(
    ask_as_rql_removed,
    "ASK 'who owns passport FDD-12313?' AS RQL"
);
snap!(ask_execute_removed, "ASK 'list travelers' EXECUTE");
snap!(ask_plan_specified_twice, "ASK 'q' PLAN PLAN");

snap!(search_context_eof, "SEARCH CONTEXT");
snap!(search_context_missing_string, "SEARCH CONTEXT FIELD x");
snap!(search_context_unterminated_string, "SEARCH CONTEXT 'open");
snap!(search_context_field_no_ident, "SEARCH CONTEXT 'q' FIELD");
snap!(
    search_context_collection_no_ident,
    "SEARCH CONTEXT 'q' COLLECTION"
);

#[test]
fn ask_dos_input_too_large_message_is_pinned() {
    let _guard = secret_redactor::install_redactions();
    let limits = parser::ParserLimits {
        max_input_bytes: 16,
        ..parser::ParserLimits::default()
    };
    let result =
        parser::Parser::with_limits("ASK 'this is too long for the limit' USING openai", limits);
    let formatted = match result {
        Ok(_) => "UNEXPECTED OK".to_string(),
        Err(e) => format!("kind:  {:?}\nerror: {}\n", e.kind, e),
    };
    insta::assert_snapshot!("ask_dos_input_too_large", formatted);
}

#[test]
fn ask_dos_identifier_too_long_message_is_pinned() {
    let _guard = secret_redactor::install_redactions();
    let limits = parser::ParserLimits {
        max_identifier_chars: 8,
        ..parser::ParserLimits::default()
    };
    let result = parser::Parser::with_limits("ASK 'q' USING provider_name_long_long_long", limits)
        .and_then(|mut p| p.parse());
    let formatted = match result {
        Ok(_) => "UNEXPECTED OK".to_string(),
        Err(e) => format!("kind:  {:?}\nerror: {}\n", e.kind, e),
    };
    insta::assert_snapshot!("ask_dos_identifier_too_long", formatted);
}
