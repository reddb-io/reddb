#![allow(dead_code)]

use std::panic::{catch_unwind, AssertUnwindSafe};

use reddb_rql::parser::{self, ParseError, ParserLimits};

pub mod ask_grammar;
pub mod corpus;
pub mod geo_grammar;
pub mod graph_dsl_grammar;
pub mod migration_grammar;
pub mod probabilistic_grammar;
pub mod queue_grammar;
pub mod secret_fixture_gen;
pub mod secret_redactor;
pub mod sql_grammar;
pub mod subquery_grammar;
pub mod timeseries_grammar;
pub mod vector_search_grammar;

pub trait HardenedParser {
    type Error: std::fmt::Debug + std::fmt::Display;

    fn parse(input: &str) -> Result<(), Self::Error>;

    fn parse_with_limits(input: &str, limits: ParserLimits) -> Result<(), Self::Error>;
}

pub struct RqlHardenedParser;

impl HardenedParser for RqlHardenedParser {
    type Error = ParseError;

    fn parse(input: &str) -> Result<(), Self::Error> {
        parser::parse(input).map(|_| ())
    }

    fn parse_with_limits(input: &str, limits: ParserLimits) -> Result<(), Self::Error> {
        let mut p = parser::Parser::with_limits(input, limits)?;
        p.parse().map(|_| ())
    }
}

pub fn run_adversarial_corpus(label: &str, inputs: Vec<(&'static str, String)>) {
    let label = label.to_string();
    let handle = std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            for (name, input) in inputs {
                let result = catch_unwind(AssertUnwindSafe(|| {
                    assert_no_panic_on::<RqlHardenedParser>(&input);
                }));
                if result.is_err() {
                    panic!("{label} adversarial corpus entry {name} panicked");
                }
            }
        })
        .expect("spawn corpus thread");
    handle.join().expect("corpus thread panic");
}

pub fn fmt_parse_error(input: &str) -> String {
    match parser::parse(input) {
        Ok(_) => format!("UNEXPECTED OK\ninput: {:?}\n", input),
        Err(e) => format!("input: {:?}\nkind:  {:?}\nerror: {}\n", input, e.kind, e),
    }
}

pub fn test_safe_limits() -> ParserLimits {
    ParserLimits {
        max_depth: 32,
        max_input_bytes: 1024 * 1024,
        max_identifier_chars: 256,
        max_tokens: 8192,
    }
}

pub fn assert_no_panic_on<P: HardenedParser>(input: &str) {
    let result = catch_unwind(AssertUnwindSafe(|| {
        P::parse_with_limits(input, test_safe_limits())
    }));
    if let Err(panic) = result {
        let msg = panic
            .downcast_ref::<&'static str>()
            .map(|s| (*s).to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "<non-string panic payload>".to_string());
        panic!(
            "parser panicked on input ({} bytes): {}\n\nfirst 256 bytes: {:?}",
            input.len(),
            msg,
            &input.chars().take(256).collect::<String>(),
        );
    }
}

pub fn roundtrip_property<P: HardenedParser>(input: &str) {
    assert_no_panic_on::<P>(input);
}

pub fn parse_under_limits<P: HardenedParser>(
    input: &str,
    limits: ParserLimits,
) -> Result<(), String> {
    P::parse_with_limits(input, limits).map_err(|e| format!("{}", e))
}

#[macro_export]
macro_rules! snapshot_parse_error {
    ($parser:ty, $name:expr, $input:expr) => {{
        let input: &str = $input;
        let formatted =
            match <$parser as $crate::support::parser_hardening::HardenedParser>::parse(input) {
                Ok(()) => format!("UNEXPECTED OK\ninput: {:?}\n", input),
                Err(e) => format!("input: {:?}\nerror: {}\n", input, e),
            };
        insta::assert_snapshot!($name, formatted);
    }};
}
