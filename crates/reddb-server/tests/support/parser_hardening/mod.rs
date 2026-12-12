//! Reusable parser-hardening test harness (issue #87).
//!
//! See `README.md` in this directory for the consumer story.
//!
//! The harness is intentionally generic: it talks to a parser via
//! a trait so subsequent slices (#88, #89, #90) plug in their own
//! parsers without touching the harness internals.

#![allow(dead_code)]

use std::fmt::Write as _;
use std::panic::{catch_unwind, AssertUnwindSafe};

use proptest::prelude::*;
use reddb_rql::ast::QueryExpr;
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

/// Parser-agnostic interface every consumer of the harness implements.
pub trait HardenedParser {
    type Error: std::fmt::Debug + std::fmt::Display;
    fn parse(input: &str) -> Result<(), Self::Error>;
    fn parse_with_limits(input: &str, limits: ParserLimits) -> Result<(), Self::Error>;
}

/// Shared `HardenedParser` implementation delegating to `reddb_rql::parser`.
pub struct RqlParser;

impl HardenedParser for RqlParser {
    type Error = ParseError;

    fn parse(input: &str) -> Result<(), Self::Error> {
        parser::parse(input).map(|_| ())
    }

    fn parse_with_limits(input: &str, limits: ParserLimits) -> Result<(), Self::Error> {
        let mut p = parser::Parser::with_limits(input, limits)?;
        p.parse().map(|_| ())
    }
}

pub fn parse_query(input: &str) -> QueryExpr {
    parser::parse(input)
        .unwrap_or_else(|e| panic!("expected ok for {input:?}, got error: {e}"))
        .query
}

pub fn fmt_parse_error(input: &str) -> String {
    match parser::parse(input) {
        Ok(_) => format!("UNEXPECTED OK\ninput: {:?}\n", input),
        Err(e) => format!("input: {:?}\nkind:  {:?}\nerror: {}\n", input, e.kind, e),
    }
}

pub fn fmt_limits_error(input: &str, limits: ParserLimits, run_parse: bool) -> String {
    let result = if run_parse {
        parser::Parser::with_limits(input, limits).and_then(|mut p| p.parse().map(|_| ()))
    } else {
        parser::Parser::with_limits(input, limits).map(|_| ())
    };
    match result {
        Ok(()) => "UNEXPECTED OK".to_string(),
        Err(e) => format!("kind:  {:?}\nerror: {}\n", e.kind, e),
    }
}

pub fn assert_corpus_no_panic<P: HardenedParser>(
    label: &'static str,
    entries: Vec<(&'static str, String)>,
) {
    let handle = std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            for (name, input) in entries {
                if catch_unwind(AssertUnwindSafe(|| assert_no_panic_on::<P>(&input))).is_err() {
                    panic!("{label} adversarial corpus entry {name} panicked");
                }
            }
        })
        .expect("spawn corpus thread");
    handle.join().expect("corpus thread panic");
}

pub fn ident() -> impl Strategy<Value = String> {
    "id_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn one_of_static(choices: &'static [&'static str]) -> impl Strategy<Value = &'static str> {
    (0..choices.len()).prop_map(move |i| choices[i])
}

pub fn one_of_str(choices: &'static [&'static str]) -> impl Strategy<Value = String> {
    (0..choices.len()).prop_map(move |i| choices[i].to_string())
}

pub fn push_opt(buf: &mut String, kw: &str, val: Option<impl std::fmt::Display>) {
    if let Some(v) = val {
        let _ = write!(buf, " {kw} {v}");
    }
}

pub fn assert_rql_roundtrips(
    s: &str,
    label: &str,
) -> Result<(), proptest::test_runner::TestCaseError> {
    roundtrip_property::<RqlParser>(s);
    prop_assert!(RqlParser::parse(s).is_ok(), "{label} did not parse: {s}");
    Ok(())
}

pub fn assert_oversized_err(
    input: &str,
    label: &str,
) -> Result<(), proptest::test_runner::TestCaseError> {
    let limits = ParserLimits {
        max_input_bytes: 64,
        ..ParserLimits::default()
    };
    prop_assert!(
        RqlParser::parse_with_limits(input, limits).is_err(),
        "{label} must error"
    );
    Ok(())
}

/// Test-only limits that keep recursion well below the test
/// thread's default 2 MiB stack. Production limits ship in
/// `ParserLimits::default()` and rely on a larger thread stack.
pub fn test_safe_limits() -> ParserLimits {
    ParserLimits {
        max_depth: 32,
        max_input_bytes: 1024 * 1024,
        max_identifier_chars: 256,
        max_tokens: 8192,
    }
}

/// Run `parse` on `input` and verify it does not panic. Either
/// `Ok` or `Err` is acceptable; only an `unwind_panic` is a
/// regression. This is the single safety invariant the fuzzer and
/// the property suite both lean on.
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

/// Round-trip property: parse(input) must not panic and must
/// terminate. Strict AST-equality round-trip would require a
/// `Display` impl on every AST node which the production code
/// does not yet ship; that is tracked separately. The parsing-
/// stable invariant captured here is sufficient to catch grammar
/// holes the table-driven tests miss.
pub fn roundtrip_property<P: HardenedParser>(input: &str) {
    assert_no_panic_on::<P>(input);
}

/// Run `parse` and confirm the parser refuses inputs that
/// exceed the supplied DoS limits. Returns the formatted error
/// for snapshot assertions.
pub fn parse_under_limits<P: HardenedParser>(
    input: &str,
    limits: ParserLimits,
) -> Result<(), String> {
    P::parse_with_limits(input, limits).map_err(|e| format!("{}", e))
}

#[macro_export]
macro_rules! parse_error_snaps {
    (redacted; $( $name:ident => $input:expr ),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                let _g = $crate::support::parser_hardening::secret_redactor::install_redactions();
                insta::assert_snapshot!(
                    stringify!($name),
                    $crate::support::parser_hardening::fmt_parse_error($input)
                );
            }
        )*
    };
    ($( $name:ident => $input:expr ),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                insta::assert_snapshot!(
                    stringify!($name),
                    $crate::support::parser_hardening::fmt_parse_error($input)
                );
            }
        )*
    };
}

/// Reusable snapshot helper. Wraps `insta::assert_snapshot!` with
/// a parser-agnostic shape so each consumer of the harness gets
/// uniform formatting.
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
