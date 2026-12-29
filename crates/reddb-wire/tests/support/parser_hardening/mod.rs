#![allow(dead_code)]

use std::panic::{catch_unwind, AssertUnwindSafe};

use reddb_wire::ConnStringLimits;

pub mod conn_grammar;
pub mod corpus;
pub mod secret_fixture_gen;
pub mod secret_redactor;

pub trait HardenedParser {
    type Error: std::fmt::Debug + std::fmt::Display;

    fn parse(input: &str) -> Result<(), Self::Error>;

    fn parse_with_limits(input: &str, limits: ConnStringLimits) -> Result<(), Self::Error>;
}

pub fn test_safe_limits() -> ConnStringLimits {
    ConnStringLimits::default()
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
    limits: ConnStringLimits,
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
