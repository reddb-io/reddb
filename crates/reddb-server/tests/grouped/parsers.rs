#![allow(unexpected_cfgs)]

#[path = "../support/parser_hardening/mod.rs"]
pub mod parser_hardening_support;

pub mod support {
    pub use super::parser_hardening_support as parser_hardening;
}

#[path = "parsers/ask_parser.rs"]
mod ask_parser;
#[path = "parsers/conformance.rs"]
mod conformance;
#[path = "parsers/geo_parser.rs"]
mod geo_parser;
#[path = "parsers/graph_dsl_parser.rs"]
mod graph_dsl_parser;
#[path = "parsers/migration_parser.rs"]
mod migration_parser;
#[path = "parsers/parser_hardening.rs"]
mod parser_hardening;
#[path = "parsers/probabilistic_parser.rs"]
mod probabilistic_parser;
#[path = "parsers/queue_parser.rs"]
mod queue_parser;
#[path = "parsers/snapshot_redaction_lint.rs"]
mod snapshot_redaction_lint;
#[path = "parsers/subquery_parser.rs"]
mod subquery_parser;
#[path = "parsers/timeseries_parser.rs"]
mod timeseries_parser;
#[path = "parsers/vector_search_parser.rs"]
mod vector_search_parser;
