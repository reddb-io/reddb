#![allow(clippy::unwrap_used)]
#![allow(dead_code, unused_imports)]
#![allow(
    clippy::too_many_arguments,
    clippy::type_complexity,
    clippy::should_implement_trait,
    clippy::new_without_default,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

#[allow(unused_macros)]
macro_rules! bail_if {
    ($cond:expr, $err:expr $(,)?) => {
        if $cond {
            return Err($err);
        }
    };
}
pub(crate) use bail_if;

pub mod analyzer;
pub mod ast;
pub mod conformance;
pub mod expr_typing;
pub mod filter_optimizer;
pub mod knowledge;
pub mod known_functions;
pub mod lexer;
pub mod limits;
pub mod modes;
pub mod optimizer;
pub mod parser;
pub mod planner;
pub mod projection_literal;
pub mod renderer;
pub mod schema_expression;
pub mod sql;
pub mod sql_lowering;
pub mod stored_function;

pub use ast::{ListPartitionDef, PlacementOptionsSpec};
pub use conformance::{render_cell, CellType};
pub use lexer::{Lexer, LexerError, Position, Spanned, SpannedRef, Token, TokenRef};
pub use limits::ParserLimits;
pub use parser::{parse, InsertRowBuffers, ParseError, ParseErrorKind, Parser, SafeTokenDisplay};
pub use sql::{parse_frontend, FrontendStatement, SqlCommand, SqlStatement};
