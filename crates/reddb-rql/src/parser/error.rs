use std::fmt::{self, Write};

use crate::lexer::{LexerError, LexerLimitHit, Position, Token};

#[derive(Debug, Clone)]
pub struct ParseError {
    pub message: String,
    pub position: Position,
    pub expected: Vec<String>,
    pub kind: ParseErrorKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseErrorKind {
    Syntax,
    DepthLimit {
        limit_name: &'static str,
        value: usize,
    },
    InputTooLarge {
        limit_name: &'static str,
        value: usize,
    },
    IdentifierTooLong {
        limit_name: &'static str,
        value: usize,
    },
    TokenLimit {
        limit_name: &'static str,
        value: usize,
    },
    ValueOutOfRange {
        field: &'static str,
        constraint: &'static str,
    },
    UnsupportedToken {
        token: String,
    },
    FunctionCall,
}

impl ParseError {
    pub fn new(message: impl Into<String>, position: Position) -> Self {
        Self {
            message: message.into(),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::Syntax,
        }
    }

    pub fn expected(expected: Vec<&str>, found: &Token, position: Position) -> Self {
        Self {
            message: format!("Unexpected token: {}", SafeTokenDisplay(found)),
            position,
            expected: expected.into_iter().map(|s| s.to_string()).collect(),
            kind: ParseErrorKind::Syntax,
        }
    }

    pub fn unsupported_recognized_token(found: &Token, position: Position) -> Option<Self> {
        let token = recognized_keyword_name(found)?;
        Some(Self {
            message: format!("token {token} is recognized but not supported in this position"),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::UnsupportedToken { token },
        })
    }

    pub fn function_call(message: String, position: Position) -> Self {
        Self {
            message,
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::FunctionCall,
        }
    }

    pub fn depth_limit(limit_name: &'static str, value: usize, position: Position) -> Self {
        Self {
            message: format!(
                "recursion depth limit exceeded ({} = {})",
                limit_name, value
            ),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::DepthLimit { limit_name, value },
        }
    }

    pub fn input_too_large(limit_name: &'static str, value: usize, position: Position) -> Self {
        Self {
            message: format!(
                "input exceeds maximum size ({} = {} bytes)",
                limit_name, value
            ),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::InputTooLarge { limit_name, value },
        }
    }

    pub fn identifier_too_long(limit_name: &'static str, value: usize, position: Position) -> Self {
        Self {
            message: format!(
                "identifier exceeds maximum length ({} = {} chars)",
                limit_name, value
            ),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::IdentifierTooLong { limit_name, value },
        }
    }

    pub fn token_limit(limit_name: &'static str, value: usize, position: Position) -> Self {
        let advice = match limit_name {
            "max_values_cells" => "split the VALUES rows into several statements",
            "max_extra_in_tokens" => "shorten the IN lists or use a subquery",
            _ => "split the statement, or send long vectors as parameters",
        };
        Self {
            message: format!("parser token limit exceeded ({limit_name} = {value}): {advice}"),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::TokenLimit { limit_name, value },
        }
    }

    pub fn value_out_of_range(
        field: &'static str,
        constraint: &'static str,
        position: Position,
    ) -> Self {
        Self {
            message: format!("{} {}", field, constraint),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::ValueOutOfRange { field, constraint },
        }
    }

    pub fn document_create_table(position: Position) -> Self {
        Self {
            message: "documents are schemaless: write `CREATE DOCUMENT <name>` \
                      (no column list) instead of `CREATE TABLE <name> DOCUMENT (…)` — \
                      top-level body fields auto-flatten into queryable columns"
                .to_string(),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::Syntax,
        }
    }

    pub fn document_insert_column_list(position: Position) -> Self {
        Self {
            message: "the document INSERT column list is removed: write \
                      `INSERT INTO <collection> DOCUMENT VALUES ({\"level\": \"info\"})` — \
                      a bare inline JSON literal with no `(body)` column list"
                .to_string(),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::Syntax,
        }
    }

    pub fn document_insert_ttl_column(position: Position) -> Self {
        Self {
            message: "legacy `_ttl` metadata columns are removed from document INSERT: \
                      set expiry with the `WITH TTL <duration>` clause (e.g. \
                      `INSERT INTO events DOCUMENT VALUES ({\"level\": \"info\"}) WITH TTL 30 m`)"
                .to_string(),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::Syntax,
        }
    }

    pub fn document_insert_quoted_body(position: Position) -> Self {
        Self {
            message: "document INSERT no longer coerces a quoted string to JSON: write the \
                      body as an inline JSON literal — \
                      `INSERT INTO events DOCUMENT VALUES ({\"level\": \"info\"})` — or wrap a \
                      runtime string with `JSON_PARSE(<expr>)`"
                .to_string(),
            position,
            expected: Vec::new(),
            kind: ParseErrorKind::Syntax,
        }
    }
}

fn recognized_keyword_name(token: &Token) -> Option<String> {
    match token {
        Token::String(_)
        | Token::Integer(_)
        | Token::Float(_)
        | Token::JsonLiteral(_)
        | Token::Ident(_)
        | Token::QuotedIdent(_)
        | Token::Eq
        | Token::Ne
        | Token::Lt
        | Token::Le
        | Token::Gt
        | Token::Ge
        | Token::Plus
        | Token::Minus
        | Token::Star
        | Token::Slash
        | Token::Percent
        | Token::Tilde
        | Token::LParen
        | Token::RParen
        | Token::LBracket
        | Token::RBracket
        | Token::LBrace
        | Token::RBrace
        | Token::Comma
        | Token::Dot
        | Token::Colon
        | Token::DoubleColon
        | Token::Semi
        | Token::Dollar
        | Token::Question
        | Token::Arrow
        | Token::ArrowText
        | Token::JsonContains
        | Token::ArrowLeft
        | Token::Dash
        | Token::DotDot
        | Token::Pipe
        | Token::DoublePipe
        | Token::Eof => None,
        other => Some(SafeTokenDisplay(other).to_string()),
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.kind == ParseErrorKind::FunctionCall {
            return f.write_str(&self.message);
        }
        write!(f, "Parse error at {}: {}", self.position, self.message)?;
        if !self.expected.is_empty() {
            write!(f, " (expected: {})", self.expected.join(", "))?;
        }
        Ok(())
    }
}

impl std::error::Error for ParseError {}

pub struct SafeTokenDisplay<'a>(pub &'a Token);

impl fmt::Display for SafeTokenDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Token::Ident(s) | Token::QuotedIdent(s) => write_escaped(f, s),
            Token::String(s) => {
                f.write_str("'")?;
                write_escaped(f, s)?;
                f.write_str("'")
            }
            Token::JsonLiteral(s) => write_escaped(f, s),
            Token::Integer(_) | Token::Float(_) => fmt::Display::fmt(self.0, f),
            other => fmt::Display::fmt(other, f),
        }
    }
}

fn write_escaped(f: &mut fmt::Formatter<'_>, s: &str) -> fmt::Result {
    for ch in s.chars() {
        for esc in ch.escape_debug() {
            f.write_char(esc)?;
        }
    }
    Ok(())
}

impl From<LexerError> for ParseError {
    fn from(e: LexerError) -> Self {
        let kind = match &e.limit_hit {
            Some(LexerLimitHit::IdentifierTooLong { limit_name, value }) => {
                ParseErrorKind::IdentifierTooLong {
                    limit_name,
                    value: *value,
                }
            }
            None => ParseErrorKind::Syntax,
        };
        ParseError {
            message: e.message,
            position: e.position,
            expected: Vec::new(),
            kind,
        }
    }
}
