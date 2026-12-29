mod auth_ddl;
mod config;
mod cte;
mod ddl;
mod dml;
mod error;
mod expr;
mod filter;
mod graph;
mod graph_commands;
mod hybrid;
mod index_ddl;
mod join;
pub mod joined_select;
mod kv;
pub mod limits;
mod migration;
mod path;
mod probabilistic_commands;
mod queue;
mod search_commands;
mod table;
pub(crate) use table::is_aggregate_function;
pub use table::{for_each_column, is_computed_array_aggregate};
mod timeseries;
mod tree;
mod vector;

#[cfg(test)]
mod json_literal_table;
#[cfg(test)]
mod property_tests;
#[cfg(test)]
mod tests;

pub use error::{ParseError, ParseErrorKind, SafeTokenDisplay};
pub use limits::ParserLimits;

use crate::ast::{Expr, Filter, InsertQuery, QueryExpr, QueryWithCte, Span};
use crate::lexer::{Lexer, Position, Spanned, Token};
use crate::limits::{MAX_CHAINED_JOINS, MAX_EXTRA_IN_TOKENS, MAX_VALUES_CELLS};
use limits::DepthCounter;
use reddb_types::types::Value;

#[derive(Default)]
pub struct InsertRowBuffers {
    table: String,
    columns: Vec<String>,
    exprs: Vec<Vec<Expr>>,
    values: Vec<Vec<Value>>,
}

impl InsertRowBuffers {
    fn parser<'a>(&'a mut self, input: &'a str) -> Result<Parser<'a>, ParseError> {
        let mut parser = Parser::new(input)?;
        if parser.check(&Token::Insert) {
            parser.insert_rows = Some(self);
        }
        Ok(parser)
    }

    pub fn parse(&mut self, input: &str) -> Result<QueryWithCte, ParseError> {
        self.parser(input)?.parse_with_cte()
    }

    pub fn parse_frontend(&mut self, input: &str) -> Result<crate::FrontendStatement, ParseError> {
        crate::sql::finish_frontend(self.parser(input)?)
    }

    pub fn recycle(&mut self, mut insert: InsertQuery) {
        fn clear_rows<T>(rows: &mut Vec<Vec<T>>) -> usize {
            let mut bytes = rows.capacity() * size_of::<Vec<T>>();
            for row in rows {
                row.clear();
                bytes += row.capacity() * size_of::<T>();
            }
            bytes
        }

        insert.table.clear();
        let mut bytes = insert.table.capacity() + insert.columns.capacity() * size_of::<String>();
        for column in &mut insert.columns {
            column.clear();
            bytes += column.capacity();
        }
        bytes += clear_rows(&mut insert.value_exprs) + clear_rows(&mut insert.values);
        if bytes <= 128 * 1024 {
            self.table = insert.table;
            self.columns = insert.columns;
            self.exprs = insert.value_exprs;
            self.values = insert.values;
        }
    }
}

pub struct Parser<'a> {
    lexer: Lexer<'a>,
    insert_rows: Option<&'a mut InsertRowBuffers>,
    pub(crate) current: Spanned,
    pub(crate) depth: DepthCounter,
    pub(crate) chained_joins: usize,
    pub(crate) vector_params: VectorParameters,
    vector_bindings: Option<Vec<VectorParameters>>,
    pub(crate) vector_filter_values: usize,
    pub(crate) placeholder_mode: PlaceholderMode,
    pub(crate) question_count: usize,
    pub(crate) tokens_consumed: usize,
    values_cells: usize,
    extra_in_tokens: usize,
    pub(crate) max_tokens: usize,
    allow_exists: bool,
    stored: bool,
    refused_call: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PlaceholderMode {
    None,
    Dollar,
    Question,
}

impl<'a> Parser<'a> {
    pub(crate) fn parse_filter_text(&mut self) -> Result<String, ParseError> {
        let start = self.position().offset as usize;
        self.parse_filter()?;
        let end = self.position().offset as usize;
        Ok(self.lexer.source()[start..end].trim_end().to_string())
    }

    pub(crate) fn source_through_current_token(&self) -> &'a str {
        &self.lexer.source()[..self.current.end.offset as usize]
    }

    pub fn new(input: &'a str) -> Result<Self, ParseError> {
        Self::with_limits(input, ParserLimits::default())
    }

    pub fn with_limits(input: &'a str, limits: ParserLimits) -> Result<Self, ParseError> {
        if input.len() > limits.max_input_bytes {
            return Err(ParseError::input_too_large(
                "max_input_bytes",
                limits.max_input_bytes,
                Position::new(1, 1, 0),
            ));
        }
        let mut lexer = Lexer::with_limits(input, limits);
        let current = lexer.next_token()?;
        Ok(Self {
            lexer,
            insert_rows: None,
            current,
            depth: DepthCounter::new(limits.max_depth),
            chained_joins: 0,
            vector_params: VectorParameters::default(),
            vector_bindings: None,
            vector_filter_values: 0,
            placeholder_mode: PlaceholderMode::None,
            question_count: 0,
            tokens_consumed: 0,
            values_cells: 0,
            extra_in_tokens: 0,
            max_tokens: limits.max_tokens,
            allow_exists: false,
            stored: false,
            refused_call: None,
        })
    }

    pub(crate) fn enter_depth(&mut self) -> Result<(), ParseError> {
        self.depth.depth += 1;
        if self.depth.depth > self.depth.max_depth {
            return Err(ParseError::depth_limit(
                "max_depth",
                self.depth.max_depth,
                self.position(),
            ));
        }
        Ok(())
    }

    pub(crate) fn exit_depth(&mut self) {
        if self.depth.depth > 0 {
            self.depth.depth -= 1;
        }
    }

    pub(crate) fn check_chained_joins(&self) -> Result<(), ParseError> {
        if self.chained_joins <= MAX_CHAINED_JOINS {
            return Ok(());
        }
        Err(ParseError {
            message: format!(
                "a query can chain at most {MAX_CHAINED_JOINS} joins; UNION, INTERSECT and EXCEPT count as two"
            ),
            ..ParseError::depth_limit("max_chained_joins", MAX_CHAINED_JOINS, self.position())
        })
    }

    pub fn position(&self) -> Position {
        self.current.start
    }

    fn count_token(&mut self) -> Result<(), ParseError> {
        self.tokens_consumed += 1;
        if self.tokens_consumed > self.max_tokens {
            return Err(ParseError::token_limit(
                "max_tokens",
                self.max_tokens,
                self.position(),
            ));
        }
        Ok(())
    }

    fn count_values_row(&mut self, width: usize) -> Result<(), ParseError> {
        self.values_cells += width;
        if self.values_cells > MAX_VALUES_CELLS {
            return Err(ParseError::token_limit(
                "max_values_cells",
                MAX_VALUES_CELLS,
                self.position(),
            ));
        }
        Ok(())
    }

    fn next_in_item(&mut self, prefix: usize) -> Result<(), ParseError> {
        self.extra_in_tokens += self.tokens_consumed - prefix;
        if self.extra_in_tokens > MAX_EXTRA_IN_TOKENS {
            return Err(ParseError::token_limit(
                "max_extra_in_tokens",
                MAX_EXTRA_IN_TOKENS,
                self.position(),
            ));
        }
        self.tokens_consumed = prefix;
        Ok(())
    }

    pub fn advance(&mut self) -> Result<Token, ParseError> {
        self.count_token()?;
        let old = std::mem::replace(&mut self.current, self.lexer.next_token()?);
        Ok(old.token)
    }

    pub fn peek(&self) -> &Token {
        &self.current.token
    }

    pub fn peek_next(&mut self) -> Result<&Token, ParseError> {
        Ok(&self.lexer.peek_token()?.token)
    }

    pub fn check(&self, expected: &Token) -> bool {
        std::mem::discriminant(&self.current.token) == std::mem::discriminant(expected)
    }

    pub fn check_keyword(&self, keyword: &Token) -> bool {
        self.check(keyword)
    }

    pub fn expect(&mut self, expected: Token) -> Result<Token, ParseError> {
        self.require(&expected)?;
        self.advance()
    }

    fn require(&self, expected: &Token) -> Result<(), ParseError> {
        if self.check(expected) {
            Ok(())
        } else {
            Err(ParseError::expected(
                vec![&expected.to_string()],
                &self.current.token,
                self.position(),
            ))
        }
    }

    pub fn expect_ident(&mut self) -> Result<String, ParseError> {
        match &self.current.token {
            Token::Ident(name) | Token::QuotedIdent(name) => {
                if name.is_empty() || name.contains('\0') {
                    return Err(ParseError::new(
                        "SQL identifiers must be nonempty and contain no NUL".to_string(),
                        self.position(),
                    ));
                }
                if matches!(self.peek(), Token::QuotedIdent(_)) && name.contains('.') {
                    return Err(ParseError::new(
                        "literal dots in quoted identifiers are not supported; quote each path segment separately".to_string(),
                        self.position(),
                    ));
                }
                self.advance_ident()
            }
            other => Err(ParseError::expected(
                vec!["identifier"],
                other,
                self.position(),
            )),
        }
    }

    fn advance_ident(&mut self) -> Result<String, ParseError> {
        match self.advance()? {
            Token::Ident(name) | Token::QuotedIdent(name) => Ok(name),
            _ => unreachable!("identifier already checked"),
        }
    }

    pub(crate) fn parse_collection_name(&mut self) -> Result<String, ParseError> {
        let head = self.collection_name_segment(false)?;
        self.finish_collection_name(head, false)
    }

    pub(crate) fn collection_name_segment(
        &mut self,
        allow_keyword: bool,
    ) -> Result<String, ParseError> {
        if let Token::QuotedIdent(name) = self.peek() {
            if name.contains('\0') || name.split('.').any(|part| part.is_empty() || part == "*") {
                return Err(ParseError::new(
                    "collection names require nonempty dot-separated segments without NUL or wildcard segments".to_string(),
                    self.position(),
                ));
            }
            self.advance_ident()
        } else if matches!(self.peek(), Token::Ident(_)) || !allow_keyword {
            self.expect_ident()
        } else {
            let spelling = self.peek().to_string();
            if !spelling.starts_with(|ch: char| ch.is_ascii_alphabetic())
                || !spelling
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
                || matches!(self.peek(), Token::String(_) | Token::JsonLiteral(_))
            {
                return Err(ParseError::expected(
                    vec!["collection name segment"],
                    self.peek(),
                    self.position(),
                ));
            }
            self.expect_ident_or_keyword()
                .map(|name| name.to_ascii_lowercase())
        }
    }

    pub(crate) fn finish_collection_name(
        &mut self,
        mut name: String,
        allow_wildcard: bool,
    ) -> Result<String, ParseError> {
        while self.consume(&Token::Dot)? {
            if allow_wildcard && self.consume(&Token::Star)? {
                name.push_str(".*");
                break;
            }
            let segment = self.collection_name_segment(true)?;
            name.push('.');
            name.push_str(&segment);
        }
        Ok(name)
    }

    pub fn expect_column_ident(&mut self) -> Result<String, ParseError> {
        if matches!(self.peek(), Token::Ident(_) | Token::QuotedIdent(_)) {
            return self.expect_ident();
        }
        let name = match &self.current.token {
            Token::Ident(name) | Token::QuotedIdent(name) => name.clone(),
            Token::Count => "count".to_string(),
            Token::Sum => "sum".to_string(),
            Token::Avg => "avg".to_string(),
            Token::Min => "min".to_string(),
            Token::Max => "max".to_string(),
            Token::Weight => "weight".to_string(),
            Token::Collection => "collection".to_string(),
            Token::Hash => "hash".to_string(),
            Token::Refresh => "refresh".to_string(),
            other => {
                return Err(ParseError::expected(
                    vec!["identifier"],
                    other,
                    self.position(),
                ));
            }
        };
        self.advance()?;
        Ok(name)
    }

    pub fn expect_ident_or_keyword(&mut self) -> Result<String, ParseError> {
        if matches!(self.peek(), Token::Ident(_) | Token::QuotedIdent(_)) {
            return self.expect_ident();
        }
        let name = match &self.current.token {
            Token::Ident(name) | Token::QuotedIdent(name) => name.clone(),
            Token::Count => "count".to_string(),
            Token::Sum => "sum".to_string(),
            Token::Avg => "avg".to_string(),
            Token::Min => "min".to_string(),
            Token::Max => "max".to_string(),
            Token::Collection => "collection".to_string(),
            Token::Hash => "hash".to_string(),
            Token::Refresh => "refresh".to_string(),
            Token::Contains => "CONTAINS".to_string(),
            Token::Left => "LEFT".to_string(),
            Token::Right => "RIGHT".to_string(),
            Token::First => "FIRST".to_string(),
            Token::Last => "LAST".to_string(),
            Token::In => "IN".to_string(),
            Token::By => "BY".to_string(),
            other => other.to_string(),
        };

        match &self.current.token {
            Token::Ident(_) | Token::QuotedIdent(_) => {
                self.advance()?;
                Ok(name)
            }
            Token::Contains
            | Token::Left
            | Token::Right
            | Token::First
            | Token::Last
            | Token::In
            | Token::By => {
                self.advance()?;
                Ok(name)
            }
            Token::Eof
            | Token::LParen
            | Token::RParen
            | Token::LBracket
            | Token::RBracket
            | Token::Comma
            | Token::Dot
            | Token::Eq
            | Token::Lt
            | Token::Gt
            | Token::Le
            | Token::Ge
            | Token::Arrow
            | Token::ArrowText
            | Token::JsonContains
            | Token::ArrowLeft
            | Token::Dash
            | Token::Colon
            | Token::DoubleColon
            | Token::Tilde
            | Token::Semi
            | Token::Star
            | Token::Plus
            | Token::Slash => Err(ParseError::expected(
                vec!["identifier or type name"],
                &self.current.token,
                self.position(),
            )),
            _ => {
                self.advance()?;
                Ok(name)
            }
        }
    }

    pub fn consume(&mut self, expected: &Token) -> Result<bool, ParseError> {
        if self.check(expected) {
            self.advance()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub fn consume_ident_ci(&mut self, expected: &str) -> Result<bool, ParseError> {
        match self.peek() {
            Token::Ident(name) if name.eq_ignore_ascii_case(expected) => {
                self.advance()?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub fn parse(&mut self) -> Result<QueryExpr, ParseError> {
        let query = self.parse_frontend_statement()?.into_query_expr();

        if !self.check(&Token::Eof) {
            return Err(ParseError::new(
                format!(
                    "Unexpected token after query: {}",
                    error::SafeTokenDisplay(&self.current.token)
                ),
                self.position(),
            ));
        }

        Ok(query)
    }

    pub fn parse_query_expr(&mut self) -> Result<QueryExpr, ParseError> {
        self.parse_frontend_statement()
            .map(|statement| statement.into_query_expr())
    }

    pub fn parse_integer(&mut self) -> Result<i64, ParseError> {
        match &self.current.token {
            Token::Integer(n) => {
                let n = *n;
                self.advance()?;
                Ok(n)
            }
            other => Err(ParseError::expected(
                vec!["integer"],
                other,
                self.position(),
            )),
        }
    }

    pub fn parse_param_slot(&mut self, field: &'static str) -> Result<usize, ParseError> {
        match self.peek().clone() {
            Token::Dollar => {
                self.advance()?;
                let n = match *self.peek() {
                    Token::Integer(n) if n >= 1 => {
                        self.advance()?;
                        n as usize
                    }
                    _ => {
                        return Err(ParseError::new(
                            format!("expected `$N` (N >= 1) for {field} parameter"),
                            self.position(),
                        ));
                    }
                };
                if self.placeholder_mode == PlaceholderMode::Question {
                    return Err(ParseError::new(
                        "cannot mix `?` and `$N` placeholders in one statement".to_string(),
                        self.position(),
                    ));
                }
                self.placeholder_mode = PlaceholderMode::Dollar;
                Ok(n - 1)
            }
            Token::Question => {
                let (index, _) = self.parse_question_param_index()?;
                Ok(index)
            }
            other => Err(ParseError::expected(
                vec!["$N", "?"],
                &other,
                self.position(),
            )),
        }
    }

    pub(crate) fn optional_param_slot(
        &mut self,
        field: &'static str,
    ) -> Result<Option<usize>, ParseError> {
        if matches!(self.peek(), Token::Dollar | Token::Question) {
            self.parse_param_slot(field).map(Some)
        } else {
            Ok(None)
        }
    }

    pub(crate) fn parse_question_param_index(&mut self) -> Result<(usize, Span), ParseError> {
        let start = self.position();
        let question_end = self.current.end;
        self.expect(Token::Question)?;
        if self.placeholder_mode == PlaceholderMode::Dollar {
            return Err(ParseError::new(
                "cannot mix `?` and `$N` placeholders in one statement".to_string(),
                self.position(),
            ));
        }
        self.placeholder_mode = PlaceholderMode::Question;

        if let Token::Integer(n) = *self.peek() {
            if self.current.start.offset == question_end.offset {
                if n < 1 {
                    return Err(ParseError::new(
                        "placeholder index must be >= 1".to_string(),
                        self.position(),
                    ));
                }
                let end = self.current.end;
                self.advance()?;
                let index = n as usize - 1;
                self.question_count = self.question_count.max(index + 1);
                return Ok((index, Span::new(start, end)));
            }
        }

        self.question_count += 1;
        Ok((self.question_count - 1, Span::new(start, question_end)))
    }

    pub fn parse_positive_integer(&mut self, field: &'static str) -> Result<i64, ParseError> {
        let pos = self.position();
        if matches!(self.current.token, Token::Minus | Token::Dash) {
            return Err(ParseError::value_out_of_range(
                field,
                "must be a positive integer",
                pos,
            ));
        }
        let raw = self.parse_integer()?;
        if raw <= 0 {
            return Err(ParseError::value_out_of_range(
                field,
                "must be a positive integer",
                pos,
            ));
        }
        Ok(raw)
    }

    pub fn parse_float(&mut self) -> Result<f64, ParseError> {
        let negate = if matches!(self.current.token, Token::Minus | Token::Dash) {
            self.advance()?;
            true
        } else {
            false
        };
        let value = match &self.current.token {
            Token::Float(n) => {
                let n = *n;
                self.advance()?;
                n
            }
            Token::Integer(n) => {
                let n = *n as f64;
                self.advance()?;
                n
            }
            other => {
                return Err(ParseError::expected(vec!["number"], other, self.position()));
            }
        };
        Ok(if negate { -value } else { value })
    }

    pub fn parse_string(&mut self) -> Result<String, ParseError> {
        match &self.current.token {
            Token::String(s) => {
                let s = s.clone();
                self.advance()?;
                Ok(s)
            }
            other => Err(ParseError::expected(vec!["string"], other, self.position())),
        }
    }

    pub fn parse_value(&mut self) -> Result<Value, ParseError> {
        self.parse_literal_value()
    }

    pub fn parse_value_list(&mut self) -> Result<Vec<Value>, ParseError> {
        let mut values = Vec::new();
        loop {
            values.push(self.parse_value()?);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        Ok(values)
    }

    pub fn parse_expr_value(&mut self) -> Result<Value, ParseError> {
        let expr = self.parse_expr()?;
        crate::sql_lowering::fold_expr_to_value(expr)
            .map_err(|msg| ParseError::new(msg, self.position()))
    }
}

pub fn parse(input: &str) -> Result<QueryWithCte, ParseError> {
    let mut parser = Parser::new(input)?;
    parser.parse_with_cte()
}

pub fn parse_stored(input: &str) -> Result<(QueryWithCte, Option<String>), ParseError> {
    let mut parser = Parser::new(input)?;
    parser.stored = true;
    let parsed = parser.parse_with_cte()?;
    Ok((parsed, parser.refused_call))
}

pub fn parse_event_filter(text: &str) -> Result<Filter, ParseError> {
    let mut parser = Parser::new(text)?;
    let filter = parser.parse_filter()?;
    let mut complete = matches!(
        parser.peek(),
        Token::Eof | Token::To | Token::On | Token::With
    );
    while complete && !parser.check(&Token::Eof) {
        complete = !parser.consume_ident_ci("REDACT")?;
        if complete {
            parser.advance()?;
        }
    }
    if complete {
        return Ok(filter);
    }
    Err(ParseError::new(
        "unexpected text after the condition",
        parser.position(),
    ))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VectorParameters {
    pub vector: Option<usize>,
    pub limit: Option<usize>,
    pub threshold: Option<usize>,
    pub filter: Vec<(usize, usize)>,
}

impl VectorParameters {
    pub fn indices(&self) -> impl Iterator<Item = usize> + '_ {
        [self.vector, self.limit, self.threshold]
            .into_iter()
            .flatten()
            .chain(self.filter.iter().map(|(_, index)| *index))
    }
}

#[derive(Debug, Clone, Default)]
pub struct VectorBindings(Option<std::sync::Arc<[VectorParameters]>>);

impl VectorBindings {
    pub fn searches(&self) -> &[VectorParameters] {
        self.0.as_deref().unwrap_or_default()
    }

    pub fn indices(&self) -> impl Iterator<Item = usize> + '_ {
        self.searches().iter().flat_map(VectorParameters::indices)
    }
}

pub fn parse_for_binding(input: &str) -> Result<(QueryWithCte, VectorBindings), ParseError> {
    let mut parser = Parser::new(input)?;
    parser.vector_bindings = Some(Vec::new());
    let query = parser.parse_with_cte()?;
    let searches = parser.vector_bindings.take().unwrap_or_default();
    let bindings = if searches.iter().any(|s| s.indices().next().is_some()) {
        VectorBindings(Some(searches.into()))
    } else {
        VectorBindings::default()
    };
    Ok((query, bindings))
}

pub fn parse_pg_temporary_sql(
    input: &str,
    has_temporary_tables: bool,
) -> Result<Option<QueryWithCte>, ParseError> {
    let mut parser = Parser::new(input)?;
    if !has_temporary_tables && !parser.check(&Token::Create) {
        return Ok(None);
    }
    parser.lexer.fold_unquoted_identifiers();
    parser.parse_with_cte().map(Some)
}
