use super::error::ParseError;
use super::Parser;
use crate::ast::{
    ApplyMigrationQuery, ApplyMigrationTarget, CreateMigrationQuery, ExplainMigrationQuery,
    QueryExpr, RollbackMigrationQuery,
};
use crate::lexer::Token;

impl<'a> Parser<'a> {
    pub fn parse_create_migration_body(&mut self) -> Result<QueryExpr, ParseError> {
        let name = self.expect_ident()?;

        let mut depends_on: Vec<String> = Vec::new();
        let mut batch_size: Option<u64> = None;
        let mut no_rollback = false;

        loop {
            if self.consume_ident_ci("DEPENDS")? {
                self.expect(Token::On)?;
                loop {
                    depends_on.push(self.expect_ident()?);
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                }
            } else if self.consume_ident_ci("BATCH")? {
                let n = match self.peek().clone() {
                    Token::Integer(n) if n > 0 => {
                        self.advance()?;
                        n as u64
                    }
                    _ => {
                        return Err(ParseError::new(
                            "expected positive BATCH size".to_string(),
                            self.position(),
                        ));
                    }
                };
                self.expect(Token::Rows)?;
                batch_size = Some(n);
            } else if self.consume_ident_ci("NO")? {
                let _ = self.consume(&Token::Rollback)? || self.consume_ident_ci("ROLLBACK")?;
                no_rollback = true;
            } else {
                break;
            }
        }

        let _ = self.consume(&Token::As)?;

        let body = self.collect_remaining_input()?;

        Ok(QueryExpr::CreateMigration(CreateMigrationQuery {
            name,
            body,
            depends_on,
            batch_size,
            no_rollback,
        }))
    }

    pub fn parse_apply_migration(&mut self) -> Result<QueryExpr, ParseError> {
        if !self.consume_ident_ci("MIGRATION")? {
            return Err(ParseError::expected(
                vec!["MIGRATION"],
                self.peek(),
                self.position(),
            ));
        }

        let target = if self.consume(&Token::Star)? {
            ApplyMigrationTarget::All
        } else {
            let name = self.expect_ident()?;
            ApplyMigrationTarget::Named(name)
        };

        let for_tenant = if self.consume(&Token::For)? {
            if !self.consume_ident_ci("TENANT")? {
                return Err(ParseError::expected(
                    vec!["TENANT"],
                    self.peek(),
                    self.position(),
                ));
            }
            Some(self.expect_string_or_ident()?)
        } else {
            None
        };

        Ok(QueryExpr::ApplyMigration(ApplyMigrationQuery {
            target,
            for_tenant,
        }))
    }

    pub fn parse_rollback_migration_after_keyword(&mut self) -> Result<QueryExpr, ParseError> {
        self.consume_ident_ci("MIGRATION")?;
        let name = self.expect_ident()?;
        Ok(QueryExpr::RollbackMigration(RollbackMigrationQuery {
            name,
        }))
    }

    pub fn parse_explain_migration_after_keyword(&mut self) -> Result<QueryExpr, ParseError> {
        self.consume_ident_ci("MIGRATION")?;
        let name = if self.consume(&Token::Star)? {
            "*".to_string()
        } else {
            self.expect_ident()?
        };
        Ok(QueryExpr::ExplainMigration(ExplainMigrationQuery { name }))
    }

    pub fn collect_remaining_input(&mut self) -> Result<String, ParseError> {
        let start = self.position().offset as usize;
        let mut end = start;
        while !self.check(&Token::Eof) {
            end = self.current.end.offset as usize;
            self.advance()?;
        }
        Ok(self.lexer.source()[start..end].to_string())
    }

    pub fn expect_string_or_ident(&mut self) -> Result<String, ParseError> {
        match self.peek().clone() {
            Token::String(s) => {
                self.advance()?;
                Ok(s)
            }
            Token::Ident(_) => self.expect_ident(),
            other => Err(ParseError::expected(
                vec!["string or identifier"],
                &other,
                self.position(),
            )),
        }
    }
}
