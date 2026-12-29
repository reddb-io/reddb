use crate::ast::{
    AlterUserAttribute, AlterUserStmt, CreateUserStmt, GrantObject, GrantObjectKind,
    GrantPrincipalRef, GrantStmt, LintPolicySource, PolicyPrincipalRef, PolicyResourceRef,
    PolicyUserRef, QueryExpr, RevokeStmt,
};
use crate::lexer::Token;
use crate::parser::{ParseError, Parser};

impl<'a> Parser<'a> {
    pub fn parse_create_user_statement(&mut self) -> Result<CreateUserStmt, ParseError> {
        if !self.consume_ident_ci("USER")? {
            return Err(ParseError::expected(
                vec!["USER"],
                self.peek(),
                self.position(),
            ));
        }
        let (tenant, username) = self.parse_user_name()?;

        let mut password = None;
        let mut role = "read".to_string();

        let _ = self.consume(&Token::With)? || self.consume_ident_ci("WITH")?;
        loop {
            if self.consume_ident_ci("PASSWORD")? {
                password = Some(self.parse_string()?);
            } else if self.consume_ident_ci("ROLE")? {
                role = self.expect_ident()?.to_ascii_lowercase();
            } else {
                break;
            }
        }

        let password = password
            .ok_or_else(|| ParseError::expected(vec!["PASSWORD"], self.peek(), self.position()))?;

        Ok(CreateUserStmt {
            tenant,
            username,
            password,
            role,
        })
    }

    pub fn parse_grant_statement(&mut self) -> Result<GrantStmt, ParseError> {
        self.advance()?;

        let (actions, all, columns) = self.parse_privilege_list()?;
        self.expect(Token::On)?;
        let object_kind = self.parse_grant_object_kind()?;
        let objects = self.parse_grant_object_list(&object_kind)?;
        self.expect(Token::To)?;
        let principals = self.parse_grant_principal_list()?;

        let with_grant_option = self.consume_grant_option_suffix()?;

        Ok(GrantStmt {
            actions,
            columns,
            object_kind,
            objects,
            principals,
            with_grant_option,
            all,
        })
    }

    pub fn parse_revoke_statement(&mut self) -> Result<RevokeStmt, ParseError> {
        self.advance()?;

        let grant_option_for = self.consume_grant_option_for_prefix()?;

        let (actions, all, columns) = self.parse_privilege_list()?;
        self.expect(Token::On)?;
        let object_kind = self.parse_grant_object_kind()?;
        let objects = self.parse_grant_object_list(&object_kind)?;
        self.expect(Token::From)?;
        let principals = self.parse_grant_principal_list()?;

        Ok(RevokeStmt {
            actions,
            columns,
            object_kind,
            objects,
            principals,
            grant_option_for,
            all,
        })
    }

    pub fn parse_alter_user_statement(&mut self) -> Result<AlterUserStmt, ParseError> {
        if !self.consume_ident_ci("USER")? {
            return Err(ParseError::expected(
                vec!["USER"],
                self.peek(),
                self.position(),
            ));
        }
        let (tenant, username) = self.parse_user_name()?;

        let mut attributes = Vec::new();
        loop {
            if self.consume_ident_ci("VALID")? {
                if !self.consume_ident_ci("UNTIL")? {
                    return Err(ParseError::expected(
                        vec!["UNTIL"],
                        self.peek(),
                        self.position(),
                    ));
                }
                let ts = self.parse_string()?;
                attributes.push(AlterUserAttribute::ValidUntil(ts));
            } else if self.consume_ident_ci("CONNECTION")? {
                if !self.consume(&Token::Limit)? && !self.consume_ident_ci("LIMIT")? {
                    return Err(ParseError::expected(
                        vec!["LIMIT"],
                        self.peek(),
                        self.position(),
                    ));
                }
                let n = self.parse_integer()?;
                attributes.push(AlterUserAttribute::ConnectionLimit(n));
            } else if self.consume(&Token::Enable)? {
                attributes.push(AlterUserAttribute::Enable);
            } else if self.consume(&Token::Disable)? {
                attributes.push(AlterUserAttribute::Disable);
            } else if self.consume(&Token::Set)? {
                if !self.consume_ident_ci("SEARCH_PATH")? {
                    return Err(ParseError::expected(
                        vec!["search_path"],
                        self.peek(),
                        self.position(),
                    ));
                }
                if !self.consume(&Token::Eq)? && !self.consume(&Token::To)? {
                    return Err(ParseError::expected(
                        vec!["="],
                        self.peek(),
                        self.position(),
                    ));
                }
                let value = self.parse_string()?;
                attributes.push(AlterUserAttribute::SetSearchPath(value));
            } else if self.consume(&Token::Add)? || self.consume_ident_ci("ADD")? {
                if !self.consume(&Token::Group)? && !self.consume_ident_ci("GROUP")? {
                    return Err(ParseError::expected(
                        vec!["GROUP"],
                        self.peek(),
                        self.position(),
                    ));
                }
                let group = self.expect_ident()?;
                attributes.push(AlterUserAttribute::AddGroup(group));
            } else if self.consume(&Token::Drop)? || self.consume_ident_ci("DROP")? {
                if !self.consume(&Token::Group)? && !self.consume_ident_ci("GROUP")? {
                    return Err(ParseError::expected(
                        vec!["GROUP"],
                        self.peek(),
                        self.position(),
                    ));
                }
                let group = self.expect_ident()?;
                attributes.push(AlterUserAttribute::DropGroup(group));
            } else if self.consume_ident_ci("PASSWORD")? {
                let pw = self.parse_string()?;
                attributes.push(AlterUserAttribute::Password(pw));
            } else {
                break;
            }
        }

        if attributes.is_empty() {
            return Err(ParseError::expected(
                vec![
                    "VALID",
                    "CONNECTION",
                    "ENABLE",
                    "DISABLE",
                    "SET",
                    "ADD",
                    "DROP",
                    "PASSWORD",
                ],
                self.peek(),
                self.position(),
            ));
        }

        Ok(AlterUserStmt {
            tenant,
            username,
            attributes,
        })
    }

    pub fn parse_create_iam_policy_after_keywords(&mut self) -> Result<QueryExpr, ParseError> {
        let id = self.parse_string()?;
        if !self.consume(&Token::As)? && !self.consume_ident_ci("AS")? {
            return Err(ParseError::expected(
                vec!["AS"],
                self.peek(),
                self.position(),
            ));
        }
        let json = self.parse_string()?;
        Ok(QueryExpr::CreateIamPolicy { id, json })
    }

    pub fn parse_drop_iam_policy_after_keywords(&mut self) -> Result<QueryExpr, ParseError> {
        let id = self.parse_string()?;
        Ok(QueryExpr::DropIamPolicy { id })
    }

    pub fn parse_attach_policy(&mut self) -> Result<QueryExpr, ParseError> {
        self.advance()?;
        if !self.consume(&Token::Policy)? && !self.consume_ident_ci("POLICY")? {
            return Err(ParseError::expected(
                vec!["POLICY"],
                self.peek(),
                self.position(),
            ));
        }
        let policy_id = self.parse_string()?;
        self.expect(Token::To)?;
        let principal = self.parse_iam_principal_kind()?;
        Ok(QueryExpr::AttachPolicy {
            policy_id,
            principal,
        })
    }

    pub fn parse_detach_policy(&mut self) -> Result<QueryExpr, ParseError> {
        self.advance()?;
        if !self.consume(&Token::Policy)? && !self.consume_ident_ci("POLICY")? {
            return Err(ParseError::expected(
                vec!["POLICY"],
                self.peek(),
                self.position(),
            ));
        }
        let policy_id = self.parse_string()?;
        self.expect(Token::From)?;
        let principal = self.parse_iam_principal_kind()?;
        Ok(QueryExpr::DetachPolicy {
            policy_id,
            principal,
        })
    }

    pub fn parse_simulate_policy(&mut self) -> Result<QueryExpr, ParseError> {
        self.advance()?;
        let user = self.parse_iam_user_ref()?;
        if !self.consume_ident_ci("ACTION")? {
            return Err(ParseError::expected(
                vec!["ACTION"],
                self.peek(),
                self.position(),
            ));
        }
        let action = self.parse_iam_action_token()?;
        self.expect(Token::On)?;
        let resource = self.parse_iam_resource_ref()?;
        Ok(QueryExpr::SimulatePolicy {
            user,
            action,
            resource,
        })
    }

    pub fn parse_migrate_policy_mode(&mut self) -> Result<QueryExpr, ParseError> {
        self.advance()?;
        if !self.consume(&Token::Policy)? && !self.consume_ident_ci("POLICY")? {
            return Err(ParseError::expected(
                vec!["POLICY"],
                self.peek(),
                self.position(),
            ));
        }
        if !self.consume(&Token::Mode)? && !self.consume_ident_ci("MODE")? {
            return Err(ParseError::expected(
                vec!["MODE"],
                self.peek(),
                self.position(),
            ));
        }
        if !self.consume(&Token::To)? && !self.consume_ident_ci("TO")? {
            return Err(ParseError::expected(
                vec!["TO"],
                self.peek(),
                self.position(),
            ));
        }
        let target = self.parse_string()?;
        let dry_run = if self.consume_ident_ci("DRY")? {
            if !self.consume_ident_ci("RUN")? {
                return Err(ParseError::expected(
                    vec!["RUN"],
                    self.peek(),
                    self.position(),
                ));
            }
            true
        } else {
            false
        };
        Ok(QueryExpr::MigratePolicyMode { target, dry_run })
    }

    pub fn parse_lint_policy(&mut self) -> Result<QueryExpr, ParseError> {
        self.advance()?;
        if !self.consume(&Token::Policy)? && !self.consume_ident_ci("POLICY")? {
            return Err(ParseError::expected(
                vec!["POLICY"],
                self.peek(),
                self.position(),
            ));
        }
        if self.consume(&Token::Json)? || self.consume_ident_ci("JSON")? {
            let json = self.parse_string()?;
            return Ok(QueryExpr::LintPolicy {
                source: LintPolicySource::Json(json),
            });
        }
        let id = self.parse_string()?;
        Ok(QueryExpr::LintPolicy {
            source: LintPolicySource::Id(id),
        })
    }

    pub fn parse_show_iam_after_show(&mut self) -> Result<Option<QueryExpr>, ParseError> {
        if self.consume_ident_ci("POLICIES")? {
            if self.consume(&Token::For)? || self.consume_ident_ci("FOR")? {
                let principal = self.parse_iam_principal_kind()?;
                return Ok(Some(QueryExpr::ShowPolicies {
                    filter: Some(principal),
                }));
            }
            return Ok(Some(QueryExpr::ShowPolicies { filter: None }));
        }
        if self.consume_ident_ci("EFFECTIVE")? {
            if !self.consume_ident_ci("PERMISSIONS")? {
                return Err(ParseError::expected(
                    vec!["PERMISSIONS"],
                    self.peek(),
                    self.position(),
                ));
            }
            if !self.consume(&Token::For)? && !self.consume_ident_ci("FOR")? {
                return Err(ParseError::expected(
                    vec!["FOR"],
                    self.peek(),
                    self.position(),
                ));
            }
            let user = self.parse_iam_user_ref()?;
            let resource = if self.consume(&Token::On)? || self.consume_ident_ci("ON")? {
                Some(self.parse_iam_resource_ref()?)
            } else {
                None
            };
            return Ok(Some(QueryExpr::ShowEffectivePermissions { user, resource }));
        }
        Ok(None)
    }

    pub(crate) fn parse_iam_principal_kind(&mut self) -> Result<PolicyPrincipalRef, ParseError> {
        if self.consume_ident_ci("USER")? {
            let user = self.parse_iam_user_ref()?;
            Ok(PolicyPrincipalRef::User(user))
        } else if self.consume(&Token::Group)? || self.consume_ident_ci("GROUP")? {
            let g = self.expect_ident()?;
            Ok(PolicyPrincipalRef::Group(g))
        } else {
            Err(ParseError::expected(
                vec!["USER", "GROUP"],
                self.peek(),
                self.position(),
            ))
        }
    }

    fn parse_iam_user_ref(&mut self) -> Result<PolicyUserRef, ParseError> {
        let (tenant, username) = self.parse_user_name()?;
        Ok(PolicyUserRef { tenant, username })
    }

    fn parse_iam_resource_ref(&mut self) -> Result<PolicyResourceRef, ParseError> {
        if matches!(self.peek(), Token::String(_)) {
            let raw = self.parse_string()?;
            let (kind, name) = raw.split_once(':').ok_or_else(|| {
                ParseError::new(
                    format!("resource must be `kind:name`, got {raw:?}"),
                    self.position(),
                )
            })?;
            return Ok(PolicyResourceRef {
                kind: kind.to_string(),
                name: name.to_string(),
            });
        }
        let kind = self.expect_ident_or_keyword()?.to_ascii_lowercase();
        if !self.consume(&Token::Colon)? {
            return Err(ParseError::expected(
                vec![":"],
                self.peek(),
                self.position(),
            ));
        }
        let mut name = self.expect_ident_or_keyword()?;
        while self.consume(&Token::Dot)? {
            let next = self.expect_ident_or_keyword()?;
            name.push('.');
            name.push_str(&next);
        }
        Ok(PolicyResourceRef { kind, name })
    }

    fn parse_iam_action_token(&mut self) -> Result<String, ParseError> {
        if matches!(self.peek(), Token::String(_)) {
            return self.parse_string();
        }
        match self.peek() {
            Token::Select => {
                self.advance()?;
                Ok("select".into())
            }
            Token::Insert => {
                self.advance()?;
                Ok("insert".into())
            }
            Token::Update => {
                self.advance()?;
                Ok("update".into())
            }
            Token::Delete => {
                self.advance()?;
                Ok("delete".into())
            }
            Token::Drop => {
                self.advance()?;
                Ok("drop".into())
            }
            Token::Create => {
                self.advance()?;
                Ok("create".into())
            }
            Token::Alter => {
                self.advance()?;
                Ok("alter".into())
            }
            Token::Ident(_) => {
                let raw = self.expect_ident()?;
                Ok(raw.to_ascii_lowercase())
            }
            other => Err(ParseError::expected(
                vec!["action keyword"],
                other,
                self.position(),
            )),
        }
    }

    fn parse_privilege_list(
        &mut self,
    ) -> Result<(Vec<String>, bool, Option<Vec<String>>), ParseError> {
        if self.consume(&Token::All)? || self.consume_ident_ci("ALL")? {
            let _ = self.consume_ident_ci("PRIVILEGES")?;
            let columns = self.parse_optional_column_list()?;
            return Ok((vec!["ALL".to_string()], true, columns));
        }

        let mut actions = Vec::new();
        loop {
            actions.push(self.parse_privilege_keyword()?);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        let columns = self.parse_optional_column_list()?;
        Ok((actions, false, columns))
    }

    fn parse_privilege_keyword(&mut self) -> Result<String, ParseError> {
        match self.peek() {
            Token::Select => {
                self.advance()?;
                Ok("SELECT".to_string())
            }
            Token::Insert => {
                self.advance()?;
                Ok("INSERT".to_string())
            }
            Token::Update => {
                self.advance()?;
                Ok("UPDATE".to_string())
            }
            Token::Delete => {
                self.advance()?;
                Ok("DELETE".to_string())
            }
            Token::Truncate => {
                self.advance()?;
                Ok("TRUNCATE".to_string())
            }
            Token::Ident(name)
                if matches!(
                    name.to_ascii_uppercase().as_str(),
                    "REFERENCES" | "EXECUTE" | "USAGE" | "UNMASK"
                ) =>
            {
                let upper = name.to_ascii_uppercase();
                self.advance()?;
                Ok(upper)
            }
            other => Err(ParseError::expected(
                vec![
                    "SELECT",
                    "INSERT",
                    "UPDATE",
                    "DELETE",
                    "TRUNCATE",
                    "REFERENCES",
                    "EXECUTE",
                    "USAGE",
                ],
                other,
                self.position(),
            )),
        }
    }

    fn parse_optional_column_list(&mut self) -> Result<Option<Vec<String>>, ParseError> {
        if !self.check(&Token::LParen) {
            return Ok(None);
        }
        self.expect(Token::LParen)?;
        let mut cols = Vec::new();
        loop {
            cols.push(self.expect_ident()?);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        self.expect(Token::RParen)?;
        Ok(Some(cols))
    }

    fn parse_grant_object_kind(&mut self) -> Result<GrantObjectKind, ParseError> {
        if self.consume(&Token::Table)? {
            Ok(GrantObjectKind::Table)
        } else if self.consume(&Token::Schema)? {
            Ok(GrantObjectKind::Schema)
        } else if self.consume_ident_ci("DATABASE")? {
            Ok(GrantObjectKind::Database)
        } else if self.consume_ident_ci("FUNCTION")? {
            Ok(GrantObjectKind::Function)
        } else {
            Ok(GrantObjectKind::Table)
        }
    }

    fn parse_grant_object_list(
        &mut self,
        kind: &GrantObjectKind,
    ) -> Result<Vec<GrantObject>, ParseError> {
        let mut out = Vec::new();
        loop {
            if matches!(kind, GrantObjectKind::Database) {
                let name = self.expect_ident()?;
                out.push(GrantObject { schema: None, name });
            } else {
                let first = self.expect_ident()?;
                let (schema, name) = if self.consume(&Token::Dot)? {
                    let second = self.expect_ident_or_keyword()?;
                    (Some(first), second)
                } else {
                    (None, first)
                };
                out.push(GrantObject { schema, name });
            }
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        Ok(out)
    }

    fn parse_grant_principal_list(&mut self) -> Result<Vec<GrantPrincipalRef>, ParseError> {
        let mut out = Vec::new();
        loop {
            if self.consume_ident_ci("PUBLIC")? {
                out.push(GrantPrincipalRef::Public);
            } else if self.consume(&Token::Group)? || self.consume_ident_ci("GROUP")? {
                let g = self.expect_ident()?;
                out.push(GrantPrincipalRef::Group(g));
            } else {
                let (tenant, name) = self.parse_user_name()?;
                out.push(GrantPrincipalRef::User { tenant, name });
            }
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        Ok(out)
    }

    fn parse_user_name(&mut self) -> Result<(Option<String>, String), ParseError> {
        let first = self.expect_ident()?;
        if self.consume(&Token::Dot)? {
            let name = self.expect_ident()?;
            Ok((Some(first), name))
        } else {
            Ok((None, first))
        }
    }

    fn consume_grant_option_suffix(&mut self) -> Result<bool, ParseError> {
        if self.consume(&Token::With)? {
            if !self.consume_ident_ci("GRANT")? {
                return Err(ParseError::expected(
                    vec!["GRANT"],
                    self.peek(),
                    self.position(),
                ));
            }
            if !self.consume_ident_ci("OPTION")? {
                return Err(ParseError::expected(
                    vec!["OPTION"],
                    self.peek(),
                    self.position(),
                ));
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn consume_grant_option_for_prefix(&mut self) -> Result<bool, ParseError> {
        let saved_pos = self.position();
        if !matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case("GRANT")) {
            return Ok(false);
        }
        self.advance()?;
        if !self.consume_ident_ci("OPTION")? {
            return Err(ParseError::expected(vec!["OPTION"], self.peek(), saved_pos));
        }
        if !self.consume(&Token::For)? && !self.consume_ident_ci("FOR")? {
            return Err(ParseError::expected(vec!["FOR"], self.peek(), saved_pos));
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parser(input: &str) -> Parser<'_> {
        Parser::new(input).unwrap_or_else(|err| panic!("failed to lex {input:?}: {err:?}"))
    }

    #[test]
    fn parse_grant_statement_covers_columns_default_table_and_principals() {
        let grant = parser(
            "GRANT SELECT, UPDATE (id, email) ON public.users TO PUBLIC, GROUP analysts, tenant.alice WITH GRANT OPTION",
        )
        .parse_grant_statement()
        .expect("grant");

        assert_eq!(grant.actions, vec!["SELECT", "UPDATE"]);
        assert_eq!(
            grant.columns.as_deref(),
            Some(&["id".to_string(), "email".to_string()][..])
        );
        assert_eq!(grant.object_kind, GrantObjectKind::Table);
        assert_eq!(grant.objects.len(), 1);
        assert_eq!(grant.objects[0].schema.as_deref(), Some("public"));
        assert_eq!(grant.objects[0].name, "users");
        assert!(matches!(grant.principals[0], GrantPrincipalRef::Public));
        assert!(matches!(
            &grant.principals[1],
            GrantPrincipalRef::Group(group) if group == "analysts"
        ));
        assert!(matches!(
            &grant.principals[2],
            GrantPrincipalRef::User { tenant: Some(t), name } if t == "tenant" && name == "alice"
        ));
        assert!(grant.with_grant_option);
        assert!(!grant.all);
    }

    #[test]
    fn parse_revoke_statement_covers_grant_option_for_all_and_function_objects() {
        let revoke = parser(
            "REVOKE GRANT OPTION FOR ALL PRIVILEGES (id) ON FUNCTION public.recalc FROM GROUP analysts",
        )
        .parse_revoke_statement()
        .expect("revoke");

        assert!(revoke.grant_option_for);
        assert!(revoke.all);
        assert_eq!(revoke.actions, vec!["ALL"]);
        assert_eq!(revoke.columns.as_deref(), Some(&["id".to_string()][..]));
        assert_eq!(revoke.object_kind, GrantObjectKind::Function);
        assert_eq!(revoke.objects[0].schema.as_deref(), Some("public"));
        assert_eq!(revoke.objects[0].name, "recalc");
        assert!(matches!(
            &revoke.principals[0],
            GrantPrincipalRef::Group(group) if group == "analysts"
        ));

        let revoke = parser("REVOKE USAGE ON SCHEMA analytics FROM bob")
            .parse_revoke_statement()
            .expect("revoke without grant option");
        assert!(!revoke.grant_option_for);
        assert_eq!(revoke.object_kind, GrantObjectKind::Schema);
        assert_eq!(revoke.objects[0].name, "analytics");
    }

    #[test]
    fn parse_grant_and_revoke_option_errors_are_specific() {
        let err = parser("GRANT SELECT ON TABLE users TO alice WITH OPTION")
            .parse_grant_statement()
            .unwrap_err();
        assert!(err.to_string().contains("expected: GRANT"), "{err}");

        let err = parser("GRANT SELECT ON TABLE users TO alice WITH GRANT")
            .parse_grant_statement()
            .unwrap_err();
        assert!(err.to_string().contains("expected: OPTION"), "{err}");

        let err = parser("REVOKE GRANT SELECT ON TABLE users FROM alice")
            .parse_revoke_statement()
            .unwrap_err();
        assert!(err.to_string().contains("expected: OPTION"), "{err}");

        let err = parser("REVOKE GRANT OPTION SELECT ON TABLE users FROM alice")
            .parse_revoke_statement()
            .unwrap_err();
        assert!(err.to_string().contains("expected: FOR"), "{err}");
    }

    #[test]
    fn parse_alter_user_statement_covers_attribute_variants_and_errors() {
        let mut p = parser(
            "ALTER USER tenant.bob VALID UNTIL '2030-01-01' CONNECTION LIMIT 10 ENABLE \
             SET search_path TO 'public,analytics' ADD GROUP analysts DROP GROUP temp PASSWORD 'pw'",
        );
        p.expect(Token::Alter).expect("ALTER");
        let stmt = p.parse_alter_user_statement().expect("alter user");

        assert_eq!(stmt.tenant.as_deref(), Some("tenant"));
        assert_eq!(stmt.username, "bob");
        assert!(matches!(
            &stmt.attributes[0],
            AlterUserAttribute::ValidUntil(value) if value == "2030-01-01"
        ));
        assert!(matches!(
            stmt.attributes[1],
            AlterUserAttribute::ConnectionLimit(10)
        ));
        assert!(matches!(stmt.attributes[2], AlterUserAttribute::Enable));
        assert!(matches!(
            &stmt.attributes[3],
            AlterUserAttribute::SetSearchPath(value) if value == "public,analytics"
        ));
        assert!(matches!(
            &stmt.attributes[4],
            AlterUserAttribute::AddGroup(group) if group == "analysts"
        ));
        assert!(matches!(
            &stmt.attributes[5],
            AlterUserAttribute::DropGroup(group) if group == "temp"
        ));
        assert!(matches!(
            &stmt.attributes[6],
            AlterUserAttribute::Password(password) if password == "pw"
        ));

        let mut p = parser("ALTER USER alice");
        p.expect(Token::Alter).expect("ALTER");
        let err = p.parse_alter_user_statement().unwrap_err();
        assert!(err.to_string().contains("expected:"), "{err}");

        let mut p = parser("ALTER USER alice ADD ROLE analysts");
        p.expect(Token::Alter).expect("ALTER");
        let err = p.parse_alter_user_statement().unwrap_err();
        assert!(err.to_string().contains("expected: GROUP"), "{err}");
    }

    #[test]
    fn parse_create_user_statement_covers_role_and_password_errors() {
        let mut p = parser("CREATE USER tenant.alice WITH PASSWORD 'pw' ROLE admin");
        p.expect(Token::Create).expect("CREATE");
        let stmt = p.parse_create_user_statement().expect("create user");
        assert_eq!(stmt.tenant.as_deref(), Some("tenant"));
        assert_eq!(stmt.username, "alice");
        assert_eq!(stmt.password, "pw");
        assert_eq!(stmt.role, "admin");

        let mut p = parser("CREATE USER bob PASSWORD 'pw'");
        p.expect(Token::Create).expect("CREATE");
        let stmt = p.parse_create_user_statement().expect("create user");
        assert_eq!(stmt.tenant, None);
        assert_eq!(stmt.username, "bob");
        assert_eq!(stmt.role, "read");

        let mut p = parser("CREATE USER alice ROLE write");
        p.expect(Token::Create).expect("CREATE");
        let err = p.parse_create_user_statement().unwrap_err();
        assert!(err.to_string().contains("expected: PASSWORD"), "{err}");
    }

    #[test]
    fn parse_iam_policy_helpers_cover_policy_sources_and_principals() {
        assert!(matches!(
            parser("'readonly' AS '{\"Statement\":[]}'")
                .parse_create_iam_policy_after_keywords()
                .expect("create iam policy"),
            QueryExpr::CreateIamPolicy { ref id, ref json }
                if id == "readonly" && json == "{\"Statement\":[]}"
        ));
        assert!(matches!(
            parser("'readonly'")
                .parse_drop_iam_policy_after_keywords()
                .expect("drop iam policy"),
            QueryExpr::DropIamPolicy { ref id } if id == "readonly"
        ));
        assert!(matches!(
            parser("LINT POLICY JSON '{\"Statement\":[]}'")
                .parse_lint_policy()
                .expect("lint json"),
            QueryExpr::LintPolicy {
                source: LintPolicySource::Json(ref json),
            } if json == "{\"Statement\":[]}"
        ));
        assert!(matches!(
            parser("LINT POLICY 'readonly'")
                .parse_lint_policy()
                .expect("lint id"),
            QueryExpr::LintPolicy {
                source: LintPolicySource::Id(ref id),
            } if id == "readonly"
        ));
        assert!(matches!(
            parser("MIGRATE POLICY MODE TO 'policy_only' DRY RUN")
                .parse_migrate_policy_mode()
                .expect("migrate policy mode"),
            QueryExpr::MigratePolicyMode { ref target, dry_run }
                if target == "policy_only" && dry_run
        ));

        assert!(matches!(
            parser("ATTACH POLICY 'readonly' TO USER tenant.alice")
                .parse_attach_policy()
                .expect("attach policy"),
            QueryExpr::AttachPolicy {
                ref policy_id,
                principal: PolicyPrincipalRef::User(ref user),
            } if policy_id == "readonly"
                && user.tenant.as_deref() == Some("tenant")
                && user.username == "alice"
        ));
        assert!(matches!(
            parser("DETACH POLICY 'readonly' FROM GROUP analysts")
                .parse_detach_policy()
                .expect("detach policy"),
            QueryExpr::DetachPolicy {
                ref policy_id,
                principal: PolicyPrincipalRef::Group(ref group),
            } if policy_id == "readonly" && group == "analysts"
        ));
    }

    #[test]
    fn parse_show_and_simulate_helpers_cover_resources_and_action_errors() {
        let mut p = parser("SHOW POLICIES FOR USER tenant.alice");
        p.advance().expect("SHOW");
        assert!(matches!(
            p.parse_show_iam_after_show()
                .expect("show policies")
                .expect("iam show"),
            QueryExpr::ShowPolicies {
                filter: Some(PolicyPrincipalRef::User(ref user)),
            } if user.tenant.as_deref() == Some("tenant") && user.username == "alice"
        ));

        let mut p = parser("SHOW EFFECTIVE PERMISSIONS FOR alice ON TABLE:public.orders");
        p.advance().expect("SHOW");
        assert!(matches!(
            p.parse_show_iam_after_show()
                .expect("show effective")
                .expect("iam show"),
            QueryExpr::ShowEffectivePermissions {
                ref user,
                resource: Some(ref resource),
            } if user.tenant.is_none()
                && user.username == "alice"
                && resource.kind == "table"
                && resource.name == "public.orders"
        ));

        assert!(matches!(
            parser("SIMULATE alice ACTION DELETE ON 'table:public.orders'")
                .parse_simulate_policy()
                .expect("simulate"),
            QueryExpr::SimulatePolicy {
                ref user,
                ref action,
                ref resource,
            } if user.username == "alice"
                && action == "delete"
                && resource.kind == "table"
                && resource.name == "public.orders"
        ));

        let err = parser("SIMULATE alice ACTION 42 ON table:public.orders")
            .parse_simulate_policy()
            .unwrap_err();
        assert!(
            err.to_string().contains("expected: action keyword"),
            "{err}"
        );

        let err = parser("SIMULATE alice ACTION SELECT ON 'missing-colon'")
            .parse_simulate_policy()
            .unwrap_err();
        assert!(err.to_string().contains("kind:name"), "{err}");
    }

    #[test]
    fn parse_grant_and_revoke_unmask_privileges() {
        let QueryExpr::Grant(grant_table) =
            crate::parser::parse("GRANT UNMASK ON TABLE users TO analyst")
                .expect("grant unmask table")
                .query
        else {
            panic!("expected Grant");
        };
        assert_eq!(grant_table.actions, vec!["UNMASK".to_string()]);
        assert_eq!(grant_table.columns, None);
        assert!(matches!(
            grant_table.principals.as_slice(),
            [GrantPrincipalRef::User { tenant: None, name }] if name == "analyst"
        ));

        let QueryExpr::Grant(grant_cols) =
            crate::parser::parse("GRANT UNMASK (email, phone) ON TABLE users TO analyst")
                .expect("grant unmask columns")
                .query
        else {
            panic!("expected Grant");
        };
        assert_eq!(grant_cols.actions, vec!["UNMASK".to_string()]);
        assert_eq!(
            grant_cols.columns,
            Some(vec!["email".to_string(), "phone".to_string()])
        );

        let QueryExpr::Revoke(revoke_cols) =
            crate::parser::parse("REVOKE UNMASK (email) ON TABLE users FROM analyst")
                .expect("revoke unmask columns")
                .query
        else {
            panic!("expected Revoke");
        };
        assert_eq!(revoke_cols.actions, vec!["UNMASK".to_string()]);
        assert_eq!(revoke_cols.columns, Some(vec!["email".to_string()]));
        assert!(matches!(
            revoke_cols.principals.as_slice(),
            [GrantPrincipalRef::User { tenant: None, name }] if name == "analyst"
        ));
    }
}
