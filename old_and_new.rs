
#[cfg(test)]
mod b697_old_and_new {
    use super::{parse_multi, truncate_sql_for_slow_log, QueryExpr, UserId};
    fn contains_ascii_ci(haystack: &str, needle_lower: &[u8]) -> bool {
        if needle_lower.is_empty() {
            return true;
        }
        let bytes = haystack.as_bytes();
        if bytes.len() < needle_lower.len() {
            return false;
        }
        bytes
            .windows(needle_lower.len())
            .any(|window| window.eq_ignore_ascii_case(needle_lower))
    }

    /// `PASSWORD('x')`, `VERIFY_PASSWORD(pw, 'x')`, `SECRET('x')` and so on. Text
    /// between the name and the parenthesis can only be a space or a comment.
    fn calls_password_function(query: &str) -> bool {
        let bytes = query.as_bytes();
        let is_call = |mut rest: &[u8]| loop {
            rest = rest.trim_ascii_start();
            if rest.starts_with(b"(") {
                return true;
            }
            let end: &[u8] = match rest {
                [b'/', b'*', ..] => b"*/",
                [b'-', b'-', ..] => b"\n",
                _ => return false,
            };
            match rest.windows(end.len()).position(|part| part == end) {
                Some(at) => rest = &rest[at + end.len()..],
                None => return false,
            }
        };
        ["password", "secret"].iter().any(|name| {
            bytes.windows(name.len()).enumerate().any(|(at, part)| {
                part.eq_ignore_ascii_case(name.as_bytes()) && is_call(&bytes[at + name.len()..])
            })
        })
    }

    fn redact_sql_for_slow_log(query: &str) -> String {
        if contains_ascii_ci(query, b"secret") || contains_ascii_ci(query, b"vault") {
            return "secret statement (SQL redacted)".to_string();
        }
        if calls_password_function(query) {
            return "credential statement (SQL redacted)".to_string();
        }
        let credential_candidate = contains_ascii_ci(query, b"password")
            && contains_ascii_ci(query, b"user")
            && (contains_ascii_ci(query, b"create") || contains_ascii_ci(query, b"alter"));
        if !credential_candidate {
            return truncate_sql_for_slow_log(query);
        }
        match parse_multi(query) {
            Ok(QueryExpr::CreateUser(stmt)) => {
                let target = UserId::from_parts(stmt.tenant.as_deref(), &stmt.username);
                format!("CREATE USER {target} PASSWORD '***' ROLE {}", stmt.role)
            }
            Ok(QueryExpr::AlterUser(stmt))
                if stmt
                    .attributes
                    .iter()
                    .any(|attr| matches!(attr, reddb_rql::ast::AlterUserAttribute::Password(_))) =>
            {
                let target = UserId::from_parts(stmt.tenant.as_deref(), &stmt.username);
                format!("ALTER USER {target} PASSWORD '***'")
            }
            Ok(_) => "credential statement (SQL redacted)".to_string(),
            Err(_) => "credential statement (SQL redacted)".to_string(),
        }
    }

    #[test]
    fn b697_the_slow_log_hides_the_same_text() {
        let corpus = std::fs::read_to_string(std::env::var("B697_CORPUS").unwrap()).unwrap();
        let mut seen = std::collections::BTreeMap::<&str, usize>::new();
        let mut different = 0;
        for line in corpus.lines() {
            let line: crate::serde_json::Value = crate::serde_json::from_str(line).unwrap();
            let sql = line.as_str().unwrap().to_string();
            let (old, new) = (redact_sql_for_slow_log(&sql), super::redact_sql_for_slow_log(&sql));
            let kind = match old.as_str() {
                "secret statement (SQL redacted)" => "secret",
                "credential statement (SQL redacted)" => "credential",
                text if text == sql => "unchanged",
                text if text.contains("[truncated, ") => "cut",
                _ => "rewritten",
            };
            *seen.entry(kind).or_default() += 1;
            if old != new { different += 1; println!("DIFFERENT {sql:?} old {old:?} new {new:?}"); }
        }
        println!("COMPARED {seen:?} different {different}");
        assert_eq!(different, 0);
        assert_eq!(seen.len(), 5, "every kind of answer occurs: {seen:?}");
    }
}
