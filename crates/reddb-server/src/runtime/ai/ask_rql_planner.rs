use crate::api::{RedDBError, RedDBResult};
use reddb_rql::ast::QueryExpr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateDisposition {
    ReadOnly,
    Mutating,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedCandidate {
    pub rql: String,
    pub disposition: CandidateDisposition,
    pub statement_type: &'static str,
}

impl ValidatedCandidate {
    pub fn is_read_only(&self) -> bool {
        matches!(self.disposition, CandidateDisposition::ReadOnly)
    }
}

pub fn validate_candidate(rql: &str) -> RedDBResult<ValidatedCandidate> {
    let trimmed = rql.trim();
    let trimmed = trimmed.strip_suffix(';').unwrap_or(trimmed).trim_end();
    if trimmed.is_empty() {
        return Err(RedDBError::Query(
            "ASK planner produced an empty RQL candidate".to_string(),
        ));
    }
    let parsed = reddb_rql::parser::parse(trimmed).map_err(|err| {
        RedDBError::Query(format!(
            "ASK planner produced an invalid RQL candidate: {err}"
        ))
    })?;
    let (disposition, statement_type) = classify(&parsed.query);
    Ok(ValidatedCandidate {
        rql: trimmed.to_string(),
        disposition,
        statement_type,
    })
}

pub(super) fn bound_exploratory_select(
    mut sql: String,
    params: &[crate::json::Value],
) -> RedDBResult<String> {
    use crate::runtime::query_request::ParamValue;
    use reddb_rql::{Lexer, Token};
    const CAP: u64 = crate::runtime::ask_pipeline::DEFAULT_ROW_CAP as u64;
    const DEFAULT_SAMPLE: u64 = 10;
    let outer_limit = |sql: &str| {
        let parsed = reddb_rql::parser::parse(sql)
            .map_err(|err| RedDBError::Query(format!("Invalid ASK exploration: {err}")))?;
        Ok::<_, RedDBError>(match parsed.query {
            QueryExpr::Table(t) => Some((t.limit, t.limit_param)),
            QueryExpr::Join(j) => Some((j.limit, j.limit_param)),
            _ => None,
        })
    };
    let Some((limit, slot)) = outer_limit(&sql)? else {
        return Ok(sql);
    };
    let invalid_limit = || {
        RedDBError::Query(format!(
            "ASK exploratory SELECT requires an output LIMIT of at most {CAP}"
        ))
    };
    if let Some(slot) = slot {
        let bound = params
            .get(slot)
            .and_then(|v| ParamValue::decode_json(v).ok());
        let count = match bound {
            Some(ParamValue::Int64(n)) => u64::try_from(n).ok(),
            Some(ParamValue::UInt64(n)) => Some(n),
            Some(ParamValue::Float64(n)) if n >= 0.0 && n.fract() == 0.0 => Some(n as u64),
            _ => None,
        };
        return count
            .filter(|&n| n <= CAP)
            .map(|_| sql)
            .ok_or_else(invalid_limit);
    }
    if limit.is_some_and(|n| n <= CAP) {
        return Ok(sql);
    }
    let tokens = Lexer::new(&sql).tokenize().map_err(|_| invalid_limit())?;
    let mut depth = 0usize;
    let mut replacement = None;
    for (i, item) in tokens.iter().enumerate() {
        let count = match &item.token {
            Token::LParen => {
                depth += 1;
                continue;
            }
            Token::RParen => {
                depth = depth.saturating_sub(1);
                continue;
            }
            _ if depth != 0 => continue,
            Token::Limit => tokens.get(i + 1),
            Token::Ident(s) if s.eq_ignore_ascii_case("fetch") => {
                match tokens.get(i + 1).map(|t| &t.token) {
                    Some(Token::First) => tokens.get(i + 2),
                    Some(Token::Ident(n)) if n.eq_ignore_ascii_case("next") => tokens.get(i + 2),
                    _ => continue,
                }
            }
            _ => continue,
        };
        if let Some(token) =
            count.filter(|t| matches!(t.token, Token::Integer(_) | Token::String(_) | Token::All))
        {
            replacement = Some(token.start.offset as usize..token.end.offset as usize);
            break;
        }
    }
    let requested = if let Some(range) = replacement {
        sql.replace_range(range, &CAP.to_string());
        CAP
    } else {
        let sample = DEFAULT_SAMPLE.min(CAP);
        sql.push_str(&format!("\nLIMIT {sample}"));
        sample
    };
    if outer_limit(&sql)? != Some((Some(requested), None)) {
        return Err(invalid_limit());
    }
    Ok(sql)
}

fn classify(query: &QueryExpr) -> (CandidateDisposition, &'static str) {
    use CandidateDisposition::{Mutating, ReadOnly};
    match query {
        QueryExpr::Table(_) => (ReadOnly, "select"),
        QueryExpr::Graph(_) => (ReadOnly, "graph"),
        QueryExpr::Join(_) => (ReadOnly, "join"),
        QueryExpr::Path(_) => (ReadOnly, "path"),
        QueryExpr::Vector(_) => (ReadOnly, "vector"),
        QueryExpr::Hybrid(_) => (ReadOnly, "hybrid"),
        QueryExpr::GraphCommand(_) => (ReadOnly, "graph_command"),
        QueryExpr::SearchCommand(_) => (ReadOnly, "search"),
        QueryExpr::RankOf(_) => (ReadOnly, "rank_of"),
        QueryExpr::ApproxRankOf(_) => (ReadOnly, "approx_rank_of"),
        QueryExpr::RankRange(_) => (ReadOnly, "rank_range"),
        QueryExpr::Insert(_) => (Mutating, "insert"),
        QueryExpr::Update(_) => (Mutating, "update"),
        QueryExpr::Delete(_) => (Mutating, "delete"),
        QueryExpr::Truncate(_) => (Mutating, "truncate"),
        QueryExpr::CreateTable(_) => (Mutating, "create_table"),
        QueryExpr::CreateCollection(_) => (Mutating, "create_collection"),
        QueryExpr::CreateQueue(_) => (Mutating, "create_queue"),
        QueryExpr::CreateIndex(_) => (Mutating, "create_index"),
        QueryExpr::AlterTable(_) => (Mutating, "alter_table"),
        QueryExpr::EventsBackfill(_) => (Mutating, "events_backfill"),
        _ => (Mutating, "mutating"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_candidate_classifies_read_only_select() {
        let candidate =
            validate_candidate("SELECT * FROM travelers WHERE passport = 'FDD-1'").unwrap();
        assert!(candidate.is_read_only());
        assert_eq!(candidate.statement_type, "select");
    }

    #[test]
    fn validate_candidate_classifies_mutating_delete() {
        let candidate =
            validate_candidate("DELETE FROM travelers WHERE passport = 'FDD-1'").unwrap();
        assert_eq!(candidate.disposition, CandidateDisposition::Mutating);
        assert_eq!(candidate.statement_type, "delete");
    }

    #[test]
    fn validate_candidate_rejects_invalid() {
        let err = validate_candidate("this is not valid rql").unwrap_err();
        assert!(
            err.to_string().contains("invalid RQL candidate"),
            "got: {err}"
        );
    }

    #[test]
    fn single_terminator_preserves_literals_and_statement_validation() {
        let candidate = validate_candidate(" SELECT 'a;b' ; ").unwrap();
        assert_eq!(candidate.rql, "SELECT 'a;b'");
        assert_eq!(candidate.disposition, CandidateDisposition::ReadOnly);
        assert!(validate_candidate("SELECT 1; SELECT 2;").is_err());
        assert_eq!(
            validate_candidate("DELETE FROM items;")
                .unwrap()
                .disposition,
            CandidateDisposition::Mutating
        );
    }

    #[test]
    fn validate_candidate_rejects_empty() {
        let err = validate_candidate("   ").unwrap_err();
        assert!(err.to_string().contains("empty RQL candidate"));
    }
}
