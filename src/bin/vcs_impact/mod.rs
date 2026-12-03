use std::collections::BTreeMap;

use reddb_rql::ast::{QueryExpr, TableSource};
use reddb_rql::{Lexer, Token};

const MAX_ROWS: usize = 1_000;

pub(super) fn run(
    flags: &std::collections::HashMap<String, reddb::cli::types::FlagValue>,
    args: &[&str],
) -> Result<String, String> {
    let [base, head, sql] = args else {
        return Err("usage: red vcs impact <base> <head> <select> --path <database>".into());
    };
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let (source_end, has_limit, ordered) = query_source(sql)?;
    super::flag_string(flags, "path").ok_or("vcs impact requires --path")?;
    let runtime = super::open_local_runtime_with_read_only(flags, true)?;
    let vcs = reddb::application::VcsUseCases::new(&runtime);
    let base = vcs
        .resolve_commitish(base)
        .map_err(|error| error.to_string())?
        .to_string();
    let head = vcs
        .resolve_commitish(head)
        .map_err(|error| error.to_string())?
        .to_string();

    let read = |hash: &str| -> Result<_, String> {
        let (prefix, suffix) = sql.split_at(source_end);
        let limit = if has_limit {
            String::new()
        } else {
            format!("\nLIMIT {}", MAX_ROWS + 1)
        };
        let sql = format!("{prefix} AS OF COMMIT '{hash}'{suffix}{limit}");
        let result = runtime
            .execute_query(&sql)
            .map_err(|error| error.to_string())?
            .result;
        if result.records.len() > MAX_ROWS {
            return Err(format!(
                "query returned more than {MAX_ROWS} rows, add a bounded LIMIT"
            ));
        }
        if result.pre_serialized_json.is_some() {
            return Err("vcs impact requires a materialized table result".into());
        }
        Ok(result)
    };

    let before = read(&base)?;
    let after = read(&head)?;
    let before_keys: Vec<_> = before
        .records
        .iter()
        .map(|row| row_key(row, &before.columns))
        .collect();
    let after_keys: Vec<_> = after
        .records
        .iter()
        .map(|row| row_key(row, &after.columns))
        .collect();
    let removed = unmatched(&before_keys, &after_keys)
        .map(|index| row_json(&before.records[index], &before.columns))
        .collect::<Vec<_>>();
    let added = unmatched(&after_keys, &before_keys)
        .map(|index| row_json(&after.records[index], &after.columns))
        .collect::<Vec<_>>();
    let reordered = ordered && added.is_empty() && removed.is_empty() && before_keys != after_keys;
    let columns_changed = before.columns != after.columns;
    let changed = columns_changed || reordered || !added.is_empty() || !removed.is_empty();
    if super::wants_json(flags) {
        return Ok(reddb::json!({
            "base": base,
            "head": head,
            "changed": changed,
            "before_count": before.records.len(),
            "after_count": after.records.len(),
            "before_columns": before.columns,
            "after_columns": after.columns,
            "order_changed": reordered,
            "removed": removed,
            "added": added,
        })
        .to_string_compact());
    }

    use std::fmt::Write;
    let mut output = format!(
        "{base} → {head}\n{} → {} rows\n",
        before.records.len(),
        after.records.len()
    );
    if !changed {
        output.push_str("No result changes\n");
    }
    if columns_changed {
        writeln!(
            output,
            "Columns changed from {:?} to {:?}",
            before.columns, after.columns
        )
        .expect("write to string");
    }
    if reordered {
        output.push_str("Row order changed\n");
    }
    for (prefix, rows) in [("-", removed), ("+", added)] {
        for row in rows {
            writeln!(output, "{prefix} {}", row.to_string_compact()).expect("write to string");
        }
    }
    Ok(output)
}

fn query_source(sql: &str) -> Result<(usize, bool, bool), String> {
    let QueryExpr::Table(query) = reddb_rql::parse_frontend(sql)
        .map_err(|error| error.to_string())?
        .into_query_expr()
    else {
        return Err("vcs impact requires one SELECT on a versioned table".into());
    };
    if query.as_of.is_some()
        || query.expand.is_some()
        || query.table.is_empty()
        || matches!(query.source, Some(TableSource::Subquery(_)))
    {
        return Err(
            "vcs impact requires a direct table source with no AS OF or WITH EXPAND".into(),
        );
    }
    if query.limit_param.is_some()
        || query.offset_param.is_some()
        || query.limit.is_some_and(|value| value > MAX_ROWS as u64)
        || (query.offset.is_some() && query.limit.is_none())
        || ((query.offset.is_some() || query.limit.is_some()) && query.order_by.is_empty())
    {
        return Err(format!(
            "vcs impact supports LIMIT up to {MAX_ROWS} with ORDER BY, and OFFSET with LIMIT"
        ));
    }

    let tokens = Lexer::new(sql)
        .tokenize()
        .map_err(|error| error.to_string())?;
    if tokens
        .iter()
        .filter(|item| item.token == Token::Select)
        .count()
        != 1
    {
        return Err("vcs impact supports SELECT statements without subqueries".into());
    }
    let mut depth: usize = 0;
    let from = tokens
        .iter()
        .position(|item| match item.token {
            Token::LParen => {
                depth += 1;
                false
            }
            Token::RParen => {
                depth = depth.saturating_sub(1);
                false
            }
            Token::From => depth == 0,
            _ => false,
        })
        .ok_or("vcs impact requires a FROM clause")?;
    let mut end = from + 1;
    if !tokens
        .get(end)
        .is_some_and(|item| matches!(item.token, Token::Ident(_) | Token::QuotedIdent(_)))
    {
        return Err("vcs impact requires a named table source".into());
    }
    while tokens
        .get(end + 1)
        .is_some_and(|item| item.token == Token::Dot)
    {
        end += 2;
    }
    if query.alias.is_some() {
        end += if tokens
            .get(end + 1)
            .is_some_and(|item| item.token == Token::As)
        {
            2
        } else {
            1
        };
    }
    let source_end = usize::try_from(tokens.get(end).ok_or("missing table source")?.end.offset)
        .map_err(|error| error.to_string())?;
    Ok((
        source_end,
        query.limit.is_some(),
        !query.order_by.is_empty(),
    ))
}

type RowKey = Vec<(String, Vec<u8>)>;

fn row_key(row: &reddb_engine::query::unified::UnifiedRecord, columns: &[String]) -> RowKey {
    columns
        .iter()
        .map(|column| {
            let value = row.get(column).unwrap_or(&reddb_types::Value::Null);
            let mut encoded = Vec::new();
            reddb_types::value_codec::encode(value, &mut encoded);
            (column.clone(), encoded)
        })
        .collect()
}

fn row_json(
    row: &reddb_engine::query::unified::UnifiedRecord,
    columns: &[String],
) -> reddb::json::Value {
    reddb::json::Value::Object(
        columns
            .iter()
            .map(|column| {
                let value = row.get(column).unwrap_or(&reddb_types::Value::Null);
                (column.clone(), value.to_json())
            })
            .collect(),
    )
}

fn unmatched<'a>(rows: &'a [RowKey], other: &'a [RowKey]) -> impl Iterator<Item = usize> + 'a {
    let mut remaining = BTreeMap::new();
    for row in other {
        *remaining.entry(row).or_insert(0usize) += 1;
    }
    rows.iter().enumerate().filter_map(move |(index, row)| {
        if let Some(count) = remaining.get_mut(row) {
            if *count != 0 {
                *count -= 1;
                return None;
            }
        }
        Some(index)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn impact_locates_top_level_source() {
        let sql = r#"SELECT count(*) FROM "public"."réserves" AS r WHERE r.active = true"#;
        let (end, has_limit, ordered) = query_source(sql).expect("direct source");
        assert_eq!(
            &sql[..end],
            r#"SELECT count(*) FROM "public"."réserves" AS r"#
        );
        assert!(!has_limit && !ordered);
        assert!(query_source("SELECT * FROM orders LIMIT 3").is_err());
        assert!(query_source("SELECT * FROM orders; DELETE FROM orders").is_err());
        assert!(query_source("SELECT * FROM orders AS OF BRANCH 'main'").is_err());
    }

    #[test]
    fn impact_compares_committed_branches_without_checkout() {
        use reddb::application::{
            Author, CheckoutInput, CheckoutTarget, CreateBranchInput, CreateCommitInput,
            VcsUseCases,
        };
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("impact.rdb");
        let runtime = reddb::RedDBRuntime::with_options(reddb::RedDBOptions::persistent(&path))
            .expect("open fixture");
        reddb::runtime::mvcc::set_current_connection_id(1);
        let vcs = VcsUseCases::new(&runtime);
        let commit = |message: &str| {
            vcs.commit(CreateCommitInput {
                connection_id: 1,
                message: message.into(),
                author: Author {
                    name: "Test".into(),
                    email: "test@example.test".into(),
                },
                committer: None,
                amend: false,
                allow_empty: true,
            })
            .expect("commit fixture");
        };
        for sql in [
            "CREATE TABLE orders (id INT PRIMARY KEY, blocked BOOLEAN)",
            "ALTER TABLE orders SET VERSIONED = true",
            "INSERT INTO orders (id, blocked) VALUES (1, false), (2, true)",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        commit("baseline");
        vcs.branch_create(CreateBranchInput {
            name: "proposed".into(),
            from: None,
            connection_id: 1,
        })
        .expect("branch");
        vcs.checkout(CheckoutInput {
            connection_id: 1,
            target: CheckoutTarget::Branch("proposed".into()),
            force: false,
        })
        .expect("checkout fixture branch");
        runtime
            .execute_query("UPDATE orders SET blocked = true WHERE id = 1")
            .expect("change in proposed branch");
        commit("block one additional order");
        runtime.checkpoint().expect("persist fixture");
        reddb::runtime::mvcc::clear_current_connection_id();
        drop(runtime);

        let flags = std::collections::HashMap::from([
            (
                "path".into(),
                reddb::cli::types::FlagValue::Str(path.to_string_lossy().into_owned()),
            ),
            ("json".into(), reddb::cli::types::FlagValue::Bool(true)),
        ]);
        let raw = run(
            &flags,
            &[
                "main",
                "proposed",
                "SELECT id FROM orders WHERE blocked = true",
            ],
        )
        .expect("compare branches");
        let json: serde_json::Value = serde_json::from_str(&raw).expect("parse the impact report");
        assert_eq!(json["before_count"], 1);
        assert_eq!(json["after_count"], 2);
        assert_eq!(json["added"], serde_json::json!([{"id": 1}]));
        assert_eq!(json["removed"], serde_json::json!([]));
        let raw = run(&flags, &["main", "proposed", "SELECT id FROM orders"])
            .expect("compare an unchanged projection");
        let json: serde_json::Value = serde_json::from_str(&raw).expect("parse unchanged report");
        assert_eq!(json["changed"], false);
        assert_eq!(json["before_columns"], serde_json::json!(["id"]));
    }

    #[test]
    fn impact_preserves_duplicate_multiplicity() {
        let row = vec![("status".into(), vec![42])];
        let before = vec![row.clone(), row.clone()];
        let after = vec![row];
        assert_eq!(unmatched(&before, &after).collect::<Vec<_>>(), vec![1]);
        assert_eq!(unmatched(&after, &before).count(), 0);
    }
}
