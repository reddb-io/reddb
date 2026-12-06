//! Catalog projections used by PostgreSQL subscription and table-sync workers.
use super::super::catalog_views::{pg_type_oid, relation_oid};
use super::*;
use regex::Regex;
use std::sync::LazyLock;

static NAME_LIST: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:pubname\s+IN\s*\(([^)]*)\)|ARRAY\s*\[([^\]]*)\])").unwrap()
});
static LITERAL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"'((?:[^']|'')*)'").unwrap());
static OID: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:a\.attrelid\s*=\s*|gpt\.relid\s*=\s*|\],\s*)([0-9]+)").unwrap()
});
static TABLE_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)c\.relname\s*=\s*'((?:[^']|'')*)'").unwrap());

pub(super) async fn query<S: AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    sql: &str,
    norm: &str,
) -> Result<bool, PgWireError> {
    if norm.starts_with("copy ") {
        return copy(stream, runtime, auth, sql).await;
    }
    let membership = norm.starts_with("select t.pubname from ");
    let publication_view = norm.starts_with("select distinct t.schemaname, t.tablename")
        && norm.contains(" from pg_catalog.pg_publication_tables t ");
    let relations = publication_view || norm.starts_with("select distinct n.nspname, c.relname,");
    let relation = norm.starts_with("select c.oid, c.relreplident, c.relkind ");
    let attributes = norm.starts_with("select a.attnum, a.attname, a.atttypid,");
    let column_filter = norm.starts_with("select distinct (case when (array_length(gpt.attrs,");
    let row_filter = norm.starts_with("select distinct pg_get_expr(gpt.qual,");
    if !(membership || relations || relation || attributes || column_filter || row_filter) {
        return Ok(false);
    }
    if !may_stream(runtime, auth) || auth.is_none_or(|a| a.tenant.is_some()) {
        send_error(
            stream,
            "42501",
            "permission denied to read publication metadata",
        )
        .await?;
        return Ok(true);
    }
    let names: Vec<_> = NAME_LIST
        .captures(sql)
        .and_then(|m| m.get(1).or(m.get(2)))
        .map(|list| {
            LITERAL
                .captures_iter(list.as_str())
                .map(|m| m[1].replace("''", "'"))
                .collect()
        })
        .unwrap_or_default();
    let oid = OID.captures(sql).and_then(|m| m[1].parse::<u32>().ok());
    let table = TABLE_NAME.captures(sql).map(|m| m[1].replace("''", "'"));
    let catalog = match super::super::server::run_runtime_blocking(|| {
        runtime
            .db()
            .load_or_bootstrap_physical_metadata(false)
            .map_err(|e| e.to_string())
    }) {
        Ok(catalog) => catalog,
        Err(error) => {
            send_error(stream, "58030", &error).await?;
            return Ok(true);
        }
    };
    let mut data = Vec::new();
    let mut fields = Vec::new();
    if membership {
        fields.push("pubname");
        for name in &catalog.pg_publication_names {
            if names.contains(name) {
                data.push(vec![Some(name.clone())]);
            }
        }
    } else {
        let attnames = publication_view && norm.contains("t.attnames");
        let kind = relations
            && norm.split_once(" from ").is_some_and(|(fields, _)| {
                fields.contains("c.relkind") || fields.contains(" as relkind")
            });
        let generated = attributes
            && norm
                .split_once(" from ")
                .is_some_and(|(fields, _)| fields.contains("a.attgenerated"));
        if relations {
            fields.extend(if publication_view {
                ["schemaname", "tablename"]
            } else {
                ["nspname", "relname"]
            });
            if kind {
                fields.push("relkind");
            }
            if attnames {
                fields.push("attnames");
            } else if !publication_view {
                fields.push("attrs");
            }
        } else if relation {
            fields.extend(["oid", "relreplident", "relkind"]);
        } else if attributes {
            fields.extend(["attnum", "attname", "atttypid", "is_key"]);
            if generated {
                fields.push("generated");
            }
        } else {
            fields.push(if column_filter {
                "attrs"
            } else {
                "pg_get_expr"
            });
        }
        for contract in &catalog.collection_contracts {
            let Some(def) = &contract.table_def else {
                continue;
            };
            if contract.pg_publications.is_empty() {
                continue;
            }
            let id = relation_oid(&contract.name);
            if relations && contract.pg_publications.iter().any(|p| names.contains(p)) {
                let mut row = vec![Some("public".into()), Some(contract.name.clone())];
                if kind {
                    row.push(Some("r".into()));
                }
                if attnames {
                    let names = contract
                        .declared_columns
                        .iter()
                        .map(|column| {
                            format!(
                                "\"{}\"",
                                column.name.replace('\\', "\\\\").replace('"', "\\\"")
                            )
                        })
                        .collect::<Vec<_>>();
                    row.push(Some(format!("{{{}}}", names.join(","))));
                } else if !publication_view {
                    row.push(None);
                }
                data.push(row);
            } else if relation
                && table.as_ref() == Some(&contract.name)
                && norm.contains("n.nspname = 'public'")
            {
                data.push(vec![
                    Some(id.to_string()),
                    Some("d".into()),
                    Some("r".into()),
                ]);
            } else if attributes && oid == Some(id) {
                for (index, column) in contract.declared_columns.iter().enumerate() {
                    let mut row = vec![
                        Some((index + 1).to_string()),
                        Some(column.name.clone()),
                        Some(pg_type_oid(&column.data_type).to_string()),
                        Some(
                            if def.primary_key.contains(&column.name) {
                                "t"
                            } else {
                                "f"
                            }
                            .into(),
                        ),
                    ];
                    if generated {
                        row.push(Some(
                            if column.generated.is_some() { "t" } else { "f" }.into(),
                        ));
                    }
                    data.push(row);
                }
            } else if (column_filter || row_filter)
                && oid == Some(id)
                && contract.pg_publications.iter().any(|p| names.contains(p))
            {
                data.push(vec![None]);
            }
        }
    }
    rows(stream, &fields, &data).await?;
    write_frame(
        stream,
        &BackendMessage::CommandComplete(format!("SELECT {}", data.len())),
    )
    .await?;
    Ok(true)
}

async fn copy<S: AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    sql: &str,
) -> Result<bool, PgWireError> {
    use reddb_rql::lexer::{Lexer, Token};
    if !may_stream(runtime, auth) || auth.is_none_or(|a| a.tenant.is_some()) {
        send_error(stream, "42501", "permission denied to copy published table").await?;
        return Ok(true);
    }
    let parse = || -> Option<(String, Vec<String>)> {
        let tokens = Lexer::new(sql).tokenize().ok()?;
        let mut t = tokens.iter().map(|s| &s.token).skip(1);
        let schema = publication_identifier(t.next()?)?;
        if schema != "public" || t.next()? != &Token::Dot {
            return None;
        }
        let table = publication_identifier(t.next()?)?;
        if t.next()? != &Token::LParen {
            return None;
        }
        let mut fields = Vec::new();
        loop {
            fields.push(publication_identifier(t.next()?)?);
            match t.next()? {
                Token::RParen => break,
                Token::Comma => (),
                _ => return None,
            }
        }
        if !t.next()?.to_string().eq_ignore_ascii_case("to")
            || !t.next()?.to_string().eq_ignore_ascii_case("stdout")
            || t.next() != Some(&Token::Eof)
        {
            return None;
        }
        Some((table, fields))
    };
    let Some((table, fields)) = parse() else {
        send_error(
            stream,
            "0A000",
            "expected COPY public.table (columns) TO STDOUT",
        )
        .await?;
        return Ok(true);
    };
    if !runtime
        .db()
        .collection_contract_arc(&table)
        .is_some_and(|c| {
            !c.pg_publications.is_empty()
                && fields
                    .iter()
                    .all(|n| c.declared_columns.iter().any(|col| &col.name == n))
        })
    {
        send_error(
            stream,
            "42501",
            "table or column is outside the publication",
        )
        .await?;
        return Ok(true);
    }
    let quote = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let select = format!(
        "SELECT {} FROM {}",
        fields
            .iter()
            .map(|n| quote(n))
            .collect::<Vec<_>>()
            .join(","),
        quote(&table)
    );
    let result = super::super::server::run_runtime_blocking(|| {
        super::super::server::execute_with_pg_auth_context(auth, || {
            runtime
                .execute_query(&select)
                .and_then(|r| runtime.own_query_result(r))
        })
    });
    let result = match result {
        Ok(r) => r,
        Err(e) => {
            send_error(stream, "55000", &e.to_string()).await?;
            return Ok(true);
        }
    };
    write_frame(
        stream,
        &BackendMessage::CopyOut(
            fields
                .len()
                .try_into()
                .map_err(|_| PgWireError::Protocol("too many COPY columns".into()))?,
        ),
    )
    .await?;
    for row in &result.result.records {
        let mut line = Vec::new();
        for (i, field) in fields.iter().enumerate() {
            if i > 0 {
                line.push(b'\t');
            }
            match row
                .get(field)
                .and_then(super::super::value_to_pg_wire_bytes)
            {
                None => line.extend(b"\\N"),
                Some(bytes) => {
                    for byte in bytes {
                        match byte {
                            b'\n' => line.extend(b"\\n"),
                            b'\r' => line.extend(b"\\r"),
                            b'\t' => line.extend(b"\\t"),
                            b'\\' => line.extend(b"\\\\"),
                            other => line.push(other),
                        }
                    }
                }
            }
        }
        line.push(b'\n');
        write_frame(stream, &BackendMessage::CopyData(line)).await?;
    }
    write_frame(stream, &BackendMessage::CopyDone).await?;
    write_frame(
        stream,
        &BackendMessage::CommandComplete(format!("COPY {}", result.result.records.len())),
    )
    .await?;
    Ok(true)
}
