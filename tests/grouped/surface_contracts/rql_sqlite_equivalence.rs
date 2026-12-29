use std::path::{Path, PathBuf};

use reddb_rql::{render_cell, CellType};
use reddb_types::Value;
use rusqlite::types::ValueRef;
use rusqlite::Connection as SqliteConnection;
use sqllogictest::{parse_file, Condition, DefaultColumnType, Record, SortMode};

use super::support::{persistent_test_runtime, PersistentRuntime};

const REDDB_LABEL: &str = "reddb-server";

fn skipped_for(conditions: &[Condition], engine: &str) -> bool {
    conditions.iter().any(|cond| match cond {
        Condition::SkipIf { label } => label == engine,
        Condition::OnlyIf { label } => label != engine,
    })
}

fn natural_type(value: &Value) -> CellType {
    match value {
        Value::Integer(_)
        | Value::UnsignedInteger(_)
        | Value::Boolean(_)
        | Value::Timestamp(_)
        | Value::TimestampMs(_)
        | Value::Duration(_)
        | Value::Date(_)
        | Value::Time(_) => CellType::Integer,
        Value::Float(_) => CellType::Real,
        _ => CellType::Text,
    }
}

fn render_sqlite_cell(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_string(),
        ValueRef::Integer(i) => i.to_string(),
        ValueRef::Real(f) => format!("{f:.3}"),
        ValueRef::Text(bytes) | ValueRef::Blob(bytes) => render_text_bytes(bytes),
    }
}

fn render_text_bytes(bytes: &[u8]) -> String {
    let raw = String::from_utf8_lossy(bytes);
    if raw.is_empty() {
        return "(empty)".to_string();
    }
    raw.chars()
        .map(|c| {
            if ('\u{20}'..='\u{7e}').contains(&c) {
                c
            } else {
                '@'
            }
        })
        .collect()
}

fn apply_sort(mut rows: Vec<Vec<String>>, mode: Option<SortMode>) -> Vec<Vec<String>> {
    match mode.unwrap_or(SortMode::NoSort) {
        SortMode::NoSort => {}
        SortMode::RowSort => rows.sort_unstable(),
        SortMode::ValueSort => {
            rows = rows
                .iter()
                .flat_map(|row| row.iter())
                .map(|s| vec![s.clone()])
                .collect();
            rows.sort_unstable();
        }
    }
    rows
}

fn sqlite_rows(conn: &SqliteConnection, sql: &str) -> rusqlite::Result<Vec<Vec<String>>> {
    let mut stmt = conn.prepare(sql)?;
    let column_count = stmt.column_count();
    let mut out = Vec::new();
    let mut query_rows = stmt.query([])?;
    while let Some(row) = query_rows.next()? {
        let mut cells = Vec::with_capacity(column_count);
        for idx in 0..column_count {
            cells.push(render_sqlite_cell(row.get_ref(idx)?));
        }
        out.push(cells);
    }
    Ok(out)
}

fn reddb_rows(runtime: &PersistentRuntime, sql: &str) -> Result<Option<Vec<Vec<String>>>, String> {
    let result = runtime
        .execute_query(sql)
        .map_err(|err| format!("reddb execute_query failed: {err:?}"))?;
    if result.statement_type != "select" {
        return Ok(None);
    }
    let columns = &result.result.columns;
    let rows = result
        .result
        .records
        .iter()
        .map(|record| {
            columns
                .iter()
                .map(|col| match record.get(col) {
                    Some(value) => render_cell(value, natural_type(value)),
                    None => render_cell(&Value::Null, CellType::Text),
                })
                .collect::<Vec<String>>()
        })
        .collect();
    Ok(Some(rows))
}

fn corpus_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("crates/reddb-rql/tests/corpus")
}

fn slt_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read corpus dir {}: {e}", dir.display()))
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("slt"))
        .collect();
    files.sort();
    files
}

struct Excluded {
    file: String,
    sql: String,
}

#[test]
fn standard_sql_corpus_matches_sqlite_oracle() {
    let dir = corpus_dir();
    let files = slt_files(&dir);
    assert!(
        !files.is_empty(),
        "no .slt corpus files found under {}",
        dir.display()
    );

    let mut compared = 0_usize;
    let mut excluded: Vec<Excluded> = Vec::new();

    for file in &files {
        let records: Vec<Record<DefaultColumnType>> = parse_file(file)
            .unwrap_or_else(|e| panic!("parse corpus {} failed: {e}", file.display()));

        let runtime = persistent_test_runtime("surface-rql-sqlite-equivalence");
        let sqlite = SqliteConnection::open_in_memory()
            .expect("open in-memory SQLite oracle for differential conformance");

        let display = file
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("<corpus>")
            .to_string();

        for record in records {
            match record {
                Record::Statement {
                    sql, conditions, ..
                } => {
                    if !skipped_for(&conditions, REDDB_LABEL) {
                        runtime.execute_query(&sql).unwrap_or_else(|err| {
                            panic!("{display}: reddb setup failed for `{sql}`: {err:?}")
                        });
                    }
                    if !skipped_for(&conditions, "SQLite") {
                        sqlite.execute_batch(&sql).unwrap_or_else(|err| {
                            panic!("{display}: sqlite setup failed for `{sql}`: {err}")
                        });
                    }
                }
                Record::Query {
                    sql,
                    conditions,
                    expected,
                    ..
                } => {
                    if skipped_for(&conditions, REDDB_LABEL) {
                        excluded.push(Excluded {
                            file: display.clone(),
                            sql: sql.clone(),
                        });
                        continue;
                    }

                    let sort_mode = match &expected {
                        sqllogictest::QueryExpect::Results { sort_mode, .. } => *sort_mode,
                        sqllogictest::QueryExpect::Error(_) => None,
                    };

                    let reddb = match reddb_rows(&runtime, &sql) {
                        Ok(Some(rows)) => apply_sort(rows, sort_mode),
                        Ok(None) => panic!("{display}: `{sql}` is not a SELECT on reddb"),
                        Err(err) => panic!("{display}: `{sql}` -> {err}"),
                    };

                    let oracle = sqlite_rows(&sqlite, &sql).unwrap_or_else(|err| {
                        panic!("{display}: sqlite query failed for `{sql}`: {err}")
                    });
                    let oracle = apply_sort(oracle, sort_mode);

                    assert!(
                        reddb == oracle,
                        "differential conformance divergence in {display}\n  query: {sql}\n  \
                         reddb : {reddb:?}\n  sqlite: {oracle:?}\n\
                         If this is an intended RQL-vs-standard-SQL decision, pin it in the \
                         corpus with `skipif reddb-server` and a reason (see PRD #1098 / #1100); \
                         otherwise it is a real regression."
                    );
                    compared += 1;
                }
                _ => {}
            }
        }
    }

    assert!(
        compared > 0,
        "differential harness compared no queries; the corpus produced no runnable SELECTs"
    );

    eprintln!(
        "RQL-vs-SQLite differential conformance: {compared} queries matched the SQLite oracle; \
         {} pinned divergence(s) excluded:",
        excluded.len()
    );
    for ex in &excluded {
        eprintln!("  - [{}] {}", ex.file, ex.sql);
    }
}
