use std::path::{Path, PathBuf};

use reddb_rql::{render_cell, CellType};
use reddb_server::RedDBError;
use reddb_types::Value;
use sqllogictest::{DBOutput, DefaultColumnType, Runner, DB};

pub(super) const KEEP: &[&str] = &[
    "op",
    "key",
    "label",
    "name",
    "content",
    "depth",
    "path_found",
    "hop_count",
    "total_weight",
    "nodes_visited",
    "negative_cycle_detected",
    "json_name",
    "json_visits",
    "json_column_name",
    "json_column_visits",
    "json_computed_name",
    "actual_rows",
];

use super::support::PersistentRuntime;

struct EngineDb {
    runtime: PersistentRuntime,
}

impl EngineDb {
    fn connect() -> Result<Self, RedDBError> {
        Ok(Self {
            runtime: super::support::persistent_test_runtime("surface-rql-reddb-conformance"),
        })
    }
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

impl DB for EngineDb {
    type Error = RedDBError;
    type ColumnType = DefaultColumnType;

    fn run(&mut self, sql: &str) -> Result<DBOutput<DefaultColumnType>, RedDBError> {
        let result = self.runtime.execute_query(sql)?;

        if result.statement_type != "select" {
            return Ok(DBOutput::StatementComplete(result.affected_rows));
        }

        let present: Vec<&str> = KEEP
            .iter()
            .copied()
            .filter(|k| result.result.columns.iter().any(|c| c == k))
            .collect();

        if present.is_empty() {
            return Ok(DBOutput::StatementComplete(
                result.result.records.len() as u64
            ));
        }

        let types = present
            .iter()
            .map(|_| DefaultColumnType::Any)
            .collect::<Vec<_>>();

        let rows = result
            .result
            .records
            .iter()
            .map(|record| {
                present
                    .iter()
                    .map(|col| match record.get(col) {
                        Some(value) => render_cell(value, natural_type(value)),
                        None => render_cell(&Value::Null, CellType::Text),
                    })
                    .collect::<Vec<String>>()
            })
            .collect::<Vec<_>>();

        Ok(DBOutput::Rows { types, rows })
    }

    fn engine_name(&self) -> &str {
        "reddb-server"
    }
}

fn corpus_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("crates/reddb-rql/tests/reddb_corpus")
}

fn slt_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read reddb corpus dir {}: {e}", dir.display()))
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("slt"))
        .collect();
    files.sort();
    files
}

#[test]
fn reddb_only_conformance_is_green_against_server_engine() {
    let dir = corpus_dir();
    let files = slt_files(&dir);
    assert!(
        !files.is_empty(),
        "no .slt goldens found under {}",
        dir.display()
    );

    for file in files {
        let mut runner = Runner::new(|| async { EngineDb::connect() });
        if let Err(err) = runner.run_file(&file) {
            panic!(
                "reddb-only conformance {} failed:\n{}",
                file.display(),
                err.display(true)
            );
        }
    }
}
