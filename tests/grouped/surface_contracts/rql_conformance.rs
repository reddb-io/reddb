use std::path::{Path, PathBuf};

use reddb_rql::{render_cell, CellType};
use reddb_server::RedDBError;
use reddb_types::Value;
use sqllogictest::{DBOutput, DefaultColumnType, Runner, DB};

use super::support::PersistentRuntime;

struct EngineDb {
    runtime: PersistentRuntime,
}

impl EngineDb {
    fn connect() -> Result<Self, RedDBError> {
        Ok(Self {
            runtime: super::support::persistent_test_runtime("surface-rql-conformance"),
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

        let columns = &result.result.columns;
        let types = columns
            .iter()
            .map(|_| DefaultColumnType::Any)
            .collect::<Vec<_>>();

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
            .collect::<Vec<_>>();

        Ok(DBOutput::Rows { types, rows })
    }

    fn engine_name(&self) -> &str {
        "reddb-server"
    }
}

fn corpus_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("crates/reddb-rql/tests/corpus")
}

pub(super) fn slt_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read corpus dir {}: {e}", dir.display()))
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("slt"))
        .collect();
    files.sort();
    files
}

#[test]
fn conformance_corpus_is_green_against_server_engine() {
    let dir = corpus_dir();
    let files = slt_files(&dir);
    assert!(
        !files.is_empty(),
        "no .slt corpus files found under {}",
        dir.display()
    );

    for file in files {
        let mut runner = Runner::new(|| async { EngineDb::connect() });
        if let Err(err) = runner.run_file(&file) {
            panic!(
                "conformance corpus {} failed:\n{}",
                file.display(),
                err.display(true)
            );
        }
    }
}
