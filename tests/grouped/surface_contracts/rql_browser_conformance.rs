//! Opt-in parity gate for the public browser SDK, using the native SQLLogicTest corpus.
use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex};

use reddb_engine::query::runtime::field_resolution::runtime_json_value_to_runtime_value;
use reddb_rql::{render_cell, CellType};
use reddb_server::runtime::query_request::ParamValue;
use reddb_types::json::{self, Value as Json};
use sqllogictest::{
    parse_file, ColumnType, DBOutput, DefaultColumnType, QueryExpect, Record, Runner, DB,
};

type Columns = Arc<Mutex<Vec<DefaultColumnType>>>;

struct BrowserDb {
    child: Child,
    output: BufReader<ChildStdout>,
    columns: Columns,
    semantic: bool,
}

impl BrowserDb {
    fn open(columns: Columns, semantic: bool) -> io::Result<Self> {
        let mut child = Command::new("node")
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .arg("packages/browser/test/sqllogictest-driver.mjs")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let output = BufReader::new(child.stdout.take().expect("piped browser output"));
        Ok(Self {
            child,
            output,
            columns,
            semantic,
        })
    }
}

impl Drop for BrowserDb {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
        let _ = self.child.wait();
    }
}

fn render(value: &Json, column: &DefaultColumnType) -> io::Result<String> {
    let exact = matches!(value, Json::Object(fields) if fields.len() == 1
        && ["$int", "$uint", "$decimal"].iter().any(|key| fields.contains_key(*key)));
    let value = if exact {
        ParamValue::decode_json(value)
            .map_err(io::Error::other)?
            .into()
    } else {
        runtime_json_value_to_runtime_value(value)
            .ok_or_else(|| io::Error::other("invalid result cell"))?
    };
    let ty = CellType::from_char(column.to_char())
        .ok_or_else(|| io::Error::other("unknown SQLLogicTest column type"))?;
    Ok(render_cell(&value, ty))
}

impl DB for BrowserDb {
    type Error = io::Error;
    type ColumnType = DefaultColumnType;

    fn run(&mut self, sql: &str) -> io::Result<DBOutput<Self::ColumnType>> {
        let input = self.child.stdin.as_mut().expect("piped browser input");
        serde_json::to_writer(&mut *input, sql)?;
        input.write_all(b"\n")?;
        input.flush()?;
        let mut line = String::new();
        self.output.read_line(&mut line)?;
        let reply: Json = json::from_str(&line).map_err(io::Error::other)?;
        if let Some(message) = reply["error"].as_str() {
            return Err(io::Error::other(message.to_owned()));
        }
        let names: Vec<String> =
            json::from_value(reply["columns"].clone()).map_err(io::Error::other)?;
        let rows: Vec<Vec<Json>> =
            json::from_value(reply["rows"].clone()).map_err(io::Error::other)?;
        let types = self.columns.lock().expect("column types").clone();
        if types.is_empty() && names == ["affectedRows"] {
            let count = rows
                .first()
                .and_then(|r| r.first())
                .and_then(Json::as_u64)
                .ok_or_else(|| io::Error::other("invalid affectedRows result"))?;
            return Ok(DBOutput::StatementComplete(count));
        }
        let indices: Vec<_> = if self.semantic {
            super::rql_reddb_conformance::KEEP
                .iter()
                .filter_map(|key| names.iter().position(|name| name == key))
                .collect()
        } else {
            (0..names.len()).collect()
        };
        if self.semantic && indices.is_empty() {
            return Ok(DBOutput::StatementComplete(rows.len() as u64));
        }
        if indices.len() != types.len() {
            return Err(io::Error::other(format!(
                "unexpected result columns {names:?}"
            )));
        }
        let rows = rows
            .iter()
            .map(|row| {
                if row.len() != names.len() {
                    return Err(io::Error::other("result row width differs from columns"));
                }
                indices
                    .iter()
                    .zip(&types)
                    .map(|(&index, ty)| render(&row[index], ty))
                    .collect()
            })
            .collect::<io::Result<_>>()?;
        Ok(DBOutput::Rows { types, rows })
    }

    fn engine_name(&self) -> &str {
        "reddb-browser"
    }
}

#[test]
#[ignore = "requires built browser SDK, Playwright and browser binaries"]
fn public_browser_sdk_matches_embedded_corpora() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("crates/reddb-rql/tests");
    let mut failures = Vec::new();
    for directory in ["corpus", "reddb_corpus"] {
        let files = super::rql_conformance::slt_files(&root.join(directory));
        assert!(!files.is_empty(), "empty fixture directory {directory}");
        for file in files {
            let types = Columns::default();
            let mut runner = Runner::new(|| async {
                BrowserDb::open(types.clone(), directory == "reddb_corpus")
            });
            runner.add_label("reddb-server");
            for record in parse_file::<DefaultColumnType>(&file).expect("parse fixture") {
                if matches!(record, Record::Halt { .. }) {
                    break;
                }
                *types.lock().expect("column types") = match &record {
                    Record::Query {
                        expected: QueryExpect::Results { types, .. },
                        ..
                    } => types.clone(),
                    _ => Vec::new(),
                };
                if let Err(error) = runner.run(record) {
                    failures.push(error.display(false).to_string());
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} browser conformance failures\n{}",
        failures.len(),
        failures.join("\n")
    );
}
