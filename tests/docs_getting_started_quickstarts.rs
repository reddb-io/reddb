use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime};
use std::fs;
use std::path::PathBuf;

const QUICKSTARTS: &[&str] = &[
    "quickstart-relational.md",
    "quickstart-document.md",
    "quickstart-key-value.md",
    "quickstart-graph.md",
    "quickstart-vector.md",
    "quickstart-timeseries.md",
    "quickstart-queue.md",
    "quickstart-spatial.md",
    "quickstart-vcs.md",
    "quickstart-ask-rag.md",
];

const SKIP_MARKER: &str = "-- doctest:skip";

fn getting_started_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("docs/legacy")
        .join("getting-started")
}

fn sql_fences(markdown: &str) -> Vec<String> {
    let mut fences = Vec::new();
    let mut in_fence = false;
    let mut current = String::new();
    for line in markdown.lines() {
        let trimmed = line.trim_start();
        if !in_fence {
            if trimmed == "```sql" {
                in_fence = true;
                current.clear();
            }
            continue;
        }
        if trimmed.starts_with("```") {
            fences.push(std::mem::take(&mut current));
            in_fence = false;
            continue;
        }
        current.push_str(line);
        current.push('\n');
    }
    fences
}

fn statements(fence: &str) -> Vec<String> {
    let without_comments: String = fence
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    without_comments
        .split(';')
        .map(|stmt| stmt.trim().to_string())
        .filter(|stmt| !stmt.is_empty())
        .collect()
}

fn is_skipped(fence: &str) -> bool {
    fence
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .is_some_and(|line| line.starts_with(SKIP_MARKER))
}

fn run_quickstart(file: &str) {
    let path = getting_started_dir().join(file);
    let markdown = fs::read_to_string(&path)
        .unwrap_or_else(|err| panic!("missing quickstart {}: {err}", path.display()));

    let fences = sql_fences(&markdown);
    assert!(
        !fences.is_empty(),
        "{file}: no ```sql fences found — a quickstart must be executable"
    );

    let needs_connection = markdown.contains("CHECKPOINT") || markdown.contains("AS OF");
    if needs_connection {
        set_current_connection_id(1);
    }

    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory())
        .unwrap_or_else(|err| panic!("{file}: could not open in-memory RedDB: {err}"));

    let mut executed = 0usize;
    let mut produced_row = false;
    for fence in &fences {
        if is_skipped(fence) {
            continue;
        }
        for stmt in statements(fence) {
            let result = rt.execute_query(&stmt).unwrap_or_else(|err| {
                panic!("{file}: quickstart statement failed:\n  {stmt}\n-> {err:?}")
            });
            executed += 1;
            if !result.result.records.is_empty() {
                produced_row = true;
            }
        }
    }

    if needs_connection {
        clear_current_connection_id();
    }

    assert!(
        executed >= 3,
        "{file}: only {executed} runnable statements — a quickstart should create, \
         write, and read"
    );
    assert!(
        produced_row,
        "{file}: no statement returned a row — the quickstart never reaches its \
         'first meaningful result'"
    );
}

#[test]
fn every_model_has_a_runnable_quickstart() {
    for file in QUICKSTARTS {
        run_quickstart(file);
    }
}

#[test]
fn every_quickstart_is_reachable_from_the_sidebar() {
    let sidebar = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("docs/legacy")
        .join("_sidebar.md");
    let contents = fs::read_to_string(&sidebar).expect("read docs/legacy/_sidebar.md");
    for file in QUICKSTARTS {
        let link = format!("/getting-started/{file}");
        assert!(
            contents.contains(&link),
            "docs/legacy/_sidebar.md is missing a link to {link} — the quickstart is not \
             reachable in <=2 clicks"
        );
    }
}
