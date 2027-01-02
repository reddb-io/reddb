use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::RedDBRuntime;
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
    let markdown =
        fs::read_to_string(&path).unwrap_or_else(|err| panic!("{} {err}", path.display()));
    let fences = sql_fences(&markdown);
    assert!(!fences.is_empty());
    let needs_connection = markdown.contains("CHECKPOINT") || markdown.contains("AS OF");
    if needs_connection {
        set_current_connection_id(1);
    }
    let rt = RedDBRuntime::in_memory().unwrap_or_else(|err| panic!("{file} {err}"));
    let mut executed = 0usize;
    let mut produced_row = false;
    for fence in &fences {
        if is_skipped(fence) {
            continue;
        }
        for stmt in statements(fence) {
            let result = rt
                .execute_query(&stmt)
                .unwrap_or_else(|err| panic!("{file} {stmt} {err:?}"));
            executed += 1;
            if !result.result.records.is_empty() {
                produced_row = true;
            }
        }
    }
    if needs_connection {
        clear_current_connection_id();
    }
    assert!(executed >= 3);
    assert!(produced_row);
}

#[test]
fn every_model_has_a_runnable_quickstart() {
    for file in QUICKSTARTS {
        run_quickstart(file);
    }
}

#[test]
fn every_quickstart_is_linked_from_the_index() {
    let index = fs::read_to_string(getting_started_dir().join("quickstarts.md")).unwrap();
    for file in QUICKSTARTS {
        assert!(index.contains(&format!("]({file})")), "{file}");
    }
}

fn guide_sql_block(rel_path: &str, section_id: &str) -> Vec<String> {
    let guide = fs::read_to_string(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(rel_path))
        .unwrap_or_else(|err| panic!("{rel_path}: {err}"));
    let (_, section) = guide
        .split_once(&format!(r#"id="{section_id}""#))
        .unwrap_or_else(|| panic!("{rel_path}: missing #{section_id}"));
    let (_, block) = section
        .split_once(r#"<code class="language-sql">"#)
        .unwrap_or_else(|| panic!("{rel_path}#{section_id}: missing SQL block"));
    let (sql, _) = block.split_once("</code>").unwrap();
    statements(sql)
}

#[test]
fn partial_index_guide_returns_only_the_active_member() {
    let rt = RedDBRuntime::in_memory().unwrap();
    let queries = guide_sql_block("docs/pages/collections/tables.html", "partial-index");
    let (select, setup) = queries.split_last().unwrap();
    for stmt in setup {
        rt.execute_query(stmt).unwrap();
    }
    let rows = rt.execute_query(select).unwrap().result.records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("id"), Some(&reddb_types::Value::Integer(2)));
}

#[test]
fn full_text_search_guide_returns_matching_note() {
    let rt = RedDBRuntime::in_memory().unwrap();
    let queries = guide_sql_block("docs/pages/collections/tables.html", "full-text-search");
    let (search, setup) = queries.split_last().unwrap();
    for stmt in setup {
        rt.execute_query(stmt).unwrap();
    }
    let rows = rt.execute_query(search).unwrap().result.records;
    assert_eq!(rows.len(), 1);
    assert!(matches!(
        rows[0].get("entity_id"),
        Some(reddb_types::Value::UnsignedInteger(_))
    ));
    assert!(matches!(
        rows[0].get("score"),
        Some(reddb_types::Value::Float(score)) if *score > 0.0
    ));
}

#[test]
fn read_only_transaction_guide_reads_and_commits() {
    struct ConnectionGuard;
    impl Drop for ConnectionGuard {
        fn drop(&mut self) {
            clear_current_connection_id();
        }
    }
    set_current_connection_id(42);
    let _guard = ConnectionGuard;
    let rt = RedDBRuntime::in_memory().unwrap();
    let queries = guide_sql_block("docs/pages/transactions.html", "read-only");
    let mut selected_remaining = None;
    for stmt in &queries {
        let res = rt
            .execute_query(stmt)
            .unwrap_or_else(|err| panic!("{stmt}: {err:?}"));
        if stmt.starts_with("SELECT") {
            assert_eq!(res.result.records.len(), 1);
            selected_remaining = res.result.records[0].get("remaining").cloned();
        }
    }
    assert_eq!(selected_remaining, Some(reddb_types::Value::Integer(12)));
}

#[test]
fn follower_read_guide_as_of_system_time_queries_execute() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.execute_query("CREATE TABLE geo_orders (id INT PRIMARY KEY, region TEXT, amount INT)")
        .unwrap();
    rt.execute_query("INSERT INTO geo_orders (id, region, amount) VALUES (1, 'us-east', 250)")
        .unwrap();
    let queries = guide_sql_block("docs/pages/deploy-cluster.html", "follower-reads");
    assert_eq!(queries.len(), 2);
    for stmt in &queries {
        assert!(stmt.contains("AS OF SYSTEM TIME"));
        let res = rt
            .execute_query(stmt)
            .unwrap_or_else(|err| panic!("{stmt}: {err:?}"));
        assert_eq!(res.result.columns, vec!["id", "region", "amount"]);
    }
}

#[test]
fn geo_placement_guide_ddl_executes() {
    let rt = RedDBRuntime::in_memory().unwrap();
    let queries = guide_sql_block("docs/pages/deploy-cluster.html", "placement-options");
    assert_eq!(queries.len(), 2);
    for stmt in &queries {
        rt.execute_query(stmt)
            .unwrap_or_else(|err| panic!("{stmt}: {err:?}"));
    }
}

#[test]
fn distributed_join_guide_query_executes() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.execute_query("CREATE TABLE customers (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    rt.execute_query("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, amount INT)")
        .unwrap();
    rt.execute_query("INSERT INTO customers (id, name) VALUES (1, 'Alice'), (2, 'Bob')")
        .unwrap();
    rt.execute_query(
        "INSERT INTO orders (id, customer_id, amount) VALUES (10, 1, 150), (11, 1, 200), (12, 2, 90)",
    )
    .unwrap();
    let queries = guide_sql_block("docs/pages/deploy-cluster.html", "distributed-joins");
    assert_eq!(queries.len(), 1);
    let rows = rt
        .execute_query(&queries[0])
        .unwrap_or_else(|err| panic!("{}: {err:?}", queries[0]))
        .result
        .records;
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0].get("c.name").or_else(|| rows[0].get("name")),
        Some(&reddb_types::Value::Text("Alice".into()))
    );
    assert_eq!(
        rows[0].get("total"),
        Some(&reddb_types::Value::Integer(350))
    );
}

#[test]
fn distributed_explain_guide_query_executes() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.execute_query("CREATE TABLE customers (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    rt.execute_query("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, amount INT)")
        .unwrap();
    rt.execute_query("CREATE TABLE order_items (id INT PRIMARY KEY, order_id INT, sku TEXT)")
        .unwrap();
    let queries = guide_sql_block("docs/pages/deploy-cluster.html", "distributed-explain");
    assert_eq!(queries.len(), 1);
    assert!(queries[0].starts_with("EXPLAIN "));
    let res = rt
        .execute_query(&queries[0])
        .unwrap_or_else(|err| panic!("{}: {err:?}", queries[0]));
    assert!(!res.result.records.is_empty());
}
