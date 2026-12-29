use std::fs;
use std::path::PathBuf;

fn llms_txt_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("docs/legacy")
        .join("llms.txt")
}

fn generate_llms_txt() -> String {
    let mut out = String::new();
    out.push_str("# RedDB — LLM Reference (llms.txt)\n\n");
    out.push_str(
        "> RedDB is a multi-model database organized around 8 core collection models \
(table [standard/ledger], document, kv [standard/config/vault], graph [standard/tree], \
vector, time_series [standard/metrics], queue, and stream), composable contract traits \
(universal TTL, append-only, hypertable/columnar, events, AI policies, VCS), Tier B \
statistical SQL analytics, and auxiliary engine services (`red.sketches`, L1/L2 BlobCache). \
RedWire (`red://` / `reds://`) is the principal transport.\n\n",
    );
    out.push_str(
        "This file is generated from the engine's own authorities — do not edit by \
hand. See `AGENTS.md` for the human/agent overview. Each section below is \
emitted from source so it cannot drift from the engine.\n\n",
    );
    out.push_str(
        "New to RedDB? Every data model has a runnable, five-minute quickstart under \
`docs/legacy/getting-started/` — one per model (relational, document, key-value, \
graph, vector, time-series, queue, spatial, VCS/time-travel, and ASK/RAG), \
indexed at `docs/legacy/getting-started/quickstarts.md`. Each quickstart's RQL is \
executed by the docs CI lane, so its examples stay runnable.\n\n",
    );
    out.push_str(&reddb_rql::knowledge::rql_llms_section());
    out.push_str("\n\n");
    out.push_str(&reddb_types::knowledge::type_llms_section());
    out.push_str("\n\n");
    out.push_str(&reddb_wire::knowledge::connection_llms_section());
    out.push('\n');
    out
}

fn extract_section<'a>(contents: &'a str, begin: &str, end: &str) -> &'a str {
    let start = contents
        .find(begin)
        .unwrap_or_else(|| panic!("docs/legacy/llms.txt is missing the {begin:?} marker"));
    let stop = contents
        .find(end)
        .unwrap_or_else(|| panic!("docs/legacy/llms.txt is missing the {end:?} marker"));
    contents[start..stop + end.len()].trim()
}

#[test]
fn llms_txt_is_in_sync() {
    let path = llms_txt_path();
    let generated = generate_llms_txt();

    if std::env::var_os("REGENERATE_LLMS").is_some() {
        fs::write(&path, &generated).expect("write docs/legacy/llms.txt");
        return;
    }

    let on_disk = fs::read_to_string(&path).unwrap_or_else(|err| {
        panic!(
            "could not read {}: {err}. Run `REGENERATE_LLMS=1 cargo test --test \
llms_txt_generated llms_txt_is_in_sync` to generate it.",
            path.display()
        )
    });

    assert_eq!(
        on_disk, generated,
        "docs/legacy/llms.txt is out of sync with the generator. Run \
`REGENERATE_LLMS=1 cargo test --test llms_txt_generated llms_txt_is_in_sync` to \
regenerate it."
    );
}

#[test]
fn rql_section_matches_mcp_resource() {
    let path = llms_txt_path();
    let on_disk = fs::read_to_string(&path).expect("read docs/legacy/llms.txt");
    let section = extract_section(
        &on_disk,
        reddb_rql::knowledge::LLMS_BEGIN_MARKER,
        reddb_rql::knowledge::LLMS_END_MARKER,
    );
    assert_eq!(section, reddb_rql::knowledge::rql_llms_section());
    assert!(section.contains(&reddb_rql::knowledge::rql_reference_markdown()));
}

#[test]
fn types_section_matches_mcp_resource() {
    let path = llms_txt_path();
    let on_disk = fs::read_to_string(&path).expect("read docs/legacy/llms.txt");
    let section = extract_section(
        &on_disk,
        reddb_types::knowledge::LLMS_BEGIN_MARKER,
        reddb_types::knowledge::LLMS_END_MARKER,
    );
    assert_eq!(section, reddb_types::knowledge::type_llms_section());
    assert!(section.contains(&reddb_types::knowledge::type_reference_markdown()));
}

#[test]
fn connection_section_matches_mcp_resource() {
    let path = llms_txt_path();
    let on_disk = fs::read_to_string(&path).expect("read docs/legacy/llms.txt");
    let section = extract_section(
        &on_disk,
        reddb_wire::knowledge::LLMS_BEGIN_MARKER,
        reddb_wire::knowledge::LLMS_END_MARKER,
    );
    assert_eq!(section, reddb_wire::knowledge::connection_llms_section());
    let reference = reddb_wire::knowledge::connection_reference_markdown();
    assert!(section.contains(reference.trim_end()));
}
