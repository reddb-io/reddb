#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::path::Path;

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime opens")
}

fn matching_ids(runtime: &RedDBRuntime, predicate: &str) -> Vec<String> {
    runtime
        .exec(&format!(
            "SELECT id FROM probes WHERE {predicate} ORDER BY id"
        ))
        .result
        .records
        .iter()
        .map(|row| row.get("id").expect("id").plain_text())
        .collect()
}

fn assert_updated_row_is_queryable(runtime: &RedDBRuntime) {
    assert_eq!(matching_ids(runtime, "marker = 'set-later'"), ["omitted"]);

    let count = runtime.exec("SELECT COUNT(*) AS n FROM probes WHERE marker = 'set-later'");
    assert_eq!(
        count.result.records[0].get("n").expect("count").to_string(),
        "1"
    );
}

#[test]
fn omitted_nullable_field_and_later_update_survive_index_and_reopen() {
    let directory = tempfile::tempdir().expect("fixture directory");
    let path = directory.path().join("missing-field.rdb");

    {
        let runtime = open(&path);
        runtime.exec("CREATE TABLE probes (id TEXT, marker TEXT)");
        runtime.exec("CREATE INDEX probes_marker ON probes (marker) USING HASH");
        runtime.exec("INSERT INTO probes (id) VALUES ('omitted')");
        runtime.exec("INSERT INTO probes (id, marker) VALUES ('explicit-null', NULL)");

        let projected = runtime.exec("SELECT id, marker FROM probes ORDER BY id");
        assert_eq!(projected.result.records.len(), 2);
        assert!(projected
            .result
            .records
            .iter()
            .all(|row| row.get("marker") == Some(&Value::Null)));
        assert_eq!(
            matching_ids(&runtime, "marker IS NULL"),
            ["explicit-null", "omitted"]
        );

        let updated = runtime.exec("UPDATE probes SET marker = 'set-later' WHERE id = 'omitted'");
        assert_eq!(updated.affected_rows, 1);
        assert_updated_row_is_queryable(&runtime);
        runtime.checkpoint().expect("checkpoint updated row");
    }

    let reopened = open(&path);
    assert_eq!(matching_ids(&reopened, "marker IS NULL"), ["explicit-null"]);
    assert_updated_row_is_queryable(&reopened);
}
