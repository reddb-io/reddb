use reddb_server::{RedDBOptions, RedDBRuntime};

#[test]
fn issue_704_rebuild_preserves_value_above_overflow_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("rebuild_spill.rdb");

    let pattern: Vec<u8> = (0..256).map(|i| i as u8).collect();
    let mut payload: Vec<u8> = Vec::with_capacity(8 * 1024);
    while payload.len() < 8 * 1024 {
        payload.extend_from_slice(&pattern);
    }
    let hex_value: String = payload.iter().map(|b| format!("{b:02x}")).collect();
    assert!(
        hex_value.len() > 1024,
        "payload must exceed the inline overflow threshold to exercise spill"
    );

    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
            .expect("runtime boots persistent");
        rt.execute_query("CREATE TABLE big_rows (tag TEXT, blob TEXT)")
            .expect("create big_rows table");
        rt.execute_query(&format!(
            "INSERT INTO big_rows (tag, blob) VALUES ('legacy', '{hex_value}')"
        ))
        .expect("insert oversized row");

        rt.checkpoint().expect("checkpoint succeeds");
        drop(rt);
    }

    let rt2 = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
        .expect("runtime reopens persistent");

    let result = rt2
        .execute_query("SELECT tag, blob FROM big_rows WHERE tag = 'legacy'")
        .expect("select after reopen");

    assert_eq!(
        result.result.records.len(),
        1,
        "oversized row must survive rebuild instead of being dropped"
    );
    let row = &result.result.records[0];
    let blob_value = row.get("blob").expect("blob cell present in returned row");
    let blob_str = blob_value.to_string();
    let trimmed = blob_str
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .unwrap_or(blob_str.as_str());
    assert_eq!(
        trimmed, hex_value,
        "rebuilt blob must round-trip byte-identical through the spill ladder"
    );
}
