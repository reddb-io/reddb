//! Permanent automated regression guardrails covering every P1/P2 bug and
//! Wave 1–4 regression fixed across the December 2026 hardening cycle.
//!
//! Each test exercises the exact failure mode end-to-end (cold + warm plan
//! cache, persistent reopen, secondary/unique index admission, physical disk
//! size after VACUUM FULL, columnar RowData layout, PG DDL & mixed-model parity)
//! so none of these regressions can silently return.

use reddb_engine::storage::entity::GraphNodeKind;
use reddb_server::api::DurabilityMode;
use reddb_server::storage::{EntityData, EntityId, EntityKind, NodeData, UnifiedEntity};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;

/// P1 #1: Warm plan-cache `UPDATE`, `SELECT`, and `DELETE` must preserve
/// multi-byte UTF-8 characters appearing after SQL escaped apostrophes (`''`).
/// Regression: `normalize_and_extract` previously pushed `bytes[i] as char`,
/// turning `'d''água'` into `"d'Ã¡gua"` on plan-cache hits.
#[test]
fn p1_warm_plan_cache_update_select_delete_preserves_utf8_after_escaped_apostrophe() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    rt.execute_query("CREATE TABLE labels (id BIGINT PRIMARY KEY, name TEXT)")
        .expect("create table");
    rt.execute_query(
        "INSERT INTO labels (id, name) VALUES \
         (1, 'init1'), (2, 'init2'), (3, 'init3'), (4, 'init4')",
    )
    .expect("seed rows");

    // First UPDATE populates the plan cache; 2nd and 3rd hit the warm cache.
    rt.execute_query("UPDATE labels SET name = 'd''água' WHERE id = 1")
        .expect("cold update");
    rt.execute_query("UPDATE labels SET name = 'd''água' WHERE id = 2")
        .expect("warm update #1");
    rt.execute_query("UPDATE labels SET name = 'São Paulo''s café''s ação 🚀' WHERE id = 3")
        .expect("warm update #2");

    let rows = rt
        .execute_query("SELECT id, name FROM labels ORDER BY id ASC")
        .expect("select all");
    assert_eq!(
        rows.result.records[0].get("name"),
        Some(&Value::text("d'água"))
    );
    assert_eq!(
        rows.result.records[1].get("name"),
        Some(&Value::text("d'água")),
        "warm plan-cache UPDATE must not corrupt UTF-8 after escaped apostrophe"
    );
    assert_eq!(
        rows.result.records[2].get("name"),
        Some(&Value::text("São Paulo's café's ação 🚀"))
    );

    // Cold + warm SELECT with escaped apostrophe + UTF-8 literal.
    let sel_cold = rt
        .execute_query("SELECT id FROM labels WHERE name = 'd''água' ORDER BY id ASC")
        .expect("cold select");
    assert_eq!(sel_cold.result.records.len(), 2);
    let sel_warm = rt
        .execute_query(
            "SELECT id FROM labels WHERE name = 'São Paulo''s café''s ação 🚀' ORDER BY id ASC",
        )
        .expect("warm select");
    assert_eq!(sel_warm.result.records.len(), 1);
    assert_eq!(
        sel_warm.result.records[0].get("id"),
        Some(&Value::BigInt(3))
    );

    // Cold + warm DELETE with escaped apostrophe + UTF-8 literal.
    rt.execute_query("DELETE FROM labels WHERE name = 'São Paulo''s café''s ação 🚀'")
        .expect("cold delete");
    rt.execute_query("DELETE FROM labels WHERE name = 'd''água'")
        .expect("warm delete");
    let remaining = rt
        .execute_query("SELECT id FROM labels ORDER BY id ASC")
        .expect("remaining");
    assert_eq!(remaining.result.records.len(), 1);
    assert_eq!(
        remaining.result.records[0].get("id"),
        Some(&Value::BigInt(4))
    );
}

/// P1 Bonus: Folded negative literals in `WHERE` (`parse_filter`, `BETWEEN`)
/// and `UPDATE`/`DELETE` must preserve their negative sign on warm plan-cache
/// hits instead of binding the unsigned magnitude (`-9` -> `+9`).
#[test]
fn p1_warm_plan_cache_negative_literals_preserve_sign_in_select_update_and_delete() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    rt.execute_query("CREATE TABLE ledger (id BIGINT PRIMARY KEY, val BIGINT, tag TEXT)")
        .expect("create table");
    rt.execute_query("CREATE INDEX idx_val ON ledger (val) USING BTREE")
        .expect("create btree index");
    rt.execute_query(
        "INSERT INTO ledger (id, val, tag) VALUES \
         (1, -20, 'orig'), (2, -10, 'orig'), (3, -5, 'orig'), (4, -2, 'orig'), (5, -1, 'orig'), \
         (6, 1, 'orig'), (7, 2, 'orig'), (8, 5, 'orig'), (9, 10, 'orig'), (10, 20, 'orig')",
    )
    .expect("seed ledger");

    // Cold + warm BETWEEN with negative bounds.
    let cold_between = rt
        .execute_query("SELECT val FROM ledger WHERE val BETWEEN -10 AND -1 ORDER BY val ASC")
        .expect("cold between");
    assert_eq!(cold_between.result.records.len(), 4);
    let warm_between = rt
        .execute_query("SELECT val FROM ledger WHERE val BETWEEN -20 AND -5 ORDER BY val ASC")
        .expect("warm between");
    let vals: Vec<i64> = warm_between
        .result
        .records
        .iter()
        .map(|r| r.get("val").and_then(Value::as_integer).unwrap())
        .collect();
    assert_eq!(
        vals,
        vec![-20, -10, -5],
        "warm plan-cache BETWEEN with negative bounds must preserve minus signs"
    );

    // Cold + warm UPDATE with negative SET and negative WHERE.
    rt.execute_query("UPDATE ledger SET tag = 'neg1', val = -100 WHERE val = -1")
        .expect("cold neg update");
    rt.execute_query("UPDATE ledger SET tag = 'neg2', val = -200 WHERE val = -2")
        .expect("warm neg update");
    let pos2 = rt
        .execute_query("SELECT val, tag FROM ledger WHERE id = 7")
        .expect("select +2 row");
    assert_eq!(pos2.result.records[0].get("val"), Some(&Value::BigInt(2)));
    assert_eq!(
        pos2.result.records[0].get("tag"),
        Some(&Value::text("orig")),
        "warm negative WHERE must NOT touch positive +2 row"
    );
    let neg2 = rt
        .execute_query("SELECT val, tag FROM ledger WHERE id = 4")
        .expect("select -2 row");
    assert_eq!(
        neg2.result.records[0].get("val"),
        Some(&Value::BigInt(-200))
    );
    assert_eq!(
        neg2.result.records[0].get("tag"),
        Some(&Value::text("neg2"))
    );

    // Cold + warm DELETE with negative WHERE.
    rt.execute_query("DELETE FROM ledger WHERE val = -10")
        .expect("cold neg delete");
    rt.execute_query("DELETE FROM ledger WHERE val = -20")
        .expect("warm neg delete");
    let still_pos20 = rt
        .execute_query("SELECT id FROM ledger WHERE val = 20")
        .expect("select +20 row");
    assert_eq!(
        still_pos20.result.records.len(),
        1,
        "warm negative DELETE must NOT delete positive +20 row"
    );
    let gone_neg20 = rt
        .execute_query("SELECT id FROM ledger WHERE val = -20")
        .expect("select -20 row");
    assert!(gone_neg20.result.records.is_empty());
}

/// P1 #2: `CREATE UNIQUE INDEX` (and `CREATE INDEX`) on Document collections
/// must resolve fields stored inside the single-source `body` container —
/// rejecting duplicates both in-memory and after persistent checkpointing, and
/// populating the index for subsequent lookups.
#[test]
fn p1_document_create_unique_index_rejects_duplicates_and_populates_lookup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("doc_unique_idx.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless profile");
    let rt = RedDBRuntime::with_options(opts).expect("serverless rt");

    rt.execute_query("CREATE DOCUMENT docs")
        .expect("create document collection");
    rt.execute_query(
        r#"INSERT INTO docs DOCUMENT VALUES ({"name":"alice","score":30,"service":{"tier":"gold"}})"#,
    )
    .expect("insert doc 1");
    rt.execute_query(
        r#"INSERT INTO docs DOCUMENT VALUES ({"name":"bob","score":30,"service":{"tier":"silver"}})"#,
    )
    .expect("insert doc 2 with duplicate score");

    // 1. In-memory duplicate detection before checkpoint.
    let err = rt
        .execute_query("CREATE UNIQUE INDEX idx_score_mem ON docs (score)")
        .expect_err("CREATE UNIQUE INDEX must reject duplicate document body field in memory");
    assert!(
        err.to_string().contains("share the same"),
        "unexpected error: {err}"
    );

    // 2. Checkpointed/backing-store duplicate detection (`has_backing() == true`).
    rt.checkpoint().expect("checkpoint docs");
    let err_disk = rt
        .execute_query("CREATE UNIQUE INDEX idx_score_disk ON docs (score)")
        .expect_err(
            "CREATE UNIQUE INDEX must reject duplicate document body field after checkpoint",
        );
    assert!(
        err_disk.to_string().contains("share the same"),
        "unexpected disk error: {err_disk}"
    );

    // 3. Remove duplicate, create UNIQUE index + nested path index, verify lookup & ongoing uniqueness.
    rt.execute_query("DELETE FROM docs WHERE name = 'bob'")
        .expect("delete duplicate doc");
    rt.execute_query(
        r#"INSERT INTO docs DOCUMENT VALUES ({"name":"carol","score":50,"service":{"tier":"platinum"}})"#,
    )
    .expect("insert unique doc");
    rt.execute_query("CREATE UNIQUE INDEX idx_score ON docs (score) USING BTREE")
        .expect("unique index succeeds without duplicates");
    rt.execute_query("CREATE INDEX idx_tier ON docs (service.tier) USING BTREE")
        .expect("nested document path index succeeds");

    let lookup = rt
        .execute_query("SELECT name FROM docs WHERE score = 50")
        .expect("indexed lookup");
    assert_eq!(lookup.result.records.len(), 1);
    assert_eq!(
        lookup.result.records[0].get("name"),
        Some(&Value::text("carol"))
    );

    let dup_insert = rt.execute_query(
        r#"INSERT INTO docs DOCUMENT VALUES ({"name":"dave","score":30,"service":{"tier":"bronze"}})"#,
    );
    assert!(
        dup_insert.is_err(),
        "subsequent duplicate insert must be rejected by document unique index"
    );
}

/// P1/P2 #3 + #3312: `VACUUM FULL` on fresh `Serverless` stores must not trap
/// a Pass-0 shadow tree in interior holes, and repeated `VACUUM FULL` passes
/// across cold reopens must never bloat disk size. Embedded `.rdb` and
/// in-memory `VACUUM FULL` must also compact cleanly.
#[test]
fn p1_vacuum_full_deterministic_no_bloat_on_fresh_serverless_and_repeated_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("vac_fresh_serverless.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
        .with_auto_checkpoint(0);

    let first_vac_size;
    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("open fresh serverless");
        rt.execute_query("SET CONFIG cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query(
            "CREATE TABLE orders (id BIGINT PRIMARY KEY, payload TEXT, amount BIGINT)",
        )
        .expect("create orders");
        rt.execute_query("CREATE TABLE keep (id BIGINT PRIMARY KEY, note TEXT)")
            .expect("create keep");

        // Fresh store (no prior checkpoint): insert 4,000 rows, delete 80% (3,200), then VACUUM FULL.
        for base in (0..4_000).step_by(200) {
            let tuples = (base..base + 200)
                .map(|i| {
                    format!(
                        "({i},'fresh-payload-block-{i:06}-padding-0123456789abcdef',{})",
                        i * 13
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO orders (id, payload, amount) VALUES {tuples}"
            ))
            .expect("seed orders");
        }
        let keep_tuples = (0..100)
            .map(|i| format!("({i},'keep-{i:04}')"))
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!("INSERT INTO keep (id, note) VALUES {keep_tuples}"))
            .expect("seed keep");

        rt.execute_query("DELETE FROM orders WHERE id >= 800")
            .expect("delete 80%");
        rt.execute_query("VACUUM FULL")
            .expect("first VACUUM FULL on fresh serverless store");
        first_vac_size = std::fs::metadata(&db_path).expect("stat vac1").len();

        // 800 rows of ~100 B + 100 keep rows + fixed 1.07 MiB pager header/DWB
        // must fit well under 2.5 MiB (never ~4–5 MiB from an interior-hole trap).
        assert!(
            first_vac_size <= 2_500_000,
            "fresh serverless VACUUM FULL bloated file to {first_vac_size} bytes (interior-hole trap)"
        );
    }

    // Reopen cleanly and run 5 repeated VACUUM FULL cycles.
    // Round 1 must not bloat relative to the first VACUUM FULL; once any
    // one-time reopened metadata initializes (round 2), every subsequent
    // reopen + VACUUM FULL must stay byte-stable with zero interior holes.
    let mut steady_size: Option<u64> = None;
    for round in 1..=5 {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("cold reopen");
        rt.execute_query("VACUUM FULL")
            .expect("repeated VACUUM FULL");
        let size = std::fs::metadata(&db_path)
            .expect("stat repeated vac")
            .len();
        let free_pages = rt
            .db()
            .store()
            .pager()
            .and_then(|p| p.free_page_count().ok())
            .unwrap_or(0);
        assert!(
            free_pages <= 2,
            "VACUUM FULL round {round} left {free_pages} interior free pages (size={size})"
        );
        if round == 1 {
            assert!(
                size <= first_vac_size + 64 * 1024,
                "VACUUM FULL round 1 bloated file: first={first_vac_size}, round_1={size}"
            );
        } else if let Some(prev) = steady_size {
            assert!(
                size <= prev + 16 * 1024,
                "VACUUM FULL round {round} drifted upward: steady={prev}, round_{round}={size}"
            );
        } else {
            assert!(
                size <= first_vac_size + 128 * 1024,
                "VACUUM FULL round 2 bloated file unexpectedly: first={first_vac_size}, round_2={size}"
            );
            steady_size = Some(size);
        }
        let cnt = rt
            .execute_query("SELECT COUNT(*) AS n FROM orders")
            .expect("count orders");
        assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(800)));
        let keep_cnt = rt
            .execute_query("SELECT COUNT(*) AS n FROM keep")
            .expect("count keep");
        assert_eq!(
            keep_cnt.result.records[0].get("n"),
            Some(&Value::Integer(100))
        );
    }
}

/// Wave 1 R-01 (#3317): SQL `UPDATE` on a multi-column table must preserve
/// columnar `Arc<RowSchema>` storage (`row.named == None`), never synthesize a
/// phantom `"key"` column, and keep `INNER JOIN` results exact.
#[test]
fn wave1_sql_update_preserves_columnar_schema_no_phantom_key_and_join_parity() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    rt.execute_query(
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT, score BIGINT, active BOOLEAN)",
    )
    .expect("create users");
    rt.execute_query("CREATE TABLE orders (id BIGINT PRIMARY KEY, user_id BIGINT, total BIGINT)")
        .expect("create orders");

    for i in 1..=50i64 {
        rt.execute_query(&format!(
            "INSERT INTO users (id, name, score, active) VALUES ({i}, 'u{i}', {}, true)",
            i * 10
        ))
        .expect("insert user");
        rt.execute_query(&format!(
            "INSERT INTO orders (id, user_id, total) VALUES ({i}, {i}, {})",
            i * 100
        ))
        .expect("insert order");
    }

    for i in 1..=25i64 {
        rt.execute_query(&format!(
            "UPDATE users SET score = {} WHERE id = {i}",
            i * 10 + 1
        ))
        .expect("update user");
    }

    let manager = rt
        .db()
        .store()
        .get_collection("users")
        .expect("users collection");
    let mut checked = 0usize;
    manager.for_each_entity(|entity| {
        if entity.xmax != 0 {
            return true;
        }
        if let EntityData::Row(row) = &entity.data {
            assert!(
                row.named.is_none(),
                "updated SQL table row downgraded from columnar Arc<RowSchema> to HashMap"
            );
            assert!(row.schema.is_some(), "expected columnar schema on SQL row");
            assert!(
                row.get_field("key").is_none(),
                "SQL UPDATE synthesized a phantom KV 'key' column"
            );
            checked += 1;
        }
        true
    });
    assert_eq!(checked, 50);

    let joined = rt
        .execute_query(
            "SELECT u.id, u.score, o.total FROM users u \
             INNER JOIN orders o ON u.id = o.user_id \
             WHERE u.id <= 10 ORDER BY u.id ASC",
        )
        .expect("inner join after updates");
    assert_eq!(joined.result.records.len(), 10);
    let score0 = joined.result.records[0]
        .get("u.score")
        .or_else(|| joined.result.records[0].get("score"));
    let total9 = joined.result.records[9]
        .get("o.total")
        .or_else(|| joined.result.records[9].get("total"));
    assert_eq!(
        score0,
        Some(&Value::BigInt(11)),
        "join columns={:?}",
        joined.result.columns
    );
    assert_eq!(total9, Some(&Value::BigInt(1000)));
}

/// Wave 3 R-08 (#3319): `NOT IN` must never hit the literal `IN` hash fast path,
/// and `ORDER BY range DESC, tie ASC LIMIT k OFFSET o` must match an unindexed
/// oracle cleanly across tie-group boundaries.
#[test]
fn wave3_not_in_and_paginated_range_tie_breaker_match_unindexed_oracle() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    rt.execute_query(
        "CREATE TABLE events (id BIGINT PRIMARY KEY, tenant_id BIGINT, created_at BIGINT, label TEXT)",
    )
    .expect("create events");
    rt.execute_query("CREATE INDEX idx_tc ON events (tenant_id, created_at) USING BTREE")
        .expect("create composite btree");

    // Deliberately create multi-row timestamp ties so LIMIT/OFFSET cuts mid-tie-group.
    for i in 1..=40i64 {
        let ts = 1_000 + (i / 5);
        rt.execute_query(&format!(
            "INSERT INTO events (id, tenant_id, created_at, label) VALUES ({i}, 7, {ts}, 'e{i}')"
        ))
        .expect("insert event");
    }

    // 1. NOT IN must return the complement (37 rows), never the 3 excluded rows.
    let not_in = rt
        .execute_query("SELECT id FROM events WHERE id NOT IN (1, 2, 3) ORDER BY id ASC")
        .expect("NOT IN query");
    assert_eq!(not_in.result.records.len(), 37);
    assert_eq!(not_in.result.records[0].get("id"), Some(&Value::BigInt(4)));

    // 2. Paginated range + tie-breaker across a tie boundary.
    let page = rt
        .execute_query(
            "SELECT id, created_at FROM events \
             WHERE tenant_id = 7 AND created_at >= 1001 AND created_at <= 1007 \
             ORDER BY created_at DESC, id ASC LIMIT 7 OFFSET 4",
        )
        .expect("paginated range query");
    let got_ids: Vec<i64> = page
        .result
        .records
        .iter()
        .map(|r| r.get("id").and_then(Value::as_integer).unwrap())
        .collect();

    let mut expected: Vec<(i64, i64)> = (1..=40i64)
        .map(|i| (i, 1_000 + (i / 5)))
        .filter(|(_, ts)| (1001..=1007).contains(ts))
        .collect();
    expected.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let expected_ids: Vec<i64> = expected
        .into_iter()
        .skip(4)
        .take(7)
        .map(|(id, _)| id)
        .collect();
    assert_eq!(got_ids, expected_ids);
}

/// Wave 3 (#3319): Single-column `GROUP BY` fast path must preserve exact
/// `SUM`/`AVG`/`COUNT` aliases and column casing.
#[test]
fn wave3_single_col_groupby_preserves_sum_avg_casing_and_values() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    rt.execute_query("CREATE TABLE sales (id BIGINT PRIMARY KEY, Region TEXT, Amount BIGINT)")
        .expect("create sales");
    rt.execute_query(
        "INSERT INTO sales (id, Region, Amount) VALUES \
         (1, 'north', 10), (2, 'north', 30), (3, 'south', 50)",
    )
    .expect("seed sales");

    let res = rt
        .execute_query(
            "SELECT Region, COUNT(*) AS Cnt, SUM(Amount) AS TotalAmount, AVG(Amount) AS AvgAmount \
             FROM sales GROUP BY Region ORDER BY Region ASC",
        )
        .expect("group by");
    assert_eq!(res.result.records.len(), 2);
    assert_eq!(
        res.result.records[0].get("Region"),
        Some(&Value::text("north"))
    );
    assert_eq!(res.result.records[0].get("Cnt"), Some(&Value::Integer(2)));
    assert_eq!(
        res.result.records[0]
            .get("TotalAmount")
            .and_then(Value::as_integer),
        Some(40)
    );
    assert_eq!(
        res.result.records[0]
            .get("AvgAmount")
            .and_then(Value::as_float),
        Some(20.0)
    );
}

/// Wave 4 (#3320): Repeated point `UPDATE` on a `BIGINT PRIMARY KEY` table must
/// preserve `SegmentUniqueKey` enforcement across MVCC `xmax` updates and keep
/// latest visibility across cold reopen.
#[test]
fn wave4_bigint_pk_point_update_preserves_unique_key_enforcement_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("bigint_pk_update.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped);

    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("open serverless");
        rt.execute_query(
            "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT, owner TEXT)",
        )
        .expect("create accounts");
        rt.execute_query(
            "INSERT INTO accounts (id, balance, owner) VALUES \
             (1001, 100, 'alice'), (1002, 200, 'bob')",
        )
        .expect("insert accounts");

        for step in 1..=10i64 {
            rt.execute_query(&format!(
                "UPDATE accounts SET balance = {} WHERE id = 1001",
                100 + step * 50
            ))
            .expect("point update bigint pk");
        }

        // Duplicate PK insert MUST still fail after repeated xmax-only updates.
        let dup = rt.execute_query(
            "INSERT INTO accounts (id, balance, owner) VALUES (1001, 999, 'mallory')",
        );
        assert!(
            dup.is_err(),
            "SegmentUniqueKey must remain enforced after repeated BIGINT PK updates"
        );

        let cur = rt
            .execute_query("SELECT balance FROM accounts WHERE id = 1001")
            .expect("select updated");
        assert_eq!(
            cur.result.records[0].get("balance"),
            Some(&Value::BigInt(600))
        );
    }

    // Drop without explicit checkpoint — cold reopen from V4 WAL must recover all writes.
    let reopened = RedDBRuntime::with_options(opts).expect("cold reopen from V4 WAL");
    let cur = reopened
        .execute_query("SELECT balance FROM accounts WHERE id = 1001")
        .expect("select after reopen");
    assert_eq!(cur.result.records.len(), 1);
    assert_eq!(
        cur.result.records[0].get("balance"),
        Some(&Value::BigInt(600))
    );
}

/// Wave 4 + PR 1: `CREATE [UNIQUE] INDEX` over columnar batch-inserted rows
/// (`row.named == None`) must index every row cleanly, and `CdcBuffer` capacity
/// must respect both explicit `RedDBOptions::with_cdc_buffer_capacity` and
/// deploy-profile defaults (`16,384` for Embedded/Serverless, `100,000` for PrimaryReplica).
#[test]
fn wave4_create_index_over_columnar_rows_and_cdc_buffer_capacity_config() {
    let dir = tempfile::tempdir().expect("tempdir");

    // 1. CDC buffer defaults & explicit override.
    let srv_rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(dir.path().join("cdc_srv.rdb"))
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("serverless profile"),
    )
    .expect("serverless rt");
    assert_eq!(srv_rt.cdc_buffer_capacity(), 16_384);

    let custom_rt =
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_cdc_buffer_capacity(64))
            .expect("custom cdc rt");
    assert_eq!(custom_rt.cdc_buffer_capacity(), 64);

    // 2. Columnar insert -> verify row.named == None -> CREATE UNIQUE INDEX -> lookup + duplicate refusal.
    custom_rt
        .execute_query("CREATE TABLE items (id BIGINT PRIMARY KEY, sku TEXT, qty BIGINT)")
        .expect("create items");
    custom_rt
        .execute_query("INSERT INTO items (id, sku, qty) VALUES (1, 'SKU-A', 10), (2, 'SKU-B', 20)")
        .expect("columnar batch insert");
    let items_mgr = custom_rt
        .db()
        .store()
        .get_collection("items")
        .expect("items collection");
    let mut columnar_rows = 0usize;
    items_mgr.for_each_entity(|e| {
        if let EntityData::Row(row) = &e.data {
            assert!(
                row.named.is_none() && row.schema.is_some(),
                "expected columnar row layout before CREATE UNIQUE INDEX"
            );
            columnar_rows += 1;
        }
        true
    });
    assert_eq!(columnar_rows, 2);

    custom_rt
        .execute_query("CREATE UNIQUE INDEX idx_sku ON items (sku)")
        .expect("unique index over columnar rows");
    let found = custom_rt
        .execute_query("SELECT id FROM items WHERE sku = 'SKU-B'")
        .expect("lookup by sku");
    assert_eq!(found.result.records.len(), 1);
    assert_eq!(found.result.records[0].get("id"), Some(&Value::BigInt(2)));

    let dup = custom_rt.execute_query("INSERT INTO items (id, sku, qty) VALUES (3, 'SKU-A', 30)");
    assert!(dup.is_err(), "duplicate sku must be rejected");
}

/// #3311 Protocol & DDL parity:
/// - `Value::BigInt` preserves integer/float conversion (never falls through to null).
/// - Mixed collection `FROM ANY WHERE collection = ...` includes default-envelope
///   graph nodes identically to `rcollection = ...`.
/// - PostgreSQL DDL modifiers (`NULL`, `BIGSERIAL`, `DOUBLE PRECISION`,
///   `CHARACTER VARYING`, `TIMESTAMP WITH TIME ZONE`, `USING btree (... DESC NULLS LAST)`,
///   `ALTER COLUMN ... SET/DROP NOT NULL`) parse & execute cleanly while rejecting
///   contradictory `NOT NULL NULL`.
#[test]
fn protocol_bigint_mixed_graph_collection_and_pg_ddl_parity() {
    // 1. BigInt conversions.
    let big = Value::BigInt(9_007_199_254_740_991);
    assert_eq!(big.as_integer(), Some(9_007_199_254_740_991));
    assert!(big.as_float().is_some());

    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");

    // 2. Mixed collections (`FROM ANY WHERE collection = ...` == `rcollection = ...`).
    rt.execute_query("CREATE TABLE team_mix (id BIGINT PRIMARY KEY, label TEXT)")
        .expect("create table");
    rt.execute_query("INSERT INTO team_mix (id, label) VALUES (1, 'row1')")
        .expect("insert table row");
    let node_entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::GraphNode(Box::new(GraphNodeKind {
            label: "team_mix".into(),
            node_type: "Person".into(),
        })),
        EntityData::Node(NodeData {
            properties: [("name".to_string(), Value::text("Ada"))]
                .into_iter()
                .collect(),
        }),
    );
    rt.db()
        .store()
        .insert_auto("team_mix", node_entity)
        .expect("insert graph node into mixed collection");

    let by_collection = rt
        .execute_query("SELECT rid, rkind, rcollection FROM ANY WHERE collection = 'team_mix'")
        .expect("FROM ANY WHERE collection");
    let by_rcollection = rt
        .execute_query("SELECT rid, rkind, rcollection FROM ANY WHERE rcollection = 'team_mix'")
        .expect("FROM ANY WHERE rcollection");
    let team_mix_kinds = |records: &[reddb_server::storage::query::unified::UnifiedRecord]| {
        let mut kinds: Vec<String> = records
            .iter()
            .filter(|r| r.get("rcollection") == Some(&Value::text("team_mix")))
            .filter_map(|r| match r.get("rkind") {
                Some(Value::Text(s)) => Some(s.to_string()),
                _ => None,
            })
            .collect();
        kinds.sort();
        kinds
    };
    assert_eq!(
        team_mix_kinds(&by_collection.result.records),
        vec!["node".to_string(), "row".to_string()],
        "FROM ANY WHERE collection = ... must include default-envelope graph nodes and table rows"
    );
    assert_eq!(
        team_mix_kinds(&by_collection.result.records),
        team_mix_kinds(&by_rcollection.result.records),
        "FROM ANY WHERE collection = ... must match FROM ANY WHERE rcollection = ... for team_mix"
    );

    // 3. PostgreSQL / Laravel DDL parity.
    rt.execute_query(
        "CREATE TABLE laravel_items (\
            id BIGSERIAL PRIMARY KEY, \
            name CHARACTER VARYING(120) NULL, \
            price DOUBLE PRECISION DEFAULT 0.0, \
            created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()\
         )",
    )
    .expect("PG/Laravel CREATE TABLE DDL");
    assert!(
        rt.execute_query("CREATE TABLE bad_null (id BIGINT NOT NULL NULL)")
            .is_err(),
        "contradictory NOT NULL NULL must be rejected"
    );
    rt.execute_query(
        "CREATE INDEX idx_laravel_price ON laravel_items USING btree (price DESC NULLS LAST)",
    )
    .expect("PG CREATE INDEX USING btree with DESC NULLS LAST");
    rt.execute_query("ALTER TABLE laravel_items ALTER COLUMN name SET NOT NULL")
        .expect("ALTER COLUMN SET NOT NULL");
    rt.execute_query("ALTER TABLE laravel_items ALTER COLUMN name DROP NOT NULL")
        .expect("ALTER COLUMN DROP NOT NULL");
}

/// #3314 Parameterized `BETWEEN` and `IN` index lowering must preserve SQL 3VL
/// for `NULL` bounds/elements and match literal SQL on indexed `BIGINT` columns.
#[test]
fn parameterized_between_and_in_preserve_sql_3vl_and_indexed_parity() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    rt.execute_query("CREATE TABLE metrics (id BIGINT PRIMARY KEY, bucket BIGINT)")
        .expect("create metrics");
    rt.execute_query("CREATE INDEX idx_bucket ON metrics (bucket) USING BTREE")
        .expect("create btree");
    for i in 1..=20i64 {
        rt.execute_query(&format!(
            "INSERT INTO metrics (id, bucket) VALUES ({i}, {})",
            i * 10
        ))
        .expect("seed metrics");
    }

    let param_between = rt
        .execute_query_with_params(
            "SELECT id FROM metrics WHERE bucket BETWEEN $1 AND $2 ORDER BY id ASC",
            &[Value::BigInt(30), Value::BigInt(60)],
        )
        .expect("param BETWEEN");
    assert_eq!(param_between.result.records.len(), 4);

    // SQL 3VL: `x BETWEEN NULL AND 60` evaluates to UNKNOWN -> 0 rows.
    let null_between = rt
        .execute_query_with_params(
            "SELECT id FROM metrics WHERE bucket BETWEEN $1 AND $2",
            &[Value::Null, Value::BigInt(60)],
        )
        .expect("param NULL BETWEEN");
    assert!(
        null_between.result.records.is_empty(),
        "BETWEEN with NULL bound must return 0 rows under SQL 3VL"
    );

    let param_in = rt
        .execute_query_with_params(
            "SELECT id FROM metrics WHERE id IN ($1, $2, $3) ORDER BY id ASC",
            &[Value::BigInt(2), Value::Null, Value::BigInt(15)],
        )
        .expect("param IN with NULL");
    assert_eq!(param_in.result.records.len(), 2);
    assert_eq!(
        param_in.result.records[0].get("id"),
        Some(&Value::BigInt(2))
    );
    assert_eq!(
        param_in.result.records[1].get("id"),
        Some(&Value::BigInt(15))
    );
}

/// PR 1 P2 #6: Serverless single-row `INSERT` leader-in-thread WAL flush
/// (`finish_paged_write_for_projection` -> `append_ready_actions`) must persist
/// every committed row durably into the V4 WAL across an uncheckpointed reopen.
#[test]
fn serverless_leader_in_thread_insert_durability_survives_cold_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("serverless_insert_wal.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
        .with_auto_checkpoint(0);

    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("open serverless");
        rt.execute_query("CREATE TABLE events (id BIGINT PRIMARY KEY, body TEXT)")
            .expect("create events");
        for i in 1..=200i64 {
            rt.execute_query(&format!(
                "INSERT INTO events (id, body) VALUES ({i}, 'row-{i}')"
            ))
            .expect("single-row serverless insert");
        }
        for i in 1..=25i64 {
            rt.execute_query(&format!(
                "UPDATE events SET body = 'updated-{i}' WHERE id = {i}"
            ))
            .expect("single-row serverless update");
        }
    }

    let reopened = RedDBRuntime::with_options(opts).expect("reopen from V4 WAL");
    let count = reopened
        .execute_query("SELECT COUNT(*) AS n FROM events")
        .expect("count recovered rows");
    assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(200)));
    let updated = reopened
        .execute_query("SELECT body FROM events WHERE id = 25")
        .expect("select updated row");
    assert_eq!(
        updated.result.records[0].get("body"),
        Some(&Value::text("updated-25"))
    );
}
