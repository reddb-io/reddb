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
        EntityData::Node(Box::new(NodeData {
            properties: [("name".to_string(), Value::text("Ada"))]
                .into_iter()
                .collect(),
        })),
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

// ── Wave 5A helpers (PGWire framing) ─────────────────────────────────────────

async fn pg_write_startup(stream: &mut tokio::net::TcpStream) {
    use tokio::io::AsyncWriteExt;
    let mut payload = Vec::new();
    payload.extend_from_slice(&196_608u32.to_be_bytes()); // v3.0
    payload.extend_from_slice(b"user\0postgres\0database\0reddb\0\0");
    let total_len = (payload.len() + 4) as u32;
    let mut frame = Vec::with_capacity(payload.len() + 4);
    frame.extend_from_slice(&total_len.to_be_bytes());
    frame.extend_from_slice(&payload);
    stream.write_all(&frame).await.expect("write startup");
    stream.flush().await.expect("flush startup");
}

async fn pg_write_frame(stream: &mut tokio::net::TcpStream, tag: u8, body: &[u8]) {
    use tokio::io::AsyncWriteExt;
    let len = (body.len() + 4) as u32;
    let mut buf = Vec::with_capacity(1 + 4 + body.len());
    buf.push(tag);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(body);
    stream.write_all(&buf).await.expect("write pg frame");
}

async fn pg_read_frame(stream: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    use tokio::io::AsyncReadExt;
    let mut header = [0u8; 5];
    stream
        .read_exact(&mut header)
        .await
        .expect("read pg frame header");
    let tag = header[0];
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    let mut body = vec![0u8; len.saturating_sub(4)];
    if !body.is_empty() {
        stream
            .read_exact(&mut body)
            .await
            .expect("read pg frame body");
    }
    (tag, body)
}

async fn pg_read_until_ready(stream: &mut tokio::net::TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    loop {
        let frame = pg_read_frame(stream).await;
        let done = frame.0 == b'Z';
        frames.push(frame);
        if done {
            return frames;
        }
    }
}

async fn pg_send_query_raw(stream: &mut tokio::net::TcpStream, sql: &str) {
    use tokio::io::AsyncWriteExt;
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    pg_write_frame(stream, b'Q', &body).await;
    stream.flush().await.expect("flush query");
}

/// Wave 5A Pillar A: Direct columnar PGWire `COPY ... FROM STDIN` (`FORMAT text`
/// and `FORMAT csv, HEADER true`) must:
/// - land rows in shared-Arc columnar layout (`row.named.is_none()`),
/// - populate PK + secondary HASH + secondary BTREE indexes cleanly,
/// - reject intra-batch AND existing-row duplicate PKs atomically (0 rows),
/// - roll back atomically on `CopyFail` (0 rows),
/// - seamlessly fall back for `CHECK` / `DEFAULT` / subset column lists,
/// - survive cold reopen from V4 WAL.
#[test]
fn wave5a_columnar_copy_text_csv_constraints_rollback_and_cold_reopen() {
    use reddb_server::wire::postgres::{start_pg_wire_listener, PgWireConfig};
    use std::sync::Arc;
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("wave5a_copy.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
        .with_auto_checkpoint(0);

    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");

    tokio_rt.block_on(async {
        let rt = Arc::new(RedDBRuntime::with_options(opts.clone()).expect("open serverless"));
        rt.execute_query(
            "CREATE TABLE orders (\
                id BIGINT PRIMARY KEY, \
                org_id BIGINT NOT NULL, \
                amount DOUBLE PRECISION NOT NULL, \
                active BOOLEAN NOT NULL, \
                note TEXT\
             )",
        )
        .expect("create orders");
        rt.execute_query("CREATE INDEX idx_orders_org ON orders (org_id) USING HASH")
            .expect("hash index");
        rt.execute_query("CREATE INDEX idx_orders_amount ON orders (amount) USING BTREE")
            .expect("btree index");

        // Table with CHECK + DEFAULT for fallback path testing.
        rt.execute_query(
            "CREATE TABLE checked_items (\
                id BIGINT PRIMARY KEY, \
                tier TEXT DEFAULT 'free', \
                qty BIGINT CHECK (qty > 0)\
             )",
        )
        .expect("create checked_items");

        let probe = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind probe");
        let addr = probe.local_addr().expect("local addr");
        drop(probe);

        let cfg = PgWireConfig {
            bind_addr: addr.to_string(),
            ..PgWireConfig::default()
        };
        let rt_srv = Arc::clone(&rt);
        let server_task = tokio::spawn(async move {
            let _ = start_pg_wire_listener(cfg, rt_srv).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;

        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("connect pgwire");
        pg_write_startup(&mut stream).await;
        pg_read_until_ready(&mut stream).await;

        // 1. FORMAT text direct columnar COPY (500 rows with escapes, NULL, booleans).
        pg_send_query_raw(
            &mut stream,
            "COPY orders (id, org_id, amount, active, note) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        let mut text_payload = String::new();
        for i in 1..=500i64 {
            let note = if i % 10 == 0 {
                "\\N".to_string()
            } else {
                format!("line\\t{i}\\nwide-payload-{}", "x".repeat(40))
            };
            let active = if i % 2 == 0 { "t" } else { "f" };
            text_payload.push_str(&format!(
                "{i}\t{}\t{:.2}\t{active}\t{note}\n",
                (i % 25) + 1,
                i as f64 * 1.5
            ));
        }
        pg_write_frame(&mut stream, b'd', text_payload.as_bytes()).await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush copy text");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames
                .iter()
                .any(|(t, b)| *t == b'C' && b.as_slice() == b"COPY 500\0"),
            "expected COPY 500, got {:?}",
            frames.iter().map(|(t, b)| (*t as char, String::from_utf8_lossy(b).into_owned())).collect::<Vec<_>>()
        );

        // Verify columnar layout (`row.named == None && row.schema.is_some()`).
        let orders_mgr = rt
            .db()
            .store()
            .get_collection("orders")
            .expect("orders manager");
        let mut checked_columnar = 0usize;
        orders_mgr.for_each_entity(|e| {
            if let EntityData::Row(row) = &e.data {
                assert!(
                    row.named.is_none() && row.schema.is_some(),
                    "direct columnar COPY must store shared-Arc columnar rows without per-row HashMap"
                );
                checked_columnar += 1;
            }
            true
        });
        assert_eq!(checked_columnar, 500);

        // 2. FORMAT csv, HEADER true (200 more rows, quoted commas & escaped quotes).
        pg_send_query_raw(
            &mut stream,
            "COPY orders (id, org_id, amount, active, note) FROM STDIN WITH (FORMAT csv, HEADER true)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        let mut csv_payload = String::from("id,org_id,amount,active,note\n");
        for i in 501..=700i64 {
            csv_payload.push_str(&format!(
                "{i},{},{:.2},true,\"comma, \"\"quoted\"\" {i}\"\n",
                (i % 25) + 1,
                i as f64 * 1.5
            ));
        }
        pg_write_frame(&mut stream, b'd', csv_payload.as_bytes()).await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush copy csv");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames
                .iter()
                .any(|(t, b)| *t == b'C' && b.as_slice() == b"COPY 200\0"),
            "expected COPY 200"
        );

        // 3. Intra-batch duplicate PK must fail atomically (0 rows added).
        pg_send_query_raw(
            &mut stream,
            "COPY orders (id, org_id, amount, active, note) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        pg_write_frame(
            &mut stream,
            b'd',
            b"9001\t1\t10.0\tt\tok\n9001\t2\t20.0\tf\tdup\n",
        )
        .await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush dup batch");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames.iter().any(|(t, _)| *t == b'E'),
            "intra-batch duplicate PK must return ErrorResponse"
        );

        // 4. Existing-row duplicate PK must fail atomically (0 rows added).
        pg_send_query_raw(
            &mut stream,
            "COPY orders (id, org_id, amount, active, note) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        pg_write_frame(
            &mut stream,
            b'd',
            b"9002\t1\t10.0\tt\tnew\n42\t1\t10.0\tt\texisting-dup\n",
        )
        .await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush existing dup");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames.iter().any(|(t, _)| *t == b'E'),
            "duplicate against existing PK must return ErrorResponse"
        );

        // 5. CopyFail rolls back atomically (0 rows added).
        pg_send_query_raw(
            &mut stream,
            "COPY orders (id, org_id, amount, active, note) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        pg_write_frame(&mut stream, b'd', b"9999\t1\t10.0\tt\taborted\n").await;
        pg_write_frame(&mut stream, b'f', b"client abort\0").await;
        stream.flush().await.expect("flush copyfail");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames.iter().any(|(t, _)| *t == b'E'),
            "CopyFail must return ErrorResponse"
        );

        // 6. Fallback path: subset columns + DEFAULT + CHECK constraint.
        pg_send_query_raw(
            &mut stream,
            "COPY checked_items (id, qty) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        pg_write_frame(&mut stream, b'd', b"1\t5\n2\t10\n").await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush checked copy");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames
                .iter()
                .any(|(t, b)| *t == b'C' && b.as_slice() == b"COPY 2\0"),
            "fallback COPY with DEFAULT+CHECK must succeed"
        );

        // CHECK violation on fallback path must reject.
        pg_send_query_raw(
            &mut stream,
            "COPY checked_items (id, qty) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        pg_write_frame(&mut stream, b'd', b"3\t0\n").await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush bad check");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames.iter().any(|(t, _)| *t == b'E'),
            "CHECK constraint violation in COPY must fail"
        );

        // Verify live indexed queries (PK, HASH, BTREE) and exact row count.
        let count = rt
            .execute_query("SELECT COUNT(*) AS n FROM orders")
            .expect("count orders");
        assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(700)));
        let by_pk = rt
            .execute_query("SELECT note, active FROM orders WHERE id = 505")
            .expect("pk lookup");
        assert_eq!(
            by_pk.result.records[0].get("note"),
            Some(&Value::text("comma, \"quoted\" 505"))
        );
        assert_eq!(
            by_pk.result.records[0].get("active"),
            Some(&Value::Boolean(true))
        );
        let null_note = rt
            .execute_query("SELECT note FROM orders WHERE id = 10")
            .expect("null lookup");
        assert_eq!(null_note.result.records[0].get("note"), Some(&Value::Null));
        let by_hash = rt
            .execute_query("SELECT COUNT(*) AS n FROM orders WHERE org_id = 5")
            .expect("hash lookup");
        assert_eq!(by_hash.result.records[0].get("n"), Some(&Value::Integer(28)));
        let by_btree = rt
            .execute_query("SELECT id FROM orders WHERE amount BETWEEN 15.0 AND 22.5 ORDER BY id ASC")
            .expect("btree range");
        assert_eq!(by_btree.result.records.len(), 6); // ids 10..=15
        let fallback_row = rt
            .execute_query("SELECT tier, qty FROM checked_items WHERE id = 1")
            .expect("fallback row");
        assert_eq!(
            fallback_row.result.records[0].get("tier"),
            Some(&Value::text("free"))
        );
        assert_eq!(
            fallback_row.result.records[0].get("qty"),
            Some(&Value::BigInt(5))
        );

        server_task.abort();
        let _ = server_task.await;
        drop(stream);
        drop(rt);
    });
    drop(tokio_rt);

    // Cold reopen from V4 WAL must recover all 700 orders + 2 checked_items + indexes.
    let reopened = RedDBRuntime::with_options(opts).expect("cold reopen after COPY");
    let count = reopened
        .execute_query("SELECT COUNT(*) AS n FROM orders")
        .expect("reopen count");
    assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(700)));
    let by_pk = reopened
        .execute_query("SELECT note FROM orders WHERE id = 1")
        .expect("reopen pk");
    assert!(matches!(
        by_pk.result.records[0].get("note"),
        Some(Value::Text(s)) if s.starts_with("line\t1\nwide-payload-")
    ));
    let checked_count = reopened
        .execute_query("SELECT COUNT(*) AS n FROM checked_items")
        .expect("reopen checked");
    assert_eq!(
        checked_count.result.records[0].get("n"),
        Some(&Value::Integer(2))
    );
}

/// Wave 5A Pillar B: Bulk `DELETE` (2,000 of 2,500 rows) via in-place growing
/// `set_xmax_batch_growing` + batched `index_entity_delete_batch` + single CDC
/// batch must:
/// - leave zero phantom index entries across PK, secondary HASH, and BTREE,
/// - invalidate stale result-cache entries,
/// - physically shrink the `.rdb` file on `VACUUM FULL` in BOTH `Serverless`
///   and `Embedded` profiles, and survive cold reopen with exact remaining rows.
#[test]
fn wave5a_bulk_delete_in_place_xmax_batched_indexes_and_vacuum_full_shrink() {
    for (label, preset) in [
        ("serverless", StorageDeployPreset::Serverless),
        ("embedded", StorageDeployPreset::Embedded),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join(format!("wave5a_del_{label}.rdb"));
        let opts = RedDBOptions::persistent(&db_path)
            .with_storage_profile(preset.selection())
            .expect("profile")
            .with_durability_mode(DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0);

        {
            let rt = RedDBRuntime::with_options(opts.clone()).expect("open db");
            rt.execute_query(
                "CREATE TABLE logs (\
                    id BIGINT PRIMARY KEY, \
                    bucket BIGINT NOT NULL, \
                    tag TEXT NOT NULL, \
                    payload TEXT NOT NULL\
                 )",
            )
            .expect("create logs");
            rt.execute_query("CREATE INDEX idx_logs_bucket ON logs (bucket) USING BTREE")
                .expect("btree idx");
            rt.execute_query("CREATE INDEX idx_logs_tag ON logs (tag) USING HASH")
                .expect("hash idx");

            let pad = "P".repeat(256);
            for chunk in 0..5i64 {
                let mut sql = String::from("INSERT INTO logs (id, bucket, tag, payload) VALUES ");
                for j in 1..=500i64 {
                    let id = chunk * 500 + j;
                    if j > 1 {
                        sql.push_str(", ");
                    }
                    sql.push_str(&format!("({id}, {id}, 'tag-{id}', '{pad}-{id}')"));
                }
                rt.execute_query(&sql).expect("seed chunk");
            }

            // Warm result cache BEFORE bulk delete so we verify invalidation.
            let before_cnt = rt
                .execute_query("SELECT COUNT(*) AS n FROM logs")
                .expect("warm count");
            assert_eq!(
                before_cnt.result.records[0].get("n"),
                Some(&Value::Integer(2500))
            );
            rt.flush().expect("checkpoint full file");
            let size_before = std::fs::metadata(&db_path).expect("meta before").len();

            // Bulk DELETE 80% (2,000 rows).
            let del = rt
                .execute_query("DELETE FROM logs WHERE id <= 2000")
                .expect("bulk delete 2000 rows");
            assert_eq!(del.affected_rows, 2000, "{label}: expected 2000 deleted");

            // Result cache must NOT serve stale 2500.
            let after_cnt = rt
                .execute_query("SELECT COUNT(*) AS n FROM logs")
                .expect("count after delete");
            assert_eq!(
                after_cnt.result.records[0].get("n"),
                Some(&Value::Integer(500)),
                "{label}: stale count after bulk delete"
            );

            // Zero phantom hits on PK, HASH, and BTREE indexes.
            assert!(
                rt.execute_query("SELECT id FROM logs WHERE id = 42")
                    .expect("pk deleted")
                    .result
                    .records
                    .is_empty(),
                "{label}: phantom PK hit"
            );
            assert!(
                rt.execute_query("SELECT id FROM logs WHERE tag = 'tag-42'")
                    .expect("hash deleted")
                    .result
                    .records
                    .is_empty(),
                "{label}: phantom HASH hit"
            );
            assert!(
                rt.execute_query("SELECT id FROM logs WHERE bucket BETWEEN 1 AND 2000")
                    .expect("btree deleted")
                    .result
                    .records
                    .is_empty(),
                "{label}: phantom BTREE hit"
            );

            // Live rows remain reachable through all 3 indexes.
            assert_eq!(
                rt.execute_query("SELECT id FROM logs WHERE id = 2001")
                    .expect("pk live")
                    .result
                    .records
                    .len(),
                1
            );
            assert_eq!(
                rt.execute_query("SELECT id FROM logs WHERE tag = 'tag-2500'")
                    .expect("hash live")
                    .result
                    .records
                    .len(),
                1
            );
            assert_eq!(
                rt.execute_query("SELECT id FROM logs WHERE bucket BETWEEN 2491 AND 2500")
                    .expect("btree live")
                    .result
                    .records
                    .len(),
                10
            );

            // VACUUM FULL must physically shrink the file.
            rt.execute_query("VACUUM FULL").expect("vacuum full");
            let size_after = std::fs::metadata(&db_path).expect("meta after").len();
            assert!(
                size_after < size_before,
                "{label}: expected VACUUM FULL shrink ({size_after} < {size_before})"
            );
        }

        // Cold reopen after VACUUM FULL preserves exact 500 live rows & index lookups.
        let reopened = RedDBRuntime::with_options(opts).expect("reopen after vacuum");
        let cnt = reopened
            .execute_query("SELECT COUNT(*) AS n FROM logs")
            .expect("reopen count");
        assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(500)));
        assert_eq!(
            reopened
                .execute_query("SELECT id FROM logs WHERE bucket = 2499")
                .expect("reopen btree")
                .result
                .records
                .len(),
            1
        );
    }
}

/// Wave 5A Pillar C:
/// - Warm plan cache on single-row Simple Query `INSERT` preserves negative
///   literals, NULLs, floats, and multi-byte UTF-8 after escaped apostrophes.
/// - Real PGWire Extended Query 3-param `UPDATE t SET val = $1, tag = $2 WHERE id = $3`
///   succeeds cleanly without double-`block_in_place`.
/// - `LockManager` fast-intent (`IS`/`IX`) fences properly against concurrent
///   `Exclusive` DDL and keeps `stats()` consistent (`active_locks == 0`).
/// - Concurrent `INSERT` vs `DROP TABLE` never deadlocks on `vault_publication_lock`
///   ↔ `topology_lock` lock inversion.
#[test]
fn wave5a_single_row_insert_plan_cache_pgwire_3param_update_and_drop_table_lock_order() {
    use reddb_server::runtime::lock_manager::{LockManager, LockMode, LockResult};
    use reddb_server::wire::postgres::{start_pg_wire_listener, PgWireConfig};
    use std::sync::Arc;
    use tokio::io::AsyncWriteExt;

    // 1. Warm plan cache on single-row Simple Query INSERT.
    let rt = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt"));
    rt.execute_query(
        "CREATE TABLE kv_items (id BIGINT PRIMARY KEY, delta BIGINT, ratio DOUBLE PRECISION, label TEXT)",
    )
    .expect("create kv_items");
    rt.execute_query(
        "INSERT INTO kv_items (id, delta, ratio, label) VALUES (1, -42, 1.25, 'cold')",
    )
    .expect("cold insert");
    rt.execute_query(
        "INSERT INTO kv_items (id, delta, ratio, label) VALUES (2, -999, -0.5, 'O''Brien — café 🚀')",
    )
    .expect("warm insert #1");
    rt.execute_query("INSERT INTO kv_items (id, delta, ratio, label) VALUES (3, 7, 3.5, NULL)")
        .expect("warm insert #2");

    let rows = rt
        .execute_query("SELECT id, delta, ratio, label FROM kv_items ORDER BY id ASC")
        .expect("select kv_items");
    assert_eq!(rows.result.records.len(), 3);
    assert_eq!(
        rows.result.records[0].get("delta"),
        Some(&Value::BigInt(-42))
    );
    assert_eq!(
        rows.result.records[1].get("delta"),
        Some(&Value::BigInt(-999))
    );
    assert_eq!(
        rows.result.records[1].get("label"),
        Some(&Value::text("O'Brien — café 🚀"))
    );
    assert_eq!(rows.result.records[2].get("label"), Some(&Value::Null));

    // 2. PGWire Extended Query 3-param UPDATE (Parse + Bind + Execute + Sync).
    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");
    tokio_rt.block_on(async {
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind probe");
        let addr = probe.local_addr().expect("local addr");
        drop(probe);

        let cfg = PgWireConfig {
            bind_addr: addr.to_string(),
            ..PgWireConfig::default()
        };
        let rt_srv = Arc::clone(&rt);
        let server_task = tokio::spawn(async move {
            let _ = start_pg_wire_listener(cfg, rt_srv).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;

        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("connect pgwire");
        pg_write_startup(&mut stream).await;
        pg_read_until_ready(&mut stream).await;

        // Parse named statement "upd3" with 3 params ($1, $2, $3).
        let mut parse_body = Vec::new();
        parse_body.extend_from_slice(b"upd3\0");
        parse_body.extend_from_slice(b"UPDATE kv_items SET delta = $1, label = $2 WHERE id = $3\0");
        parse_body.extend_from_slice(&0u16.to_be_bytes());
        pg_write_frame(&mut stream, b'P', &parse_body).await;

        // Bind ("-77", "pgwire-3p", "2").
        let mut bind_body = Vec::new();
        bind_body.push(0); // unnamed portal
        bind_body.extend_from_slice(b"upd3\0");
        bind_body.extend_from_slice(&0u16.to_be_bytes()); // text param formats
        bind_body.extend_from_slice(&3u16.to_be_bytes()); // 3 params
        for p in [b"-77".as_slice(), b"pgwire-3p".as_slice(), b"2".as_slice()] {
            bind_body.extend_from_slice(&(p.len() as i32).to_be_bytes());
            bind_body.extend_from_slice(p);
        }
        bind_body.extend_from_slice(&0u16.to_be_bytes()); // text result formats
        pg_write_frame(&mut stream, b'B', &bind_body).await;

        // Execute + Sync.
        let mut exec_body = Vec::new();
        exec_body.push(0); // unnamed portal
        exec_body.extend_from_slice(&0u32.to_be_bytes());
        pg_write_frame(&mut stream, b'E', &exec_body).await;
        pg_write_frame(&mut stream, b'S', b"").await;
        stream.flush().await.expect("flush extended update");

        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames
                .iter()
                .any(|(t, b)| *t == b'C' && b.as_slice() == b"UPDATE 1\0"),
            "expected UPDATE 1 from 3-param extended query, got {:?}",
            frames
                .iter()
                .map(|(t, b)| (*t as char, String::from_utf8_lossy(b).into_owned()))
                .collect::<Vec<_>>()
        );
        server_task.abort();
    });

    let updated = rt
        .execute_query("SELECT delta, label FROM kv_items WHERE id = 2")
        .expect("verify extended update");
    assert_eq!(
        updated.result.records[0].get("delta"),
        Some(&Value::BigInt(-77))
    );
    assert_eq!(
        updated.result.records[0].get("label"),
        Some(&Value::text("pgwire-3p"))
    );

    // 3. LockManager fast-intent exclusivity vs DDL Exclusive + stats() accounting.
    let lm = Arc::new(LockManager::with_defaults());
    let fast1 = lm.try_acquire_fast_intent(2).expect("fast intent #1");
    let fast2 = lm.try_acquire_fast_intent(2).expect("fast intent #2");
    assert_eq!(lm.stats().active_locks, 4);
    drop(fast1);
    drop(fast2);
    assert_eq!(lm.stats().active_locks, 0);
    assert_eq!(lm.stats().requests, 4);
    assert_eq!(lm.stats().granted, 4);

    assert_eq!(
        lm.acquire(100, b"table:items", LockMode::Exclusive),
        LockResult::Granted
    );
    assert!(
        lm.try_acquire_fast_intent(2).is_none(),
        "fast intent must fall back while an Exclusive lock is held"
    );
    assert!(lm.release(100, b"table:items"));
    assert!(lm.holds_lock(100, b"table:items").is_none());
    let active_before = lm.stats().active_locks;
    let fast3 = lm
        .try_acquire_fast_intent(2)
        .expect("fast intent resumes after Exclusive release");
    assert_eq!(lm.stats().active_locks, active_before + 2);
    drop(fast3);
    assert_eq!(lm.stats().active_locks, active_before);
    assert_eq!(lm.stats().requests, 7);
    assert_eq!(lm.stats().granted, 7);

    // 4. Concurrent INSERT vs DROP TABLE must never AB-BA deadlock.
    for round in 0..8 {
        let tbl = format!("drop_race_{round}");
        rt.execute_query(&format!(
            "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v TEXT)"
        ))
        .expect("create drop_race");
        let rt_w = Arc::clone(&rt);
        let rt_d = Arc::clone(&rt);
        let tbl_w = tbl.clone();
        let tbl_d = tbl.clone();
        let writer = std::thread::spawn(move || {
            for i in 1..=20 {
                let _ = rt_w
                    .execute_query(&format!("INSERT INTO {tbl_w} (id, v) VALUES ({i}, 'v{i}')"));
            }
        });
        let dropper = std::thread::spawn(move || {
            let _ = rt_d.execute_query(&format!("DROP TABLE IF EXISTS {tbl_d}"));
        });
        writer.join().expect("writer finished without deadlock");
        dropper.join().expect("dropper finished without deadlock");
    }
}

/// Wave 5B #1: Compact memory layouts (`UnifiedEntity <= 144 B`,
/// `EntityData <= 40 B`, `RowData <= 40 B`, `CanonicalKey <= 24 B`,
/// `UnifiedRecord <= 184 B`), full `logical_id` fidelity (including explicit
/// `EntityId(0)`), binary round-trip across every boxed `EntityData` variant,
/// and thread-local short-string deduplication (`<= 16 B`).
#[test]
fn wave5b_compact_layouts_logical_id_and_short_text_interning() {
    use reddb_engine::query::unified::UnifiedRecord;
    use reddb_engine::storage::entity::{
        EdgeData, QueueMessageData, RowData, TimeSeriesData, TimeSeriesPointKind, VectorData,
    };
    use reddb_types::CanonicalKey;
    use std::collections::HashMap;
    use std::sync::Arc;

    assert!(
        std::mem::size_of::<UnifiedEntity>() <= 144,
        "UnifiedEntity size regressed: {} B",
        std::mem::size_of::<UnifiedEntity>()
    );
    assert!(
        std::mem::size_of::<EntityData>() <= 40,
        "EntityData size regressed: {} B",
        std::mem::size_of::<EntityData>()
    );
    assert!(
        std::mem::size_of::<RowData>() <= 40,
        "RowData size regressed: {} B",
        std::mem::size_of::<RowData>()
    );
    assert!(
        std::mem::size_of::<CanonicalKey>() <= 24,
        "CanonicalKey size regressed: {} B",
        std::mem::size_of::<CanonicalKey>()
    );
    assert!(
        std::mem::size_of::<UnifiedRecord>() <= 184,
        "UnifiedRecord size regressed: {} B",
        std::mem::size_of::<UnifiedRecord>()
    );

    // logical_id fidelity across None, explicit EntityId(0), and nonzero IDs.
    let mut ent = UnifiedEntity::table_row(EntityId::new(1050), "t", 1, vec![Value::Integer(1)]);
    assert!(!ent.has_explicit_logical_id());
    assert_eq!(ent.logical_id(), EntityId::new(1050));
    ent.set_logical_id(EntityId::new(0));
    assert!(ent.has_explicit_logical_id());
    assert_eq!(ent.logical_id(), EntityId::new(0));
    ent.set_logical_id(EntityId::new(9999));
    assert!(ent.has_explicit_logical_id());
    assert_eq!(ent.logical_id(), EntityId::new(9999));
    ent.set_logical_id(EntityId::new(0));
    assert!(ent.has_explicit_logical_id());
    assert_eq!(ent.logical_id(), EntityId::new(0));

    // Boxed EntityData variants round-trip through persistent embedded store.
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("wave5b_boxed.rdb");
    {
        let rt =
            RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("open embedded");
        let store = rt.db().store();
        let node = UnifiedEntity::graph_node(
            EntityId::new(0),
            "g_nodes",
            "Device",
            HashMap::from([("host".to_string(), Value::text("srv-1"))]),
        );
        let edge = UnifiedEntity::graph_edge(
            EntityId::new(0),
            "g_edges",
            "1",
            "2",
            2.5,
            HashMap::from([("kind".to_string(), Value::text("link"))]),
        );
        let vec_ent = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::Vector {
                collection: "v_col".into(),
            },
            EntityData::Vector(Box::new(
                VectorData::new(vec![0.25, -0.5, 1.0]).with_content("embed-doc"),
            )),
        );
        let ts_ent = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TimeSeriesPoint(Box::new(TimeSeriesPointKind {
                series: "ts_col".into(),
                metric: "cpu".into(),
            })),
            EntityData::TimeSeries(Box::new(TimeSeriesData {
                metric: "cpu".into(),
                series_id: None,
                timestamp_ns: 1_700_000_000_000,
                value: 42.5,
                tags: HashMap::from([("dc".into(), "us-east".into())]),
                fields: HashMap::from([("cores".into(), Value::Integer(8))]),
            })),
        );
        let q_ent = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::QueueMessage {
                queue: "q_col".into(),
                position: 7,
            },
            EntityData::QueueMessage(Box::new(QueueMessageData {
                payload: Value::text("job-payload"),
                priority: Some(5),
                enqueued_at_ns: 999,
                attempts: 1,
                max_attempts: 3,
                acked: false,
            })),
        );
        let mut named_row = RowData::new(Vec::new());
        named_row.named = Some(Box::new(HashMap::from([(
            "k".to_string(),
            Value::text("val"),
        )])));
        let row_ent = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: Arc::from("r_col"),
                row_id: 1,
            },
            EntityData::Row(named_row),
        );
        let _ = EdgeData::new(1.0);
        store.insert_auto("g_nodes", node).expect("insert node");
        store.insert_auto("g_edges", edge).expect("insert edge");
        store.insert_auto("v_col", vec_ent).expect("insert vector");
        store.insert_auto("ts_col", ts_ent).expect("insert ts");
        store.insert_auto("q_col", q_ent).expect("insert queue");
        store.insert_auto("r_col", row_ent).expect("insert row");
        rt.checkpoint().expect("checkpoint");
    }
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
            .expect("reopen embedded");
        let store = rt.db().store();
        assert_eq!(store.get_collection("g_nodes").unwrap().count(), 1);
        assert_eq!(store.get_collection("g_edges").unwrap().count(), 1);
        assert_eq!(store.get_collection("v_col").unwrap().count(), 1);
        assert_eq!(store.get_collection("ts_col").unwrap().count(), 1);
        assert_eq!(store.get_collection("q_col").unwrap().count(), 1);
        assert_eq!(store.get_collection("r_col").unwrap().count(), 1);
    }

    // Thread-local short-string interning deduplicates <= 16 B strings and
    // leaves longer strings intact.
    let (Value::Text(a), Value::Text(b)) = (Value::text("active"), Value::text_str("active"))
    else {
        panic!("expected text");
    };
    assert!(
        Arc::ptr_eq(&a, &b),
        "short <= 16 B strings should share one Arc allocation"
    );
    let long = "longer-than-sixteen-byte-payload-string";
    let (Value::Text(l1), Value::Text(l2)) = (Value::text(long), Value::text_str(long)) else {
        panic!("expected text");
    };
    assert_eq!(l1.as_ref(), long);
    assert_eq!(l2.as_ref(), long);
    assert!(!Arc::ptr_eq(&l1, &l2));
}

/// Wave 5B #2: Skipping duplicate `SegmentUniqueKey` when a covering unique
/// `HashIndex` exists, `HashIndex::Fixed8Unique` promotion, streaming
/// `CREATE INDEX`, and `SortedCompositeIndex::PairScalar` exact ordering
/// (including negative floats, `-0.0`/`+0.0`, `ORDER BY DESC, id ASC`, and
/// mixed-type promotion to `Generic`).
#[test]
fn wave5b_unique_index_dedup_fixed8_hash_and_scalar_composite_btree() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    rt.execute_query(
        "CREATE TABLE items (\
            id BIGINT PRIMARY KEY, \
            org_id BIGINT NOT NULL, \
            score DOUBLE PRECISION NOT NULL, \
            code TEXT UNIQUE\
         )",
    )
    .expect("create items");

    // Seed 600 rows including negative floats, -0.0, +0.0, and ties.
    let mut vals = Vec::new();
    for i in 1..=600i64 {
        let org_id = (i % 10) + 1;
        let score = match i {
            1 => -50.25,
            2 => -0.0,
            3 => 0.0,
            _ => ((i * 37) % 1000) as f64 / 10.0 - 25.0,
        };
        vals.push(format!("({i}, {org_id}, {score}, 'C-{i}')"));
    }
    rt.execute_query(&format!(
        "INSERT INTO items (id, org_id, score, code) VALUES {}",
        vals.join(", ")
    ))
    .expect("bulk insert 600");

    // Streaming CREATE INDEX on existing 600 rows (composite 2-col BTREE + 1-col HASH).
    rt.execute_query("CREATE INDEX idx_items_org_score ON items (org_id, score) USING BTREE")
        .expect("streaming composite btree");
    rt.execute_query("CREATE INDEX idx_items_org_hash ON items (org_id) USING HASH")
        .expect("streaming hash");

    // Duplicate PK must be rejected via __pk_idx_items (and NULL PK rejected).
    assert!(
        rt.execute_query("INSERT INTO items (id, org_id, score, code) VALUES (1, 1, 1.0, 'NEW')")
            .is_err(),
        "duplicate PK must be rejected"
    );
    assert!(
        rt.execute_query(
            "INSERT INTO items (id, org_id, score, code) VALUES (NULL, 1, 1.0, 'NULLPK')"
        )
        .is_err(),
        "NULL PK must be rejected"
    );
    // Non-indexed UNIQUE column `code` must still be enforced via SegmentUniqueKey fallback.
    assert!(
        rt.execute_query(
            "INSERT INTO items (id, org_id, score, code) VALUES (9999, 1, 1.0, 'C-1')"
        )
        .is_err(),
        "duplicate non-indexed UNIQUE code must be rejected"
    );
    // UPDATE to an existing PK must be rejected; updating own non-PK column succeeds.
    assert!(
        rt.execute_query("UPDATE items SET id = 2 WHERE id = 1")
            .is_err(),
        "UPDATE to duplicate PK must be rejected"
    );
    rt.execute_query("UPDATE items SET score = 999.5 WHERE id = 1")
        .expect("update own score");

    // Verify PairScalar composite range + DESC ordering + negative floats.
    let page = rt
        .execute_query(
            "SELECT id, score FROM items \
             WHERE org_id = 2 AND score BETWEEN -60.0 AND 1000.0 \
             ORDER BY score DESC, id ASC LIMIT 5",
        )
        .expect("composite range desc");
    assert_eq!(page.result.records.len(), 5);
    assert_eq!(page.result.records[0].get("id"), Some(&Value::BigInt(1)));
    assert_eq!(
        page.result.records[0].get("score"),
        Some(&Value::Float(999.5))
    );
    // Verify strictly non-increasing scores.
    let scores: Vec<f64> = page
        .result
        .records
        .iter()
        .map(|r| match r.get("score") {
            Some(Value::Float(f)) => *f,
            other => panic!("expected float, got {other:?}"),
        })
        .collect();
    assert!(scores.windows(2).all(|w| w[0] >= w[1]));

    // Verify non-unique 8-byte HASH index (promoted from Fixed8Unique -> Generic on
    // multi-posting collisions) returns all matching rows.
    let hash_rows = rt
        .execute_query("SELECT COUNT(*) AS c FROM items WHERE org_id = 2")
        .expect("hash lookup org_id=2");
    assert_eq!(
        hash_rows.result.records[0].get("c"),
        Some(&Value::Integer(60))
    );

    // Verify non-8-byte TEXT PRIMARY KEY uses Generic HashIndex and enforces uniqueness.
    rt.execute_query("CREATE TABLE tags (slug TEXT PRIMARY KEY, label TEXT)")
        .expect("create tags");
    rt.execute_query(
        "INSERT INTO tags (slug, label) VALUES ('short', 'a'), ('longer-slug-key', 'b')",
    )
    .expect("insert text pks");
    assert!(
        rt.execute_query("INSERT INTO tags (slug, label) VALUES ('short', 'dup')")
            .is_err(),
        "duplicate TEXT PK must be rejected"
    );
    let tag_hit = rt
        .execute_query("SELECT label FROM tags WHERE slug = 'short'")
        .expect("text pk lookup");
    assert_eq!(
        tag_hit.result.records[0].get("label"),
        Some(&Value::text("a"))
    );
}

/// Wave 5B #3: `GrowingSegment` homogeneous kind fast-path + mixed-kind
/// promotion, sequential single-insert flat append, `VACUUM FULL` resident
/// tombstone compaction, and compact `CdcBuffer` interning past the 256-string
/// overflow boundary.
#[test]
fn wave5b_growing_segment_homogeneous_kind_vacuum_compact_and_cdc_overflow() {
    use reddb_server::replication::cdc::{CdcBuffer, ChangeOperation};

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("wave5b_vacuum.rdb");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&db_path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("serverless profile")
            .with_durability_mode(DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0),
    )
    .expect("open serverless");

    rt.execute_query(
        "CREATE TABLE events (id BIGINT PRIMARY KEY, org_id BIGINT, score DOUBLE PRECISION)",
    )
    .expect("create events");
    rt.execute_query("CREATE INDEX idx_events_org_score ON events (org_id, score) USING BTREE")
        .expect("create composite");

    let vals: Vec<String> = (1..=1000i64)
        .map(|i| format!("({i}, {}, {:.1})", (i % 20) + 1, i as f64 * 0.5))
        .collect();
    rt.execute_query(&format!(
        "INSERT INTO events (id, org_id, score) VALUES {}",
        vals.join(", ")
    ))
    .expect("bulk insert 1000");

    // Post-bulk single-row INSERTs and UPDATEs stay intact and queryable.
    for i in 1001..=1025i64 {
        rt.execute_query(&format!(
            "INSERT INTO events (id, org_id, score) VALUES ({i}, 1, 5000.0)"
        ))
        .expect("single insert");
    }
    rt.execute_query("UPDATE events SET score = 9999.0 WHERE id = 10")
        .expect("single update");

    // Homogeneous kind fast path returns all table rows cleanly.
    let mgr = rt
        .db()
        .store()
        .get_collection("events")
        .expect("events mgr");
    assert!(mgr.get_by_kind("table").len() >= 1025);
    assert!(mgr.get_by_kind("graph_node").is_empty());

    // DELETE 80%+ and run VACUUM FULL: must physically compact tombstones in
    // memory as well as on disk (`reclaimable_bytes == 0`, `tombstone_count == 0`).
    rt.execute_query("DELETE FROM events WHERE id > 200")
        .expect("delete > 200");
    rt.execute_query("VACUUM FULL events")
        .expect("vacuum full events");

    let cnt = rt
        .execute_query("SELECT COUNT(*) AS c FROM events")
        .expect("count after vacuum");
    assert_eq!(cnt.result.records[0].get("c"), Some(&Value::Integer(200)));
    assert_eq!(
        mgr.stats().total_entities,
        200,
        "live entity count must be 200 after VACUUM FULL"
    );
    let check_updated = rt
        .execute_query("SELECT score FROM events WHERE id = 10")
        .expect("check surviving updated row");
    assert_eq!(
        check_updated.result.records[0].get("score"),
        Some(&Value::Float(9999.0))
    );

    // Promote homogeneous kind index to Mixed by inserting a GraphNode.
    let node = UnifiedEntity::graph_node(
        EntityId::new(0),
        "events",
        "EventNode",
        std::collections::HashMap::new(),
    );
    rt.db()
        .store()
        .insert_auto("events", node)
        .expect("insert node into events");
    assert_eq!(mgr.get_by_kind("table").len(), 200);
    assert_eq!(mgr.get_by_kind("graph_node").len(), 1);

    // Compact CdcBuffer round-trips > 300 distinct collection names (crossing
    // MAX_INTERNED_CDC_STRINGS = 256 overflow path) plus batch, columns, and KV.
    let cdc = CdcBuffer::new(1024);
    for i in 0..300usize {
        cdc.emit(
            ChangeOperation::Insert,
            &format!("col_{i}"),
            i as u64,
            "table",
        );
    }
    cdc.emit_with_columns(
        ChangeOperation::Update,
        "col_299",
        777,
        "table",
        Some(vec!["score".to_string()]),
    );
    cdc.emit_batch_same_collection(
        ChangeOperation::Insert,
        "col_0",
        "table",
        [10u64, 11, 12, 13, 14],
    );
    cdc.emit_kv(
        ChangeOperation::Update,
        "kv_overflow_col",
        "k1",
        888,
        None,
        Some(reddb_server::json::Value::String("v1".to_string())),
    );
    let polled = cdc.poll(0, 1024);
    assert_eq!(polled.len(), 300 + 1 + 5 + 1);
    assert_eq!(polled[0].collection, "col_0");
    assert_eq!(polled[299].collection, "col_299");
    assert_eq!(polled[300].collection, "col_299");
    assert_eq!(
        polled[300].changed_columns.as_deref(),
        Some(vec!["score".to_string()].as_slice())
    );
    assert_eq!(polled[301].entity_id, 10);
    assert_eq!(polled[305].entity_id, 14);
    assert_eq!(polled[306].entity_kind, "kv");
    assert_eq!(polled[306].kv.as_ref().map(|k| k.key.as_str()), Some("k1"));
}

/// Wave 6 #1: Embedded single-file `COPY ... FROM STDIN` (TEXT > 1 MiB overflow
/// recovery with `resident_covers_actions = true` + DROP/recreate + quoted/escaped
/// CSV with header), zero-clone bulk `DELETE` (`BulkStampXmax`) surviving cold
/// reopen BEFORE `VACUUM FULL`, and `VACUUM FULL` (`BulkDeleteEntityRecords` +
/// metadata-mirror compact) shrinking cleanly and surviving cold reopen.
#[test]
fn wave6_embedded_copy_overflow_csv_bulk_delete_and_compact_reopen() {
    use reddb_server::wire::postgres::{start_pg_wire_listener, PgWireConfig};
    use std::sync::Arc;
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("wave6_embedded_copy.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_bounded_disk_residency(false)
        .with_storage_profile(StorageDeployPreset::Embedded.selection())
        .expect("embedded profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
        .with_auto_checkpoint(0);

    {
        let rt = Arc::new(RedDBRuntime::with_options(opts.clone()).expect("open embedded"));
        rt.execute_query(
            "CREATE TABLE items (\
                id BIGINT PRIMARY KEY, \
                org_id BIGINT NOT NULL, \
                status TEXT NOT NULL, \
                score DOUBLE PRECISION NOT NULL, \
                note TEXT NOT NULL\
             )",
        )
        .expect("create items");
        rt.execute_query("CREATE INDEX idx_items_org_score ON items (org_id, score)")
            .expect("create composite btree");

        let tokio_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio rt");
        tokio_rt.block_on(async {
            let probe = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind probe");
            let addr = probe.local_addr().expect("local addr");
            drop(probe);

            let cfg = PgWireConfig {
                bind_addr: addr.to_string(),
                ..PgWireConfig::default()
            };
            let rt_srv = Arc::clone(&rt);
            let server_task = tokio::spawn(async move {
                let _ = start_pg_wire_listener(cfg, rt_srv).await;
            });
            tokio::time::sleep(std::time::Duration::from_millis(60)).await;

            let mut stream = tokio::net::TcpStream::connect(addr)
                .await
                .expect("connect pgwire");
            pg_write_startup(&mut stream).await;
            pg_read_until_ready(&mut stream).await;

            // 1. COPY TEXT 10,000 rows (> 1 MiB -> triggers embedded WAL overflow).
            pg_send_query_raw(
                &mut stream,
                "COPY items (id, org_id, status, score, note) FROM STDIN WITH (FORMAT text)",
            )
            .await;
            let (tag, _) = pg_read_frame(&mut stream).await;
            assert_eq!(tag, b'G', "expected CopyInResponse for TEXT");
            let pad = "x".repeat(96);
            let mut text_buf = String::with_capacity(1_400_000);
            for i in 1..=10_000i64 {
                text_buf.push_str(&format!(
                    "{i}\t{}\tactive\t{:.1}\t{pad}-{i}\n",
                    (i % 25) + 1,
                    (i % 100) as f64 + 0.5
                ));
            }
            for chunk in text_buf.as_bytes().chunks(32 * 1024) {
                pg_write_frame(&mut stream, b'd', chunk).await;
            }
            pg_write_frame(&mut stream, b'c', b"").await;
            stream.flush().await.expect("flush copy text");
            let frames = pg_read_until_ready(&mut stream).await;
            assert!(
                frames
                    .iter()
                    .any(|(t, b)| *t == b'C' && b.as_slice() == b"COPY 10000\0"),
                "expected COPY 10000 TEXT"
            );

            // 2. DROP + recreate + COPY CSV with HEADER, quoted fast-path & escaped quotes.
            pg_send_query_raw(&mut stream, "DROP TABLE items").await;
            pg_read_until_ready(&mut stream).await;
            pg_send_query_raw(
                &mut stream,
                "CREATE TABLE items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, status TEXT NOT NULL, score DOUBLE PRECISION NOT NULL, note TEXT NOT NULL)",
            )
            .await;
            pg_read_until_ready(&mut stream).await;
            pg_send_query_raw(
                &mut stream,
                "CREATE INDEX idx_items_org_score ON items (org_id, score)",
            )
            .await;
            pg_read_until_ready(&mut stream).await;

            pg_send_query_raw(
                &mut stream,
                "COPY items (id, org_id, status, score, note) FROM STDIN WITH (FORMAT csv, HEADER true)",
            )
            .await;
            let (tag, _) = pg_read_frame(&mut stream).await;
            assert_eq!(tag, b'G', "expected CopyInResponse for CSV");
            let mut csv_buf = String::from("id,org_id,status,score,note\n");
            for i in 1..=10_000i64 {
                if i == 7 {
                    csv_buf.push_str("7,8,\"open\",7.5,\"escaped \"\"quote\"\", comma\"\n");
                } else {
                    csv_buf.push_str(&format!(
                        "{i},{},\"open\",{:.1},\"note-{pad}-{i}\"\n",
                        (i % 25) + 1,
                        (i % 100) as f64 + 0.5
                    ));
                }
            }
            for chunk in csv_buf.as_bytes().chunks(32 * 1024) {
                pg_write_frame(&mut stream, b'd', chunk).await;
            }
            pg_write_frame(&mut stream, b'c', b"").await;
            stream.flush().await.expect("flush copy csv");
            let frames = pg_read_until_ready(&mut stream).await;
            assert!(
                frames
                    .iter()
                    .any(|(t, b)| *t == b'C' && b.as_slice() == b"COPY 10000\0"),
                "expected COPY 10000 CSV"
            );
            server_task.abort();
            let _ = server_task.await;
        });
        drop(tokio_rt);

        let escaped = rt
            .execute_query("SELECT note FROM items WHERE id = 7")
            .expect("select escaped csv row");
        assert_eq!(
            escaped.result.records[0].get("note"),
            Some(&Value::text("escaped \"quote\", comma"))
        );

        // 3. Zero-clone bulk DELETE > 8192 rows via BulkStampXmax (NO VACUUM yet).
        rt.execute_query("DELETE FROM items WHERE id > 1000")
            .expect("bulk delete 9000 rows");
        let after_del = rt
            .execute_query("SELECT COUNT(*) AS n FROM items")
            .expect("count after bulk delete");
        assert_eq!(
            after_del.result.records[0].get("n"),
            Some(&Value::Integer(1000))
        );
        // Composite BTree index must see zero deleted rows.
        let comp_check = rt
            .execute_query("SELECT COUNT(*) AS n FROM items WHERE org_id = 1 AND score >= 0.0")
            .expect("composite index after delete");
        assert_eq!(
            comp_check.result.records[0].get("n"),
            Some(&Value::Integer(40))
        );
    }

    // 4. Cold reopen BEFORE VACUUM FULL: BulkStampXmax WAL must replay cleanly!
    let size_before_vacuum = std::fs::metadata(&db_path).expect("meta before vac").len();
    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("reopen before vacuum");
        let cnt = rt
            .execute_query("SELECT COUNT(*) AS n FROM items")
            .expect("count after reopen");
        assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(1000)));
        let escaped = rt
            .execute_query("SELECT note FROM items WHERE id = 7")
            .expect("escaped row survives reopen");
        assert_eq!(
            escaped.result.records[0].get("note"),
            Some(&Value::text("escaped \"quote\", comma"))
        );
        rt.execute_query("VACUUM FULL")
            .expect("vacuum full embedded");
    }

    // 5. Cold reopen AFTER VACUUM FULL: shrunk cleanly & exact rows intact!
    let size_after_vacuum = std::fs::metadata(&db_path).expect("meta after vac").len();
    assert!(
        size_after_vacuum < size_before_vacuum,
        "embedded VACUUM FULL must shrink file: before={size_before_vacuum}, after={size_after_vacuum}"
    );
    let reopened = RedDBRuntime::with_options(opts).expect("reopen after vacuum");
    let cnt = reopened
        .execute_query("SELECT COUNT(*) AS n FROM items")
        .expect("count after vacuum reopen");
    assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(1000)));
}

/// Wave 6 #2: Non-empty table `COPY` hoisted unique-key check, monotonic `i64`
/// vs out-of-order intra-batch duplicate rejection, and composite BTree
/// indexing directly inside `index_entity_insert_columnar_batch`.
#[test]
fn wave6_copy_non_empty_unique_and_composite_btree_checks() {
    use reddb_server::wire::postgres::{start_pg_wire_listener, PgWireConfig};
    use std::sync::Arc;
    use tokio::io::AsyncWriteExt;

    let rt = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt"));
    rt.execute_query(
        "CREATE TABLE ledger (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL)",
    )
    .expect("create ledger");
    rt.execute_query("CREATE INDEX idx_ledger_org_score ON ledger (org_id, score)")
        .expect("create composite index");

    let vals: Vec<String> = (1..=500i64)
        .map(|i| format!("({i}, {}, {:.1})", (i % 10) + 1, i as f64))
        .collect();
    rt.execute_query(&format!(
        "INSERT INTO ledger (id, org_id, score) VALUES {}",
        vals.join(", ")
    ))
    .expect("seed 500");

    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio rt");
    tokio_rt.block_on(async {
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind probe");
        let addr = probe.local_addr().expect("local addr");
        drop(probe);

        let cfg = PgWireConfig {
            bind_addr: addr.to_string(),
            ..PgWireConfig::default()
        };
        let rt_srv = Arc::clone(&rt);
        let server_task = tokio::spawn(async move {
            let _ = start_pg_wire_listener(cfg, rt_srv).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;

        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("connect pgwire");
        pg_write_startup(&mut stream).await;
        pg_read_until_ready(&mut stream).await;

        // 1. Non-empty COPY with disjoint monotonic PKs (501..=1000) succeeds.
        pg_send_query_raw(
            &mut stream,
            "COPY ledger (id, org_id, score) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        let mut buf = String::new();
        for i in 501..=1000i64 {
            buf.push_str(&format!("{i}\t{}\t{:.1}\n", (i % 10) + 1, i as f64));
        }
        pg_write_frame(&mut stream, b'd', buf.as_bytes()).await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush copy 1");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames
                .iter()
                .any(|(t, b)| *t == b'C' && b.as_slice() == b"COPY 500\0"),
            "non-empty disjoint COPY must succeed"
        );

        // 2. Non-empty COPY colliding with existing PK (id = 42) must fail.
        pg_send_query_raw(
            &mut stream,
            "COPY ledger (id, org_id, score) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        pg_write_frame(&mut stream, b'd', b"1001\t1\t1.0\n42\t2\t2.0\n").await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush copy 2");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames.iter().any(|(t, _)| *t == b'E'),
            "existing PK collision in non-empty COPY must fail"
        );

        // 3. Out-of-order intra-batch duplicate PK must fail cleanly.
        pg_send_query_raw(
            &mut stream,
            "COPY ledger (id, org_id, score) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        pg_write_frame(
            &mut stream,
            b'd',
            b"1005\t1\t1.0\n1002\t2\t2.0\n1005\t3\t3.0\n",
        )
        .await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush copy 3");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames.iter().any(|(t, _)| *t == b'E'),
            "out-of-order intra-batch duplicate PK must fail"
        );
        server_task.abort();
    });

    let total = rt
        .execute_query("SELECT COUNT(*) AS n FROM ledger")
        .expect("count ledger");
    assert_eq!(
        total.result.records[0].get("n"),
        Some(&Value::Integer(1000))
    );
    // Composite BTree must return rows from BOTH the initial INSERT and the COPY.
    let comp = rt
        .execute_query("SELECT COUNT(*) AS n FROM ledger WHERE org_id = 1 AND score >= 400.0 AND score <= 600.0")
        .expect("composite range query");
    assert_eq!(comp.result.records[0].get("n"), Some(&Value::Integer(21)));
}

/// Wave 6 #3: Serverless (paged) bulk `DELETE > 8192` (`TableExclusive` RMW +
/// `reserve_table_bulk_write` mutual exclusion vs `SELECT ... FOR UPDATE`,
/// `BulkStampXmax` crash-reopen BEFORE `VACUUM FULL`, `VACUUM FULL` #1 shrink
/// with `free_already_retired_pages` + `superblock_slots_synced` + single-pass
/// stats, and clean no-op `VACUUM FULL` #2).
#[test]
fn wave6_paged_bulk_delete_for_update_exclusion_and_noop_vacuum_full() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("wave6_paged.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
        .with_auto_checkpoint(0);

    {
        use reddb_server::wire::postgres::{start_pg_wire_listener, PgWireConfig};
        use tokio::io::AsyncWriteExt;

        let rt = std::sync::Arc::new(RedDBRuntime::with_options(opts.clone()).expect("open paged"));
        rt.execute_query(
            "CREATE TABLE events (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, payload TEXT NOT NULL)",
        )
        .expect("create events");
        rt.execute_query("CREATE INDEX idx_events_org_score ON events (org_id, score)")
            .expect("create composite btree");

        let pad = "Z".repeat(120);
        for chunk in 0..18i64 {
            let mut sql = String::from("INSERT INTO events (id, org_id, score, payload) VALUES ");
            for j in 1..=500i64 {
                let id = chunk * 500 + j;
                if j > 1 {
                    sql.push_str(", ");
                }
                sql.push_str(&format!(
                    "({id}, {}, {:.1}, '{pad}-{id}')",
                    (id % 20) + 1,
                    (id % 100) as f64 + 0.5
                ));
            }
            rt.execute_query(&sql).expect("seed chunk");
        }
        rt.flush().expect("checkpoint seeded paged file");

        // Verify reserve_table_bulk_write blocks while a PGWire session holds SELECT * ... FOR UPDATE.
        let tokio_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio rt");
        tokio_rt.block_on(async {
            let probe = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind probe");
            let addr = probe.local_addr().expect("local addr");
            drop(probe);

            let cfg = PgWireConfig {
                bind_addr: addr.to_string(),
                ..PgWireConfig::default()
            };
            let rt_srv = std::sync::Arc::clone(&rt);
            let server_task = tokio::spawn(async move {
                let _ = start_pg_wire_listener(cfg, rt_srv).await;
            });
            tokio::time::sleep(std::time::Duration::from_millis(60)).await;

            let mut stream = tokio::net::TcpStream::connect(addr)
                .await
                .expect("connect pgwire");
            pg_write_startup(&mut stream).await;
            pg_read_until_ready(&mut stream).await;

            pg_send_query_raw(&mut stream, "BEGIN").await;
            pg_read_until_ready(&mut stream).await;
            pg_send_query_raw(
                &mut stream,
                "SELECT * FROM events WHERE id = 500 FOR UPDATE",
            )
            .await;
            let frames = pg_read_until_ready(&mut stream).await;
            assert!(
                !frames.iter().any(|(t, _)| *t == b'E'),
                "FOR UPDATE must succeed, got {:?}",
                frames
                    .iter()
                    .map(|(t, b)| (*t as char, String::from_utf8_lossy(b).into_owned()))
                    .collect::<Vec<_>>()
            );

            let rt_deleter = std::sync::Arc::clone(&rt);
            let del_done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let del_done_d = std::sync::Arc::clone(&del_done);
            let deleter = std::thread::spawn(move || {
                rt_deleter
                    .execute_query("DELETE FROM events WHERE id > 500")
                    .expect("bulk delete 8500 rows");
                del_done_d.store(true, std::sync::atomic::Ordering::Release);
            });
            tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            assert!(
                !del_done.load(std::sync::atomic::Ordering::Acquire),
                "bulk DELETE must wait for active SELECT * FOR UPDATE reservation"
            );

            pg_send_query_raw(&mut stream, "ROLLBACK").await;
            pg_read_until_ready(&mut stream).await;
            let _ = stream.shutdown().await;
            deleter.join().expect("deleter joined");
            assert!(del_done.load(std::sync::atomic::Ordering::Acquire));

            server_task.abort();
            let _ = server_task.await;
        });
        drop(tokio_rt);
    }

    // Reopen BEFORE VACUUM FULL: BulkStampXmax must replay all 8,500 tombstones!
    let size_before = std::fs::metadata(&db_path).expect("meta before").len();
    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("reopen before vac");
        let cnt = rt
            .execute_query("SELECT COUNT(*) AS n FROM events")
            .expect("count after reopen");
        assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(500)));

        // VACUUM FULL #1 shrinks physical file & leaves database cleanly packed.
        rt.execute_query("VACUUM FULL").expect("vacuum full #1");
        let size_after_1 = std::fs::metadata(&db_path).expect("meta after #1").len();
        assert!(
            size_after_1 < size_before,
            "paged VACUUM FULL #1 must shrink file: before={size_before}, after={size_after_1}"
        );

        // VACUUM FULL #2 (clean no-op) must keep exact rows & file size.
        rt.execute_query("VACUUM FULL").expect("vacuum full #2");
        let size_after_2 = std::fs::metadata(&db_path).expect("meta after #2").len();
        assert_eq!(
            size_after_2, size_after_1,
            "no-op VACUUM FULL #2 must not grow or rewrite packed file"
        );
        // `red.query.stats_catalog` must never record self-referential stats
        // about itself or `red.cache.blob_l2` (which would cause an infinite
        // stats <-> result-cache-epoch rewrite loop on every VACUUM FULL).
        if let Some(stats_mgr) = rt.db().store().get_collection("red.query.stats_catalog") {
            let self_rows = stats_mgr.query_all(|e| {
                e.data
                    .as_row()
                    .and_then(|r| r.get_field("table"))
                    .is_some_and(|v| {
                        matches!(
                            v,
                            Value::Text(s)
                                if s.as_ref() == "red.query.stats_catalog"
                                    || s.as_ref() == "red.cache.blob_l2"
                        )
                    })
            });
            assert!(
                self_rows.is_empty(),
                "stats_catalog must not persist self-referential or blob_l2 stats rows"
            );
        }

        // Mutating after a clean VACUUM FULL MUST invalidate the clean flag so
        // subsequent bloat + VACUUM FULL #3 compacts normally instead of skipping.
        let pad2 = "Q".repeat(200);
        for chunk in 0..4i64 {
            let mut sql = String::from("INSERT INTO events (id, org_id, score, payload) VALUES ");
            for j in 1..=250i64 {
                let id = 20_000 + chunk * 250 + j;
                if j > 1 {
                    sql.push_str(", ");
                }
                sql.push_str(&format!("({id}, 1, 1.0, '{pad2}-{id}')"));
            }
            rt.execute_query(&sql).expect("re-bloat chunk");
        }
        rt.flush().expect("checkpoint re-bloat");
        let size_rebloated = std::fs::metadata(&db_path).expect("meta rebloat").len();
        assert!(size_rebloated > size_after_2);
        rt.execute_query("DELETE FROM events WHERE id >= 20000")
            .expect("delete re-bloat");
        rt.execute_query("VACUUM FULL").expect("vacuum full #3");
        let size_after_3 = std::fs::metadata(&db_path).expect("meta after #3").len();
        assert!(
            size_after_3 < size_rebloated,
            "VACUUM FULL #3 after new writes must still shrink: rebloated={size_rebloated}, after={size_after_3}"
        );
    }

    let reopened = RedDBRuntime::with_options(opts).expect("reopen after vac #2");
    let cnt = reopened
        .execute_query("SELECT COUNT(*) AS n FROM events")
        .expect("count after vac #2");
    assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(500)));
    let comp = reopened
        .execute_query("SELECT COUNT(*) AS n FROM events WHERE org_id = 1 AND score >= 0.0")
        .expect("composite check after reopen");
    assert_eq!(comp.result.records[0].get("n"), Some(&Value::Integer(25)));
}

/// Wave 6 #4: `ContextIndex` lock-free fast gate + `StoreBlobCacheL2::has_namespace`
/// synopsis invalidation consistency across writes and cold reopen.
#[test]
fn wave6_context_index_fast_gate_and_blob_l2_synopsis() {
    use reddb_server::storage::cache::blob::{BlobCache, BlobCacheConfig, BlobCachePut};

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("wave6_cache_ctx.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_storage_profile(StorageDeployPreset::Embedded.selection())
        .expect("embedded profile");

    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("open");
        let store = rt.db().store();
        let ctx = store.context_index();
        assert!(!ctx.is_collection_enabled("docs"));
        ctx.set_collection_enabled("docs", true);
        assert!(ctx.is_collection_enabled("docs"));
        let ent = UnifiedEntity::table_row(
            EntityId::new(100),
            "docs",
            1,
            vec![Value::text("hello world rust")],
        );
        ctx.index_entity("docs", &ent);
        ctx.remove_entity(EntityId::new(100));

        let cache = BlobCache::open_with_internal_l2(
            BlobCacheConfig::default(),
            std::sync::Arc::clone(&store),
        )
        .expect("open internal l2 blob cache");
        assert!(!cache.invalidate_namespace("ns_alpha"));
        cache
            .put("ns_alpha", "k1", BlobCachePut::new(b"payload-1".to_vec()))
            .expect("put alpha");
        assert_eq!(
            cache.get("ns_alpha", "k1").map(|h| h.value().to_vec()),
            Some(b"payload-1".to_vec())
        );
        assert!(cache.invalidate_namespace("ns_alpha"));
        assert!(cache.get("ns_alpha", "k1").is_none());

        cache
            .put("ns_persist", "k2", BlobCachePut::new(b"payload-2".to_vec()))
            .expect("put persist");
        assert_eq!(
            cache.get("ns_persist", "k2").map(|h| h.value().to_vec()),
            Some(b"payload-2".to_vec())
        );
    }

    // Reopen and verify L2 synopsis rebuilds accurately from persisted rows.
    let reopened = RedDBRuntime::with_options(opts).expect("reopen");
    let cache = BlobCache::open_with_internal_l2(BlobCacheConfig::default(), reopened.db().store())
        .expect("reopen internal l2");
    assert_eq!(
        cache.get("ns_persist", "k2").map(|h| h.value().to_vec()),
        Some(b"payload-2".to_vec())
    );
    assert!(!cache.invalidate_namespace("ns_alpha"));
    assert!(cache.invalidate_namespace("ns_persist"));
    assert!(cache.get("ns_persist", "k2").is_none());
}

/// Wave 6 #5 (Bug regression): Disk-resident / paged unique `HashIndex` MUST
/// still reject duplicate primary keys on BOTH single-row `INSERT` AND
/// `COPY ... FROM STDIN` (catching the bug where `HashIndex::contains_key`
/// only inspected in-memory `entries` and skipped `paged` keys).
#[test]
fn wave6_paged_unique_index_catches_duplicates_in_single_row_and_copy() {
    use reddb_server::wire::postgres::{start_pg_wire_listener, PgWireConfig};
    use std::sync::Arc;
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("wave6_paged_unique.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless profile")
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
        .with_memory_budget(32 * 1024 * 1024)
        .with_auto_checkpoint(0);

    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("open paged bounded");
        rt.execute_query("CREATE TABLE accounts (id BIGINT PRIMARY KEY, name TEXT NOT NULL)")
            .expect("create accounts");
        let vals: Vec<String> = (1..=300i64).map(|i| format!("({i}, 'user-{i}')")).collect();
        rt.execute_query(&format!(
            "INSERT INTO accounts (id, name) VALUES {}",
            vals.join(", ")
        ))
        .expect("seed accounts");
        rt.flush()
            .expect("checkpoint to paged btree + paged hash index");
    }

    // Reopen cold under bounded residency so PK lookups hit the paged index.
    let rt = Arc::new(RedDBRuntime::with_options(opts).expect("reopen paged bounded"));

    // 1. Single-row INSERT colliding with paged PK must fail cleanly.
    let dup_single = rt.execute_query("INSERT INTO accounts (id, name) VALUES (42, 'dup')");
    assert!(
        dup_single.is_err(),
        "single-row INSERT must reject duplicate against paged unique index"
    );

    // 2. Single-row INSERT with fresh PK must succeed.
    rt.execute_query("INSERT INTO accounts (id, name) VALUES (301, 'fresh')")
        .expect("fresh single-row INSERT must succeed");

    // 3. PGWire COPY colliding with paged PK must fail cleanly.
    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio rt");
    tokio_rt.block_on(async {
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind probe");
        let addr = probe.local_addr().expect("local addr");
        drop(probe);

        let cfg = PgWireConfig {
            bind_addr: addr.to_string(),
            ..PgWireConfig::default()
        };
        let rt_srv = Arc::clone(&rt);
        let server_task = tokio::spawn(async move {
            let _ = start_pg_wire_listener(cfg, rt_srv).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;

        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("connect pgwire");
        pg_write_startup(&mut stream).await;
        pg_read_until_ready(&mut stream).await;

        pg_send_query_raw(
            &mut stream,
            "COPY accounts (id, name) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        pg_write_frame(&mut stream, b'd', b"400\tok\n42\tdup-in-copy\n").await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush dup copy");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames.iter().any(|(t, _)| *t == b'E'),
            "COPY must reject duplicate against paged unique index"
        );

        // Fresh disjoint COPY succeeds.
        pg_send_query_raw(
            &mut stream,
            "COPY accounts (id, name) FROM STDIN WITH (FORMAT text)",
        )
        .await;
        assert_eq!(pg_read_frame(&mut stream).await.0, b'G');
        pg_write_frame(&mut stream, b'd', b"401\tok1\n402\tok2\n").await;
        pg_write_frame(&mut stream, b'c', b"").await;
        stream.flush().await.expect("flush fresh copy");
        let frames = pg_read_until_ready(&mut stream).await;
        assert!(
            frames
                .iter()
                .any(|(t, b)| *t == b'C' && b.as_slice() == b"COPY 2\0"),
            "fresh disjoint COPY on paged unique index must succeed"
        );
        server_task.abort();
    });

    let cnt = rt
        .execute_query("SELECT COUNT(*) AS n FROM accounts")
        .expect("count accounts");
    assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(303)));
}
