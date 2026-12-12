//! Adversarial-input fixtures shared by panic-safety property tests and fuzz seeds.

fn from_table(
    table: &'static str,
    extra: Vec<(&'static str, String)>,
) -> Vec<(&'static str, String)> {
    table
        .lines()
        .filter_map(|line| {
            let (name, input) = line.trim_start().split_once(" | ")?;
            Some((name, input.to_string()))
        })
        .chain(extra)
        .collect()
}

pub fn adversarial_inputs() -> Vec<(&'static str, String)> {
    from_table(
        "unbalanced_parens | SELECT (((1 FROM t
         dangling_comma | SELECT a, b, FROM t
         missing_from | SELECT x WHERE y = 1
         eof_mid_stmt | SELECT * FROM
         garbage_bytes | @#$%^&*()_+|}{:?><
         leading_number_ident | SELECT 1abc FROM t",
        vec![
            ("empty", String::new()),
            ("only_whitespace", "    \n\t  ".to_string()),
            (
                "invalid_escape_in_string",
                r"SELECT '\\xff' FROM t".to_string(),
            ),
            ("nul_byte", "SELECT * FROM t\0".to_string()),
            (
                "deep_parens_50",
                format!("SELECT {}1{} FROM t", "(".repeat(50), ")".repeat(50)),
            ),
            (
                "deep_parens_500",
                format!("SELECT {}1{} FROM t", "(".repeat(500), ")".repeat(500)),
            ),
            (
                "deep_not_chain",
                format!("SELECT * FROM t WHERE {} a = 1", "NOT ".repeat(500)),
            ),
            (
                "long_identifier",
                format!("SELECT * FROM {}", "x".repeat(10_000)),
            ),
            ("oversized_input", "a".repeat(2 * 1024 * 1024)),
            (
                "very_long_string_lit",
                format!("SELECT '{}' FROM t", "x".repeat(100_000)),
            ),
        ],
    )
}

pub fn timeseries_adversarial_inputs() -> Vec<(&'static str, String)> {
    from_table(
        "ts_eof_after_create | CREATE TIMESERIES
         ts_eof_after_name | CREATE TIMESERIES m1
         ts_retention_no_value | CREATE TIMESERIES m1 RETENTION
         ts_retention_negative | CREATE TIMESERIES m1 RETENTION -90 d
         ts_retention_unknown_unit | CREATE TIMESERIES m1 RETENTION 90 fortnights
         ts_retention_zero | CREATE TIMESERIES m1 RETENTION 0 d
         ts_chunk_size_negative | CREATE TIMESERIES m1 CHUNK_SIZE -1
         ts_downsample_dangling_comma | CREATE TIMESERIES m1 DOWNSAMPLE 1h:5m:avg,
         ts_downsample_bad_aggregation_separator | CREATE TIMESERIES m1 DOWNSAMPLE 1h-5m-avg
         ht_eof_after_create | CREATE HYPERTABLE
         ht_missing_time_column | CREATE HYPERTABLE metrics CHUNK_INTERVAL '1d'
         ht_missing_chunk_interval | CREATE HYPERTABLE metrics TIME_COLUMN ts
         ht_chunk_interval_long_form | CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1 day'
         ht_chunk_interval_negative | CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '-1d'
         ht_chunk_interval_unknown_unit | CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1y'
         ht_chunk_interval_bare_int | CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL 86400
         ht_ttl_unknown_unit | CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '1 fortnight'
         cagg_eof_after_view | CREATE MATERIALIZED VIEW
         cagg_missing_as | CREATE MATERIALIZED VIEW mv SELECT 1 FROM t
         cagg_garbage_body | CREATE MATERIALIZED VIEW mv AS @#$%",
        vec![
            (
                "ht_nul_byte",
                "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d'\0".to_string(),
            ),
            (
                "ht_oversized_body",
                format!(
                    "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d' {}",
                    "TTL '1d' ".repeat(2_000)
                ),
            ),
            (
                "ht_deep_paren_after_name",
                format!(
                    "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL {}'1d'{}",
                    "(".repeat(50),
                    ")".repeat(50)
                ),
            ),
        ],
    )
}

pub fn migration_adversarial_inputs() -> Vec<(&'static str, String)> {
    from_table(
        "migration_eof_after_create | CREATE MIGRATION
         migration_eof_after_name | CREATE MIGRATION m1
         migration_eof_after_depends | CREATE MIGRATION m1 DEPENDS ON
         migration_dangling_depends_comma | CREATE MIGRATION m1 DEPENDS ON a, AS CREATE TABLE t (id INTEGER)
         migration_apply_eof | APPLY MIGRATION
         migration_rollback_eof | ROLLBACK MIGRATION
         migration_explain_eof | EXPLAIN MIGRATION
         migration_apply_for_no_tenant | APPLY MIGRATION m1 FOR
         migration_garbage | CREATE MIGRATION @#$%",
        vec![
            (
                "migration_nul_byte",
                "CREATE MIGRATION m1 AS CREATE TABLE t (id INTEGER)\0".to_string(),
            ),
            (
                "migration_long_name",
                format!(
                    "CREATE MIGRATION {} AS CREATE TABLE t (id INTEGER)",
                    "m".repeat(10_000)
                ),
            ),
            (
                "migration_deep_paren_body",
                format!(
                    "CREATE MIGRATION m1 AS SELECT {}1{} FROM t",
                    "(".repeat(500),
                    ")".repeat(500)
                ),
            ),
            (
                "migration_oversized_body",
                format!("CREATE MIGRATION m1 AS {}", "a".repeat(2 * 1024 * 1024)),
            ),
        ],
    )
}

pub fn geo_adversarial_inputs() -> Vec<(&'static str, String)> {
    from_table(
        "geo_eof_after_search_spatial | SEARCH SPATIAL
         geo_eof_after_radius | SEARCH SPATIAL RADIUS
         geo_eof_after_nearest | SEARCH SPATIAL NEAREST 0.0 0.0 K
         geo_eof_after_bbox | SEARCH SPATIAL BBOX 0.0 0.0
         geo_lat_91_out_of_range | SEARCH SPATIAL RADIUS 91.0 0.0 10.0 COLLECTION c COLUMN col
         geo_lon_181_out_of_range | SEARCH SPATIAL RADIUS 0.0 181.0 10.0 COLLECTION c COLUMN col
         geo_nearest_lat_neg91 | SEARCH SPATIAL NEAREST -91.0 0.0 K 5 COLLECTION c COLUMN col
         geo_nearest_lon_neg181 | SEARCH SPATIAL NEAREST 0.0 -181.0 K 5 COLLECTION c COLUMN col
         geo_radius_negative | SEARCH SPATIAL RADIUS 0.0 0.0 -10.0 COLLECTION c COLUMN col
         geo_radius_zero | SEARCH SPATIAL RADIUS 0.0 0.0 0.0 COLLECTION c COLUMN col
         geo_nearest_k_zero | SEARCH SPATIAL NEAREST 0.0 0.0 K 0 COLLECTION c COLUMN col
         geo_nearest_k_negative | SEARCH SPATIAL NEAREST 0.0 0.0 K -1 COLLECTION c COLUMN col
         geo_radius_nan_literal | SEARCH SPATIAL RADIUS NaN NaN 10.0 COLLECTION c COLUMN col
         geo_radius_infinity_literal | SEARCH SPATIAL RADIUS Infinity 0.0 10.0 COLLECTION c COLUMN col
         geo_radius_missing_collection_kw | SEARCH SPATIAL RADIUS 0.0 0.0 10.0 sites COLUMN col
         geo_radius_missing_column_kw | SEARCH SPATIAL RADIUS 0.0 0.0 10.0 COLLECTION sites col
         geo_nearest_missing_k_kw | SEARCH SPATIAL NEAREST 0.0 0.0 5 COLLECTION sites COLUMN col
         geo_unknown_subcommand | SEARCH SPATIAL POLYGON 0.0 0.0 COLLECTION c COLUMN col
         geo_rtree_no_columns | CREATE INDEX gix ON sites () USING RTREE
         geo_rtree_unknown_method | CREATE INDEX gix ON sites (location) USING WRONGTREE
         geo_distance_no_args | SELECT GEO_DISTANCE() FROM t
         geo_haversine_dangling_comma | SELECT HAVERSINE(0.0, 0.0, 1.0,) FROM t
         geo_garbage_after_radius | SEARCH SPATIAL RADIUS @#$% COLLECTION c COLUMN col",
        vec![
            (
                "geo_nul_byte",
                "SEARCH SPATIAL RADIUS 0.0 0.0 10.0 COLLECTION c COLUMN col\0".to_string(),
            ),
            (
                "geo_radius_oversized",
                format!(
                    "SEARCH SPATIAL RADIUS 0.0 0.0 10.0 COLLECTION {} COLUMN col",
                    "c".repeat(10_000)
                ),
            ),
        ],
    )
}

pub fn graph_dsl_adversarial_inputs() -> Vec<(&'static str, String)> {
    from_table(
        "graph_match_eof | MATCH
         graph_match_open_paren_eof | MATCH (
         graph_match_open_alias_eof | MATCH (a
         graph_match_no_return | MATCH (a)-[r]->(b)
         graph_match_unbalanced_bracket | MATCH (a)-[r:KNOWS->(b) RETURN a
         graph_match_unbalanced_brace | MATCH (a {name: 'x') RETURN a
         graph_match_dangling_props_comma | MATCH (a:person {name: 'x',}) RETURN a
         graph_match_dangling_return_comma | MATCH (a)-[r]->(b) RETURN a,
         graph_match_bad_var_length | MATCH (a)-[r*1..]->(b) RETURN a
         graph_match_var_length_no_max | MATCH (a)-[r*..3]->(b) RETURN a
         graph_match_garbage | MATCH @#$%
         graph_path_eof | PATH
         graph_path_no_to | PATH FROM host('x')
         graph_path_garbage_via | PATH FROM host('a') TO host('b') VIA @#$%
         graph_cmd_eof | GRAPH
         graph_cmd_unknown_subcmd | GRAPH NONESUCH
         graph_neighborhood_no_src | GRAPH NEIGHBORHOOD
         graph_shortest_path_no_to | GRAPH SHORTEST_PATH 'a'
         graph_traverse_garbage_strategy | GRAPH TRAVERSE 'a' STRATEGY
         graph_create_node_attempt | CREATE NODE (a:person {name: 'x'})
         graph_create_edge_attempt | CREATE EDGE (a)-[:KNOWS]->(b)",
        vec![
            (
                "graph_match_nul_byte",
                "MATCH (a)-[r]->(b) RETURN a\0".to_string(),
            ),
            (
                "graph_match_deep_chain",
                format!("MATCH (a){} RETURN a", "-[]->(x)".repeat(200)),
            ),
            (
                "graph_match_long_alias",
                format!("MATCH ({}) RETURN a", "a".repeat(10_000)),
            ),
            (
                "graph_match_oversized",
                format!("MATCH (a) RETURN a {}", " ".repeat(2 * 1024 * 1024)),
            ),
        ],
    )
}

pub fn queue_adversarial_inputs() -> Vec<(&'static str, String)> {
    from_table(
        "queue_create_eof_after_keyword | CREATE QUEUE
         queue_create_missing_name | CREATE QUEUE MAX_SIZE 100
         queue_create_max_size_negative | CREATE QUEUE q MAX_SIZE -1
         queue_create_max_size_zero | CREATE QUEUE q MAX_SIZE 0
         queue_create_max_size_non_numeric | CREATE QUEUE q MAX_SIZE forever
         queue_create_max_size_eof | CREATE QUEUE q MAX_SIZE
         queue_create_max_size_overflow | CREATE QUEUE q MAX_SIZE 99999999999999999999
         queue_create_dangling_with | CREATE QUEUE q WITH
         queue_create_with_ttl_no_value | CREATE QUEUE q WITH TTL
         queue_create_with_dlq_no_name | CREATE QUEUE q WITH DLQ
         queue_push_eof | QUEUE PUSH
         queue_push_missing_payload | QUEUE PUSH q
         queue_push_unterminated_string | QUEUE PUSH q 'no closing
         queue_push_unbalanced_json | QUEUE PUSH q {job: 'hello'
         queue_push_priority_no_value | QUEUE PUSH q 'x' PRIORITY
         queue_pop_eof | QUEUE POP
         queue_pop_count_no_value | QUEUE POP q COUNT
         queue_group_create_eof | QUEUE GROUP CREATE
         queue_group_create_missing_group | QUEUE GROUP CREATE q
         queue_read_missing_group_keyword | QUEUE READ q workers
         queue_read_missing_consumer_name | QUEUE READ q GROUP g CONSUMER
         queue_claim_missing_min_idle | QUEUE CLAIM q GROUP g CONSUMER c
         queue_claim_min_idle_non_numeric | QUEUE CLAIM q GROUP g CONSUMER c MIN_IDLE forever
         queue_ack_missing_message_id | QUEUE ACK q GROUP g
         queue_unknown_subcommand | QUEUE FROBNICATE q
         queue_garbage_after_keyword | QUEUE @#$%",
        vec![
            ("queue_nul_byte", "CREATE QUEUE q\0".to_string()),
            (
                "queue_push_oversized_string_payload",
                format!("QUEUE PUSH q '{}'", "x".repeat(2 * 1024 * 1024)),
            ),
            (
                "queue_push_oversized_input",
                format!("QUEUE PUSH q {}", "x".repeat(2 * 1024 * 1024)),
            ),
            (
                "queue_long_name",
                format!("CREATE QUEUE {}", "q".repeat(10_000)),
            ),
        ],
    )
}

pub fn ask_adversarial_inputs() -> Vec<(&'static str, String)> {
    from_table(
        "ask_eof_after_keyword | ASK
         ask_eof_after_question | ASK 'why?'
         ask_missing_question | ASK USING openai
         ask_unterminated_string | ASK 'open question without closing quote
         ask_using_no_provider | ASK 'q' USING
         ask_model_no_string | ASK 'q' MODEL
         ask_model_unquoted_ident | ASK 'q' MODEL gpt4
         ask_depth_no_int | ASK 'q' DEPTH
         ask_depth_negative | ASK 'q' DEPTH -1
         ask_limit_garbage | ASK 'q' LIMIT @#$%
         ask_collection_no_ident | ASK 'q' COLLECTION
         ask_more_than_five_clauses | ASK 'q' USING a MODEL 'm' DEPTH 1 LIMIT 2 COLLECTION c USING b
         ask_unicode_question | ASK '雪花飘落 ❄ ε≈μ' USING openai
         ask_garbage_payload | ASK @#$%
         search_context_eof | SEARCH CONTEXT
         search_context_missing_string | SEARCH CONTEXT FIELD x
         search_context_unterminated_string | SEARCH CONTEXT 'open
         search_context_field_no_ident | SEARCH CONTEXT 'q' FIELD
         search_context_collection_no_ident | SEARCH CONTEXT 'q' COLLECTION",
        vec![
            (
                "ask_zero_width_unicode",
                "ASK '\u{200b}\u{feff}q' USING openai".to_string(),
            ),
            (
                "ask_nul_byte_in_question",
                "ASK 'q\0nul' USING openai".to_string(),
            ),
            (
                "ask_oversized_question",
                format!("ASK '{}'", "x".repeat(100_000)),
            ),
            (
                "search_context_oversized_query",
                format!("SEARCH CONTEXT '{}'", "x".repeat(100_000)),
            ),
        ],
    )
}

pub fn vector_search_adversarial_inputs() -> Vec<(&'static str, String)> {
    let dims_4096: Vec<String> = (0..4096)
        .map(|i| format!("{:.4}", i as f32 / 4096.0))
        .collect();
    let dims_50k: Vec<&str> = vec!["0.1"; 50_000];
    from_table(
        "vector_eof_after_lbracket | SEARCH SIMILAR [
         vector_unterminated_literal | SEARCH SIMILAR [0.1, 0.2 COLLECTION c
         vector_dangling_comma | SEARCH SIMILAR [0.1, 0.2,] COLLECTION c
         vector_empty_literal | VECTOR SEARCH e SIMILAR TO [] LIMIT 5
         vector_garbage_in_literal | SEARCH SIMILAR [0.1, @#$, 0.3] COLLECTION c
         vector_nan_in_literal | SEARCH SIMILAR [0.1, NaN, 0.3] COLLECTION c
         vector_inf_in_literal | SEARCH SIMILAR [0.1, Infinity, 0.3] COLLECTION c
         vector_neg_inf_in_literal | SEARCH SIMILAR [-Infinity, 0.0] COLLECTION c
         vector_huge_float | SEARCH SIMILAR [1e308, -1e308] COLLECTION c
         vector_too_huge_float | SEARCH SIMILAR [1e500] COLLECTION c
         similar_eof | SEARCH SIMILAR
         similar_no_collection | SEARCH SIMILAR [0.1, 0.2]
         similar_no_collection_name | SEARCH SIMILAR [0.1] COLLECTION
         similar_text_no_string | SEARCH SIMILAR TEXT COLLECTION c
         similar_unterminated_text | SEARCH SIMILAR TEXT 'unterminated COLLECTION c
         auto_embed_eof_after_keyword | INSERT INTO t (a) VALUES ('x') WITH AUTO EMBED
         auto_embed_empty_field_list | INSERT INTO t (a) VALUES ('x') WITH AUTO EMBED ()
         auto_embed_dangling_comma | INSERT INTO t (a, b) VALUES ('x', 'y') WITH AUTO EMBED (a, b,)
         auto_embed_using_no_provider | INSERT INTO t (a) VALUES ('x') WITH AUTO EMBED (a) USING
         auto_embed_model_no_string | INSERT INTO t (a) VALUES ('x') WITH AUTO EMBED (a) USING openai MODEL
         hybrid_no_fusion | HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] LIMIT 10
         hybrid_no_vector_search | HYBRID FROM hosts FUSION RERANK
         hybrid_unknown_fusion | HYBRID FROM hosts VECTOR SEARCH e SIMILAR TO [0.1] FUSION GLORP LIMIT 10
         hybrid_search_neither_set | SEARCH HYBRID COLLECTION c LIMIT 10",
        vec![
            (
                "vector_huge_dim_4096",
                format!(
                    "SEARCH SIMILAR [{}] COLLECTION big LIMIT 5",
                    dims_4096.join(", ")
                ),
            ),
            (
                "vector_silly_dim_50000_under_limit",
                format!("SEARCH SIMILAR [{}] COLLECTION big", dims_50k.join(",")),
            ),
        ],
    )
}

pub fn probabilistic_adversarial_inputs() -> Vec<(&'static str, String)> {
    from_table(
        "prob_create_eof_after_keyword | CREATE
         prob_create_hll_no_name | CREATE HLL
         prob_create_sketch_no_name | CREATE SKETCH
         prob_create_filter_no_name | CREATE FILTER
         prob_create_unknown_kind | CREATE BLOOM b1
         prob_create_hll_dangling_if | CREATE HLL IF NOT EXISTS
         prob_filter_capacity_no_value | CREATE FILTER f1 CAPACITY
         prob_filter_capacity_negative | CREATE FILTER f1 CAPACITY -1
         prob_filter_capacity_zero | CREATE FILTER f1 CAPACITY 0
         prob_filter_capacity_non_numeric | CREATE FILTER f1 CAPACITY many
         prob_filter_capacity_overflow | CREATE FILTER f1 CAPACITY 99999999999999999999
         prob_sketch_width_no_value | CREATE SKETCH s1 WIDTH
         prob_sketch_width_negative | CREATE SKETCH s1 WIDTH -1
         prob_sketch_width_zero | CREATE SKETCH s1 WIDTH 0
         prob_sketch_depth_no_value | CREATE SKETCH s1 DEPTH
         prob_sketch_depth_negative | CREATE SKETCH s1 DEPTH -1
         prob_sketch_depth_zero | CREATE SKETCH s1 DEPTH 0
         prob_sketch_width_then_depth | CREATE SKETCH s1 WIDTH 100 DEPTH 5
         prob_hll_eof_after_keyword | HLL
         prob_hll_unknown_subcmd | HLL FROBNICATE x
         prob_hll_add_no_name | HLL ADD
         prob_hll_add_no_payload | HLL ADD visitors
         prob_hll_add_unterminated_string | HLL ADD visitors 'open
         prob_hll_count_no_name | HLL COUNT
         prob_hll_merge_no_dest | HLL MERGE
         prob_sketch_eof_after_keyword | SKETCH
         prob_sketch_add_no_name | SKETCH ADD
         prob_sketch_add_no_element | SKETCH ADD events
         prob_sketch_add_unquoted_element | SKETCH ADD events bareword
         prob_sketch_add_negative_count | SKETCH ADD events 'click' -1
         prob_sketch_count_no_element | SKETCH COUNT events
         prob_filter_eof_after_keyword | FILTER
         prob_filter_add_no_name | FILTER ADD
         prob_filter_add_no_element | FILTER ADD seen
         prob_filter_check_no_element | FILTER CHECK seen
         prob_filter_delete_no_element | FILTER DELETE seen
         prob_filter_count_no_name | FILTER COUNT
         prob_filter_check_unquoted_element | FILTER CHECK seen bareword
         prob_drop_eof | DROP
         prob_drop_unknown_kind | DROP BLOOM b1
         prob_drop_hll_dangling_if | DROP HLL IF EXISTS
         prob_garbage_after_filter_kw | FILTER @#$%
         prob_unicode_in_element | FILTER ADD seen '雪 ❄ ε≈μ'",
        vec![
            ("prob_nul_byte_after_create", "CREATE HLL h1\0".to_string()),
            (
                "prob_zero_width_in_element",
                "HLL ADD visitors '\u{200b}\u{feff}user'".to_string(),
            ),
            (
                "prob_long_hll_name",
                format!("CREATE HLL {}", "h".repeat(10_000)),
            ),
            (
                "prob_filter_capacity_oversized",
                format!("CREATE FILTER f1 CAPACITY 1{}", "0".repeat(10_000)),
            ),
            (
                "prob_hll_add_oversized_payload",
                format!("HLL ADD visitors '{}'", "x".repeat(2 * 1024 * 1024)),
            ),
            (
                "prob_hll_add_many_elements",
                format!("HLL ADD visitors {}", vec!["'x'"; 5_000].join(" ")),
            ),
        ],
    )
}

pub fn subquery_adversarial_inputs() -> Vec<(&'static str, String)> {
    from_table(
        "subq_in_eof_after_lparen | SELECT * FROM t WHERE id IN (
         subq_in_select_eof_in_inner | SELECT * FROM t WHERE id IN (SELECT
         subq_in_unbalanced_paren | SELECT * FROM t WHERE id IN (SELECT id FROM u
         subq_in_dangling_comma_inner | SELECT * FROM t WHERE id IN (SELECT id, FROM u)
         subq_not_in_subquery | SELECT * FROM t WHERE id NOT IN (SELECT id FROM u)
         subq_exists_eof_after_keyword | SELECT * FROM t WHERE EXISTS
         subq_exists_no_paren | SELECT * FROM t WHERE EXISTS SELECT id FROM u
         subq_exists_inner_garbage | SELECT * FROM t WHERE EXISTS (@#$%)
         subq_not_exists_subquery | SELECT * FROM t WHERE NOT EXISTS (SELECT id FROM u)
         subq_scalar_eq_eof | SELECT * FROM t WHERE x = (SELECT
         subq_scalar_eq_unterminated | SELECT * FROM t WHERE x = (SELECT y FROM u
         subq_scalar_lt_subquery | SELECT * FROM t WHERE x < (SELECT MAX(y) FROM u)
         subq_from_eof_after_lparen | SELECT * FROM (
         subq_from_inner_not_select | SELECT * FROM (DELETE FROM t) AS x
         subq_from_no_alias | SELECT * FROM (SELECT id FROM t)
         subq_from_alias_no_as | SELECT * FROM (SELECT id FROM t) sub
         subq_from_unterminated | SELECT * FROM (SELECT id FROM t AS sub
         subq_from_double_subquery | SELECT * FROM ((SELECT id FROM t) AS inner_q) AS outer_q
         subq_correlated_outer_dot_col | SELECT * FROM users u WHERE u.id IN (SELECT user_id FROM orders o WHERE o.user_id = u.id)
         subq_correlated_dangling_dot | SELECT * FROM users u WHERE u.id IN (SELECT user_id FROM orders o WHERE o. = u.id)
         subq_garbage_after_in | SELECT * FROM t WHERE id IN @#$%",
        vec![
            (
                "subq_nul_byte_inside_inner",
                "SELECT * FROM t WHERE id IN (SELECT id FROM u\0)".to_string(),
            ),
            (
                "subq_deeply_nested_select_50",
                format!(
                    "SELECT * FROM t WHERE x = {}1{}",
                    "(SELECT x FROM t WHERE x = ".repeat(50),
                    ")".repeat(50)
                ),
            ),
            (
                "subq_deeply_nested_in_50",
                format!(
                    "{}SELECT x FROM t{}",
                    "SELECT x FROM t WHERE x IN (".repeat(50),
                    ")".repeat(50)
                ),
            ),
            (
                "subq_in_oversized_inner",
                format!(
                    "SELECT * FROM t WHERE id IN (SELECT {} FROM u)",
                    "x".repeat(10_000)
                ),
            ),
        ],
    )
}
