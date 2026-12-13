//! Pinned probabilistic-DSL parse-error snapshots (issue #105).

mod support {
    pub mod parser_hardening;
}

parse_error_snaps! {
    redacted;
    prob_create_hll_no_name => "CREATE HLL",
    prob_create_sketch_no_name => "CREATE SKETCH",
    prob_create_filter_no_name => "CREATE FILTER",
    prob_create_unknown_kind => "CREATE BLOOM b1",
    prob_filter_capacity_no_value => "CREATE FILTER f1 CAPACITY",
    prob_filter_capacity_negative => "CREATE FILTER f1 CAPACITY -1",
    prob_filter_capacity_non_numeric => "CREATE FILTER f1 CAPACITY many",
    prob_sketch_width_no_value => "CREATE SKETCH s1 WIDTH",
    prob_sketch_width_negative => "CREATE SKETCH s1 WIDTH -1",
    prob_sketch_depth_after_name_parses => "CREATE SKETCH s1 DEPTH 5",
    prob_hll_eof_after_keyword => "HLL",
    prob_hll_unknown_subcmd => "HLL FROBNICATE x",
    prob_hll_add_no_name => "HLL ADD",
    prob_hll_add_unterminated_string => "HLL ADD visitors 'open",
    prob_sketch_add_no_element => "SKETCH ADD events",
    prob_sketch_add_unquoted_element => "SKETCH ADD events bareword",
    prob_filter_eof_after_keyword => "FILTER",
    prob_filter_check_no_element => "FILTER CHECK seen",
    prob_filter_delete_no_element => "FILTER DELETE seen",
    prob_drop_unknown_kind => "DROP BLOOM b1",
}
