//! Pinned Graph DSL parse-error snapshots (issue #99).

mod support {
    pub mod parser_hardening;
}

parse_error_snaps! {
    redacted;
    graph_match_eof_after_keyword => "MATCH",
    graph_match_eof_after_open_paren => "MATCH (",
    graph_match_eof_after_alias => "MATCH (a",
    graph_match_missing_return => "MATCH (a)-[r]->(b)",
    graph_match_unbalanced_bracket => "MATCH (a)-[r:KNOWS->(b) RETURN a",
    graph_match_unbalanced_brace => "MATCH (a {name: 'x') RETURN a",
    graph_match_dangling_props_comma => "MATCH (a:person {name: 'x',}) RETURN a",
    graph_match_dangling_return_comma => "MATCH (a)-[r]->(b) RETURN a,",
    graph_match_no_alias => "MATCH (:person) RETURN a",
    graph_match_var_length_no_min => "MATCH (a)-[r*..3]->(b) RETURN a",
    graph_match_garbage_after_match => "MATCH @#$%",
    graph_path_eof_after_keyword => "PATH",
    graph_path_missing_to => "PATH FROM host('alice')",
    graph_path_via_garbage => "PATH FROM host('a') TO host('b') VIA @#$%",
    graph_cmd_eof_after_keyword => "GRAPH",
    graph_cmd_unknown_subcommand => "GRAPH NONESUCH",
    graph_neighborhood_no_source => "GRAPH NEIGHBORHOOD",
    graph_shortest_path_no_target => "GRAPH SHORTEST_PATH 'a'",
    graph_create_node_attempt => "CREATE NODE (a:person {name: 'alice'})",
    graph_create_edge_attempt => "CREATE EDGE (a)-[:KNOWS]->(b)",
}
