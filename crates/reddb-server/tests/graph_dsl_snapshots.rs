mod support {
    pub mod parser_hardening;
}

use reddb_rql::parser;

use support::parser_hardening::secret_redactor;

fn fmt_parse_error(input: &str) -> String {
    match parser::parse(input) {
        Ok(_) => format!("UNEXPECTED OK\ninput: {:?}\n", input),
        Err(e) => format!("input: {:?}\nkind:  {:?}\nerror: {}\n", input, e.kind, e),
    }
}

macro_rules! snap {
    ($name:ident, $input:expr) => {
        #[test]
        fn $name() {
            let _g = secret_redactor::install_redactions();
            insta::assert_snapshot!(stringify!($name), fmt_parse_error($input));
        }
    };
}

snap!(graph_match_eof_after_keyword, "MATCH");
snap!(graph_match_eof_after_open_paren, "MATCH (");
snap!(graph_match_eof_after_alias, "MATCH (a");
snap!(graph_match_missing_return, "MATCH (a)-[r]->(b)");
snap!(
    graph_match_unbalanced_bracket,
    "MATCH (a)-[r:KNOWS->(b) RETURN a"
);
snap!(
    graph_match_unbalanced_brace,
    "MATCH (a {name: 'x') RETURN a"
);
snap!(
    graph_match_dangling_props_comma,
    "MATCH (a:person {name: 'x',}) RETURN a"
);
snap!(
    graph_match_dangling_return_comma,
    "MATCH (a)-[r]->(b) RETURN a,"
);
snap!(graph_match_no_alias, "MATCH (:person) RETURN a");
snap!(
    graph_match_var_length_no_min,
    "MATCH (a)-[r*..3]->(b) RETURN a"
);
snap!(graph_match_garbage_after_match, "MATCH @#$%");

snap!(graph_path_eof_after_keyword, "PATH");
snap!(graph_path_missing_to, "PATH FROM host('alice')");
snap!(
    graph_path_via_garbage,
    "PATH FROM host('a') TO host('b') VIA @#$%"
);

snap!(graph_cmd_eof_after_keyword, "GRAPH");
snap!(graph_cmd_unknown_subcommand, "GRAPH NONESUCH");
snap!(graph_neighborhood_no_source, "GRAPH NEIGHBORHOOD");
snap!(graph_shortest_path_no_target, "GRAPH SHORTEST_PATH 'a'");

snap!(
    graph_create_node_attempt,
    "CREATE NODE (a:person {name: 'alice'})"
);
snap!(graph_create_edge_attempt, "CREATE EDGE (a)-[:KNOWS]->(b)");
