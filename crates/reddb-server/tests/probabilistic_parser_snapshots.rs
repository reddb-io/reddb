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
            let _guard = secret_redactor::install_redactions();
            insta::assert_snapshot!(stringify!($name), fmt_parse_error($input));
        }
    };
}

snap!(prob_create_hll_no_name, "CREATE HLL");
snap!(prob_create_sketch_no_name, "CREATE SKETCH");
snap!(prob_create_filter_no_name, "CREATE FILTER");
snap!(prob_create_unknown_kind, "CREATE BLOOM b1");

snap!(prob_filter_capacity_no_value, "CREATE FILTER f1 CAPACITY");
snap!(
    prob_filter_capacity_negative,
    "CREATE FILTER f1 CAPACITY -1"
);
snap!(
    prob_filter_capacity_non_numeric,
    "CREATE FILTER f1 CAPACITY many"
);

snap!(prob_sketch_width_no_value, "CREATE SKETCH s1 WIDTH");
snap!(prob_sketch_width_negative, "CREATE SKETCH s1 WIDTH -1");
snap!(
    prob_sketch_depth_after_name_parses,
    "CREATE SKETCH s1 DEPTH 5"
);

snap!(prob_hll_eof_after_keyword, "HLL");
snap!(prob_hll_unknown_subcmd, "HLL FROBNICATE x");
snap!(prob_hll_add_no_name, "HLL ADD");
snap!(prob_hll_add_unterminated_string, "HLL ADD visitors 'open");

snap!(prob_sketch_add_no_element, "SKETCH ADD events");
snap!(
    prob_sketch_add_unquoted_element,
    "SKETCH ADD events bareword"
);

snap!(prob_filter_eof_after_keyword, "FILTER");
snap!(prob_filter_check_no_element, "FILTER CHECK seen");
snap!(prob_filter_delete_no_element, "FILTER DELETE seen");

snap!(prob_drop_unknown_kind, "DROP BLOOM b1");
