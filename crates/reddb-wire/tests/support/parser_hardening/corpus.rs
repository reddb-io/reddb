pub fn adversarial_inputs() -> Vec<(&'static str, String)> {
    vec![
        ("empty", String::new()),
        ("only_whitespace", "    \n\t  ".to_string()),
        ("scheme_only_colon", "red:".to_string()),
        ("scheme_only_slashes", "red://".to_string()),
        ("missing_scheme", "primary.svc:5050".to_string()),
        ("garbage_bytes", "@#$%^&*()_+|}{:?><".to_string()),
        ("nul_byte", "red://host\0:5050".to_string()),
        ("bom_prefix", "\u{feff}red://host:5050".to_string()),
        (
            "rtl_override_in_host",
            "red://h\u{202e}ost:5050".to_string(),
        ),
        ("punycode_host", "red://xn--bcher-kva.example".to_string()),
        ("rtl_arabic_host", "red://مثال.إختبار".to_string()),
        ("ipv6_loopback", "red://[::1]:5050".to_string()),
        ("ipv6_full", "red://[2001:db8::1]:5050".to_string()),
        ("ipv6_no_port", "red://[::1]".to_string()),
        ("ipv6_unterminated_bracket", "red://[::1:5050".to_string()),
        (
            "percent_encoded_path",
            "file:///srv/%E4%B8%AD/data.rdb".to_string(),
        ),
        (
            "percent_encoded_query",
            "red://h:5050?x=%E4%B8%AD".to_string(),
        ),
        ("mixed_case_red", "Red://Host:5050".to_string()),
        ("upper_case_reds", "REDS://host:5050".to_string()),
        ("mixed_case_grpc", "GrPc://primary".to_string()),
        ("port_non_numeric", "red://host:nope".to_string()),
        ("port_overflow", "red://host:99999".to_string()),
        ("port_negative", "red://host:-1".to_string()),
        ("port_empty", "red://host:".to_string()),
        (
            "cluster_empty_middle",
            "grpc://primary,,replica".to_string(),
        ),
        ("cluster_only_commas", "grpc://,,,".to_string()),
        ("cluster_trailing_comma", "grpc://a,".to_string()),
        (
            "cluster_with_ipv6",
            "grpc://[::1]:5050,[::2]:5050".to_string(),
        ),
        (
            "cluster_with_route_override",
            "grpc://a,b?route=primary".to_string(),
        ),
        (
            "oversized_input",
            format!("red://{}:5050", "h".repeat(16 * 1024)),
        ),
        (
            "many_query_params",
            format!(
                "red://h:5050?{}",
                (0..200)
                    .map(|i| format!("k{i}=v{i}"))
                    .collect::<Vec<_>>()
                    .join("&"),
            ),
        ),
        (
            "many_cluster_hosts",
            format!(
                "grpc://{}",
                (0..256)
                    .map(|i| format!("h{i}:55055"))
                    .collect::<Vec<_>>()
                    .join(","),
            ),
        ),
        ("only_question_mark", "red://?".to_string()),
        ("just_query", "?route=primary".to_string()),
        ("file_no_path", "file://".to_string()),
        ("unknown_scheme", "mongodb://localhost".to_string()),
        ("scheme_with_plus", "red+tls://host".to_string()),
        (
            "scheme_uppercase_unknown",
            "MONGODB://localhost".to_string(),
        ),
        ("zero_width_joiner_host", "red://a\u{200d}b".to_string()),
        ("combining_marks_host", "red://a\u{0301}".to_string()),
    ]
}
