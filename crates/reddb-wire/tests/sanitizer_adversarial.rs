use proptest::prelude::*;
use reddb_wire::{Boundary, ConnStringSanitizer, Tainted, TaintedTarget};

const MAX_BYTES: usize = 1024;

fn adversarial_byte() -> impl Strategy<Value = u8> {
    prop_oneof![
        Just(b'\r'),
        Just(b'\n'),
        Just(0x00),
        Just(b'\t'),
        Just(0x07),
        Just(0x1B),
        Just(0x7F),
        Just(b'"'),
        Just(b';'),
        Just(b'\\'),
        Just(b'%'),
        Just(b','),
        any::<u8>(),
    ]
}

fn adversarial_string() -> impl Strategy<Value = String> {
    proptest::collection::vec(adversarial_byte(), 0..MAX_BYTES)
        .prop_map(|bytes| bytes.iter().map(|&b| b as char).collect::<String>())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        .. ProptestConfig::default()
    })]

    #[test]
    fn http_header_strips_terminators(payload in adversarial_string()) {
        let t = Tainted::<String>::from(payload.as_str());
        let h = t.escape_for(Boundary::HttpHeader).unwrap();
        let s = h.as_str();
        prop_assert!(!s.contains('\r'), "CR survived: {s:?}");
        prop_assert!(!s.contains('\n'), "LF survived: {s:?}");
        prop_assert!(!s.contains('\0'), "NUL survived: {s:?}");
        prop_assert!(!s.contains('\t'), "HT survived: {s:?}");
        prop_assert_eq!(h.boundary(), Boundary::HttpHeader);
    }

    #[test]
    fn grpc_metadata_strips_terminators(payload in adversarial_string()) {
        let t = Tainted::<String>::from(payload.as_str());
        let g = t.escape_for(Boundary::GrpcMetadata).unwrap();
        let s = g.as_str();
        prop_assert!(!s.contains('\r'));
        prop_assert!(!s.contains('\n'));
        prop_assert!(!s.contains('\0'));
        prop_assert!(!s.contains('\t'));
    }

    #[test]
    fn log_field_escapes_all_control_bytes(payload in adversarial_string()) {
        let t = Tainted::<String>::from(payload.as_str());
        let l = t.escape_for(Boundary::LogField).unwrap();
        let s = l.as_str();
        for b in s.bytes() {
            prop_assert!(b >= 0x20 && b != 0x7F,
                "control byte 0x{:02X} survived in {s:?}", b);
        }
    }

    #[test]
    fn audit_field_round_trips(payload in adversarial_string()) {
        let t = Tainted::<String>::from(payload.as_str());
        let a = t.escape_for(Boundary::AuditField).unwrap();
        prop_assert_eq!(a.as_str(), payload.as_str());
        prop_assert_eq!(a.boundary(), Boundary::AuditField);
    }

    #[test]
    fn json_value_round_trips(payload in adversarial_string()) {
        let t = Tainted::<String>::from(payload.as_str());
        let j = t.escape_for(Boundary::JsonValue).unwrap();
        prop_assert_eq!(j.as_str(), payload.as_str());
        prop_assert_eq!(j.boundary(), Boundary::JsonValue);
    }

    #[test]
    fn parsed_grpc_cluster_typed_view(
        host_a in "[a-z][a-z0-9-]{0,30}",
        host_b in "[a-z][a-z0-9-]{0,30}",
        port_a in 1u16..=65535,
        port_b in 1u16..=65535,
    ) {
        let uri = format!("grpc://{host_a}:{port_a},{host_b}:{port_b}");
        let parsed = ConnStringSanitizer::parse(&uri).unwrap();
        match parsed.target() {
            TaintedTarget::GrpcCluster { primary, replicas, .. } => {
                let p = primary.expose_secret().to_string();
                prop_assert!(p.contains(&host_a));
                prop_assert!(p.contains(&port_a.to_string()));
                let h = primary.escape_for(Boundary::HttpHeader).unwrap();
                prop_assert!(!h.as_str().contains('\n'));
                prop_assert_eq!(replicas.len(), 1);
            }
            other => prop_assert!(false, "unexpected variant {other:?}"),
        }
    }
}

#[test]
fn f04_log_field_capture_no_crlf_injection() {
    let evil = "alice\nlevel=ERROR cluster_breach=true target=\"reddb::secrets\"";
    let escaped = Tainted::<String>::from(evil)
        .escape_for(Boundary::LogField)
        .unwrap();
    let formatted = format!("{}", escaped);
    assert!(!formatted.contains('\n'), "LF in {formatted:?}");
    assert!(!formatted.contains('\r'), "CR in {formatted:?}");
    assert!(formatted.contains("%0A"));
    assert!(formatted.contains("level=ERROR"));

    let helper = format!("{}", reddb_wire::audit_safe_log_field(evil));
    assert!(!helper.contains('\n'));
    assert!(!helper.contains('\r'));
    assert!(helper.contains("%0A"));
}
