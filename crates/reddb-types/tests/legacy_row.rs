//! Cross-version byte contract for the public row and value codecs.
//! The fixture was written by Row::to_bytes from aedc001ce (1.60.4).
//! Preserve it across refactors. A deliberate format change needs a migration.
use reddb_types::{Row, Value};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

fn original_row() -> Row {
    Row::new(vec![
        Value::Null,
        Value::Integer(-1),
        Value::UnsignedInteger(2),
        Value::Float(3.5),
        Value::text("hello"),
        Value::Blob(vec![1, 2, 3]),
        Value::Boolean(true),
        Value::Timestamp(4),
        Value::Duration(5),
        Value::IpAddr(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1))),
        Value::IpAddr(IpAddr::V6(Ipv6Addr::LOCALHOST)),
        Value::MacAddr([1, 2, 3, 4, 5, 6]),
        Value::Vector(vec![1.0, 2.0]),
        Value::Json(br#"{"ok":true}"#.to_vec()),
        Value::Uuid([7; 16]),
        Value::NodeRef("node".to_string()),
        Value::EdgeRef("edge".to_string()),
        Value::VectorRef("vectors".into(), 8),
        Value::RowRef("rows".into(), 9),
        Value::Color([0xAA, 0xBB, 0xCC]),
        Value::Email("a@example.com".to_string()),
        Value::Url("https://example.com".to_string()),
        Value::Phone(5511999),
        Value::Semver(1_002_003),
        Value::Cidr(10 << 24, 8),
        Value::Date(20_000),
        Value::Time(43_200_000),
        Value::Decimal(123_456),
        Value::DecimalText("18446744073709551616.00000000000000000001".to_string()),
        Value::EnumValue(3),
        Value::Array(vec![Value::Integer(1), Value::text("two")]),
        Value::TimestampMs(123_456),
        Value::Ipv4(0x7f000001),
        Value::Ipv6([1; 16]),
        Value::Subnet(10 << 24, 0xff000000),
        Value::Port(5432),
        Value::Latitude(-23_550_520),
        Value::Longitude(-46_633_308),
        Value::GeoPoint(-23_550_520, -46_633_308),
        Value::Country2(*b"BR"),
        Value::Country3(*b"BRA"),
        Value::Lang2(*b"pt"),
        Value::Lang5(*b"pt-BR"),
        Value::Currency(*b"USD"),
        Value::AssetCode("BTC".to_string()),
        Value::money("USD", 1234, 2),
        Value::ColorAlpha([1, 2, 3, 4]),
        Value::BigInt(-10),
        Value::key_ref("kv", "key"),
        Value::DocRef("docs".into(), 42),
        Value::TableRef("users".to_string()),
        Value::PageRef(99),
        Value::Secret(vec![9, 8, 7]),
        Value::Password("$argon2id$v=19$hash".to_string()),
        Value::Integer(i64::MIN),
        Value::Integer(i64::MAX),
        Value::Integer(9_007_199_254_740_993),
        Value::UnsignedInteger(u64::MAX),
        Value::Float(-0.0),
        Value::text("北京𠮷\0e\u{301}"),
        Value::Json(br#"{"id":18446744073709551615,"s":"\uD840\uDC00"}"#.to_vec()),
        Value::Blob((0..=255).collect()),
        Value::Array(vec![
            Value::Null,
            Value::UnsignedInteger(u64::MAX),
            Value::text("𠀀"),
        ]),
    ])
}

#[test]
fn pre_internalization_row_keeps_column_order_types_values_and_bytes() {
    let fixture = include_bytes!("fixtures/row-1.60.4.bin");
    let expected = original_row();
    let (decoded, used) = Row::from_bytes(fixture).unwrap();
    assert_eq!(used, fixture.len());
    assert_eq!(decoded.len(), expected.len());
    for (column, (actual, original)) in decoded.iter().zip(expected.iter()).enumerate() {
        assert_eq!(
            std::mem::discriminant(actual),
            std::mem::discriminant(original),
            "column {column} changed type"
        );
        assert_eq!(actual, original, "column {column} changed value");
        assert_eq!(
            actual.to_bytes(),
            original.to_bytes(),
            "column {column} changed encoding"
        );
    }
    assert_eq!(decoded.to_bytes(), fixture);
    assert_eq!(expected.to_bytes(), fixture);
}
