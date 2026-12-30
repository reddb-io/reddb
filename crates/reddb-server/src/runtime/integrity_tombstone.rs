use crate::storage::unified::UnifiedStore;
use crate::{RedDBError, RedDBResult};
use reddb_types::Value;

pub const TOMBSTONE_KEY: &str = "stream.integrity.tombstones";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VerifyMode {
    #[default]
    None,
    Sha256,
}

impl VerifyMode {
    pub fn parse(token: &str) -> VerifyMode {
        match token.trim().to_ascii_lowercase().as_str() {
            "sha256" => VerifyMode::Sha256,
            _ => VerifyMode::None,
        }
    }

    pub fn is_enabled(self) -> bool {
        matches!(self, VerifyMode::Sha256)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TombstoneRange {
    pub table: String,
    pub lo: u64,
    pub hi: u64,
}

impl TombstoneRange {
    pub fn new(table: impl Into<String>, lo: u64, hi: u64) -> Self {
        Self {
            table: table.into(),
            lo,
            hi,
        }
    }

    pub fn covers_rid(&self, rid: u64) -> bool {
        self.lo <= rid && rid <= self.hi
    }
}

pub fn serialize_ranges(ranges: &[TombstoneRange]) -> String {
    let mut out = String::with_capacity(2 + ranges.len() * 40);
    out.push('[');
    for (i, r) in ranges.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"table\":\"");
        for ch in r.table.chars() {
            if ch == '"' || ch == '\\' {
                out.push('\\');
            }
            out.push(ch);
        }
        out.push_str(&format!("\",\"lo\":{},\"hi\":{}}}", r.lo, r.hi));
    }
    out.push(']');
    out
}

pub fn parse_ranges(json: &str) -> RedDBResult<Vec<TombstoneRange>> {
    let invalid = || RedDBError::Query("invalid persisted stream integrity tombstones".into());
    let value: crate::json::Value =
        crate::json::from_slice(json.as_bytes()).map_err(|_| invalid())?;
    let arr = value.as_array().ok_or_else(invalid)?;
    let mut out = Vec::with_capacity(arr.len());
    for entry in arr {
        let table = entry
            .get("table")
            .and_then(crate::json::Value::as_str)
            .ok_or_else(invalid)?;
        let lo = entry
            .get("lo")
            .and_then(parse_range_bound)
            .ok_or_else(invalid)?;
        let hi = entry
            .get("hi")
            .and_then(parse_range_bound)
            .ok_or_else(invalid)?;
        if lo > hi {
            return Err(invalid());
        }
        out.push(TombstoneRange::new(table, lo, hi));
    }
    Ok(out)
}

fn parse_range_bound(value: &crate::json::Value) -> Option<u64> {
    match value {
        crate::json::Value::Integer(value) => u64::try_from(*value).ok(),
        crate::json::Value::Decimal(value) => value.parse().ok(),
        _ => None,
    }
}

pub fn load_ranges(store: &UnifiedStore) -> RedDBResult<Vec<TombstoneRange>> {
    match store.try_get_config(TOMBSTONE_KEY)? {
        None => Ok(Vec::new()),
        Some(Value::Text(json)) => parse_ranges(&json),
        Some(_) => Err(RedDBError::Query(
            "invalid persisted stream integrity tombstones".into(),
        )),
    }
}

pub fn persist_ranges(store: &UnifiedStore, ranges: &[TombstoneRange]) -> RedDBResult<()> {
    let json = serialize_ranges(ranges);
    store.try_set_config_tree(TOMBSTONE_KEY, &crate::serde_json::Value::String(json))?;
    Ok(())
}

pub fn record_rid(record: &crate::storage::query::unified::UnifiedRecord) -> Option<u64> {
    match record.get("rid")? {
        Value::Integer(v) if *v >= 0 => Some(*v as u64),
        Value::UnsignedInteger(v) => Some(*v),
        _ => None,
    }
}

pub fn record_tombstoned(
    ranges: &[TombstoneRange],
    record: &crate::storage::query::unified::UnifiedRecord,
) -> bool {
    let Some(rid) = record_rid(record) else {
        return false;
    };
    ranges.iter().any(|r| r.covers_rid(rid))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialize_parse_round_trip() {
        let ranges = vec![
            TombstoneRange::new("orders", 10, 12),
            TombstoneRange::new("events", 5, 5),
        ];
        let json = serialize_ranges(&ranges);
        let parsed = parse_ranges(&json).expect("valid ranges");
        assert_eq!(parsed, ranges);
    }

    #[test]
    fn parse_rejects_malformed_entries_without_losing_other_ranges() {
        let json = r#"[{"table":"a","lo":1,"hi":3},{"table":"b","lo":4}]"#;
        assert!(parse_ranges(json).is_err());
        assert!(parse_ranges(r#"[{"table":"a","lo":3,"hi":1}]"#).is_err());
    }

    #[test]
    fn parse_garbage_is_an_error() {
        assert!(parse_ranges("not json").is_err());
        assert!(parse_ranges("{}").is_err());
        assert!(parse_ranges("[]").expect("empty list").is_empty());
    }

    #[test]
    fn covers_rid_is_inclusive() {
        let r = TombstoneRange::new("t", 4, 6);
        assert!(r.covers_rid(4));
        assert!(r.covers_rid(5));
        assert!(r.covers_rid(6));
        assert!(!r.covers_rid(3));
        assert!(!r.covers_rid(7));
    }

    #[test]
    fn verify_mode_parse_is_lenient() {
        assert_eq!(VerifyMode::parse("sha256"), VerifyMode::Sha256);
        assert_eq!(VerifyMode::parse("SHA256"), VerifyMode::Sha256);
        assert_eq!(VerifyMode::parse("none"), VerifyMode::None);
        assert_eq!(VerifyMode::parse(""), VerifyMode::None);
        assert_eq!(VerifyMode::parse("bogus"), VerifyMode::None);
        assert!(VerifyMode::Sha256.is_enabled());
        assert!(!VerifyMode::None.is_enabled());
    }

    #[test]
    fn table_name_with_quote_is_escaped() {
        let ranges = vec![TombstoneRange::new("a\"b", 1, 2)];
        let json = serialize_ranges(&ranges);
        let parsed = parse_ranges(&json).expect("valid ranges");
        assert_eq!(parsed, ranges);
    }
    #[test]
    fn integrity_exact_numeric_ranges_reject_fractional_and_overflowed_ids() {
        for rid in [(1_u64 << 53) + 1, (i64::MAX as u64) + 1, u64::MAX] {
            let expected = vec![TombstoneRange::new("events", rid, rid)];
            assert_eq!(
                parse_ranges(&serialize_ranges(&expected)).expect("exact integer bounds"),
                expected
            );
        }
        for invalid in [
            r#"[{"table":"events","lo":1.5,"hi":2}]"#,
            r#"[{"table":"events","lo":1,"hi":2.5}]"#,
            r#"[{"table":"events","lo":-1,"hi":2}]"#,
            r#"[{"table":"events","lo":1,"hi":18446744073709551616}]"#,
        ] {
            assert!(
                parse_ranges(invalid).is_err(),
                "invalid RID bounds: {invalid}"
            );
        }
    }
}
