//! Joins of two columns with different types (B-402).
//!
//! The usual join keys keep every type apart, so `7` did not find `7.0`, and a
//! LEFT JOIN returned such a row as one without a partner.
use super::*;
use reddb_types::value_compare::{shared_number, text_as_type};
use reddb_types::DataType;

/// The rows of one side, its join column, and the name and alias of its table.
pub(crate) type JoinSide<'a> = (
    &'a [UnifiedRecord],
    &'a FieldRef,
    Option<&'a str>,
    Option<&'a str>,
);

/// The type to compare both columns in, if the usual keys keep them apart.
///
/// Each side must hold one type. A document can mix text and numbers in one
/// field, and its joins stay as they are.
pub(crate) fn typed_join_target(
    left: JoinSide<'_>,
    right: JoinSide<'_>,
) -> crate::RedDBResult<Option<DataType>> {
    let first = |side| join_types(side).next().flatten();
    let (Some(left_type), Some(right_type)) = (first(left), first(right)) else {
        return Ok(None);
    };
    if (left_type == DataType::Enum) != (right_type == DataType::Enum) {
        return Err(crate::RedDBError::Query(
            "a JOIN cannot compare an ENUM column with a column of another type".into(),
        ));
    }
    let types = (left_type, right_type);
    let target = match types {
        // The text of these decimals keeps its zeros, so `7` is not `7.0`.
        (DataType::DecimalText, DataType::DecimalText) => DataType::DecimalText,
        (left, right) if left == right => return Ok(None),
        // These two are seconds and share the usual key.
        (DataType::Timestamp, DataType::Integer) | (DataType::Integer, DataType::Timestamp) => {
            return Ok(None);
        }
        (DataType::Text, other) | (other, DataType::Text) => other,
        // JSON next to a number shares the usual key.
        (DataType::Json, _) | (_, DataType::Json) => return Ok(None),
        // The number is a time.
        (moment @ (DataType::TimestampMs | DataType::Date | DataType::Timestamp), _)
        | (_, moment @ (DataType::TimestampMs | DataType::Date | DataType::Timestamp)) => moment,
        (DataType::Integer, other) | (other, _) => other,
    };
    let holds_one_type = join_types(left).all(|ty| ty == Some(left_type))
        && join_types(right).all(|ty| ty == Some(right_type));
    Ok(holds_one_type.then_some(target))
}

/// The type of every value in the join column. `None`: a type that only the
/// usual keys know, such as the reference to a node.
fn join_types<'a>(side: JoinSide<'a>) -> impl Iterator<Item = Option<DataType>> + 'a {
    let (records, field, table, alias) = side;
    records
        .iter()
        .filter_map(move |record| resolve_runtime_field(record, field, table, alias))
        .filter(|value| !value.is_null())
        .map(|value| match value.data_type() {
            DataType::Integer
            | DataType::UnsignedInteger
            | DataType::BigInt
            | DataType::Float
            | DataType::Duration => Some(DataType::Integer),
            ty @ (DataType::Text
            | DataType::Boolean
            | DataType::Uuid
            | DataType::Decimal
            | DataType::DecimalText
            | DataType::Money
            | DataType::Date
            | DataType::Time
            | DataType::Timestamp
            | DataType::TimestampMs
            | DataType::Temperature
            | DataType::Semver
            | DataType::Phone
            | DataType::Port
            | DataType::Ipv4
            | DataType::Ipv6
            | DataType::IpAddr
            | DataType::Cidr
            | DataType::Subnet
            | DataType::Latitude
            | DataType::Longitude
            | DataType::PageRef
            | DataType::Cron
            | DataType::Json
            | DataType::Enum) => Some(ty),
            _ => None,
        })
}

/// A key that equal values of both columns share. The join still compares them.
pub(super) fn typed_join_key(value: &Value, target: DataType) -> Option<RuntimeJoinKey> {
    if let Some(number) = shared_number(value, target) {
        // `-0` equals `0` and has other bits.
        return Some(RuntimeJoinKey::Number((number + 0.0).to_bits()));
    }
    if target == DataType::Cron {
        // Text without a time zone matches a rule in any zone here. The join
        // still compares both.
        let text = runtime_value_text(value)?;
        let rule = text.split('[').next().unwrap_or_default();
        let fields: Vec<&str> = rule.split_ascii_whitespace().collect();
        return Some(RuntimeJoinKey::Text(fields.join(" ")));
    }
    let typed = match value {
        Value::Text(text) => text_as_type(text, target),
        _ => None,
    };
    runtime_join_lookup_key(typed.as_ref().unwrap_or(value))
}
