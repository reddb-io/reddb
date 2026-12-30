use super::*;
use reddb_types::value_compare::{shared_number, text_as_type};
use reddb_types::DataType;

pub(crate) type JoinSide<'a> = (
    &'a [UnifiedRecord],
    &'a FieldRef,
    Option<&'a str>,
    Option<&'a str>,
);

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
        (DataType::DecimalText, DataType::DecimalText) => DataType::DecimalText,
        (left, right) if left == right => return Ok(None),
        (DataType::Timestamp, DataType::Integer) | (DataType::Integer, DataType::Timestamp) => {
            return Ok(None);
        }
        (DataType::Text, other) | (other, DataType::Text) => other,
        (DataType::Json, _) | (_, DataType::Json) => return Ok(None),
        (moment @ (DataType::TimestampMs | DataType::Date | DataType::Timestamp), _)
        | (_, moment @ (DataType::TimestampMs | DataType::Date | DataType::Timestamp)) => moment,
        (DataType::Integer, other) | (other, _) => other,
    };
    let holds_one_type = join_types(left).all(|ty| ty == Some(left_type))
        && join_types(right).all(|ty| ty == Some(right_type));
    Ok(holds_one_type.then_some(target))
}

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

pub(super) fn typed_join_key(value: &Value, target: DataType) -> Option<RuntimeJoinKey> {
    if let Some(number) = shared_number(value, target) {
        return Some(RuntimeJoinKey::Number((number + 0.0).to_bits()));
    }
    if target == DataType::Cron {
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
