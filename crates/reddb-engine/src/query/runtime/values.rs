//! Runtime value comparison and coercion helpers.
use reddb_rql::ast::{CompareOp, Expr, FieldRef};
use reddb_types::Value;
use std::cmp::Ordering;

pub fn compare_runtime_values(
    left: &Value,
    right: &Value,
    op: CompareOp,
    secret_input: &impl Fn(Value) -> Option<Value>,
) -> bool {
    if matches!(left, Value::Secret(_)) || matches!(right, Value::Secret(_)) {
        let Some(left) = secret_input(left.clone()) else {
            return false;
        };
        let Some(right) = secret_input(right.clone()) else {
            return false;
        };
        return compare_runtime_values(&left, &right, op, secret_input);
    }
    match op {
        CompareOp::Eq => runtime_values_equal(left, right),
        CompareOp::Ne => !runtime_values_equal(left, right),
        CompareOp::Lt => {
            runtime_partial_cmp(left, right, secret_input).is_some_and(|ord| ord == Ordering::Less)
        }
        CompareOp::Le => runtime_partial_cmp(left, right, secret_input)
            .is_some_and(|ord| matches!(ord, Ordering::Less | Ordering::Equal)),
        CompareOp::Gt => runtime_partial_cmp(left, right, secret_input)
            .is_some_and(|ord| ord == Ordering::Greater),
        CompareOp::Ge => runtime_partial_cmp(left, right, secret_input)
            .is_some_and(|ord| matches!(ord, Ordering::Greater | Ordering::Equal)),
    }
}

/// A quoted number next to the result of an expression, as a number:
/// `n + 1 > '9'`. Text that is no number has no order next to one.
///
/// A column alone keeps the comparison of its own type, and a document can hold
/// text and numbers in one field.
pub fn literal_beside_number(literal: &Expr, value: Value, other: (&Expr, &Value)) -> Value {
    let (expression, number) = other;
    let is_number = matches!(
        number,
        Value::Integer(_) | Value::UnsignedInteger(_) | Value::BigInt(_) | Value::Float(_)
    );
    let read = match (literal, &value) {
        (Expr::Literal { .. }, Value::Text(text))
            if is_number && !matches!(expression, Expr::Column { .. }) =>
        {
            Some(
                reddb_types::value_compare::text_as_type(text, number.data_type())
                    .unwrap_or(Value::Null),
            )
        }
        _ => None,
    };
    read.unwrap_or(value)
}

pub fn decode_json_array(bytes: &[u8]) -> Option<Value> {
    let json @ reddb_types::json::Value::Array(_) = reddb_types::json::from_slice(bytes).ok()?
    else {
        return None;
    };
    super::field_resolution::runtime_json_value_to_runtime_value(&json)
}

/// Evaluate SQL equality against a one-dimensional array, including NULL elements.
pub fn equal_any<E>(
    left: &Value,
    array: &Value,
    mut equal: impl FnMut(&Value, &Value) -> Result<bool, E>,
) -> Result<Option<bool>, E> {
    let decoded;
    let array = if let Value::Json(bytes) = array {
        decoded = decode_json_array(bytes).unwrap_or(Value::Null);
        &decoded
    } else {
        array
    };
    let Value::Array(elements) = array else {
        return Ok(None);
    };
    if elements.is_empty() {
        return Ok(Some(false));
    }
    if left.is_null() {
        return Ok(None);
    }
    let mut has_null = false;
    for element in elements {
        if element.is_null() {
            has_null = true;
        } else if equal(left, element)? {
            return Ok(Some(true));
        }
    }
    Ok((!has_null).then_some(false))
}

pub fn runtime_values_equal(left: &Value, right: &Value) -> bool {
    if let (Value::Uuid(left), Value::Uuid(right)) = (left, right) {
        return left == right;
    }
    match (left, right) {
        (Value::RowRef(a, id), Value::RowRef(b, other))
        | (Value::VectorRef(a, id), Value::VectorRef(b, other))
        | (Value::DocRef(a, id), Value::DocRef(b, other)) => return id == other && a == b,
        _ => {}
    }
    if let Some(ordering) = runtime_exact_numeric_cmp(left, right) {
        return ordering == Ordering::Equal;
    }

    if let (Some(left), Some(right)) = (runtime_value_number(left), runtime_value_number(right)) {
        return left == right;
    }

    // Equality: prefer borrow path to avoid two String clones.
    if let (Some(ls), Some(rs)) = (runtime_value_text_str(left), runtime_value_text_str(right)) {
        return ls == rs;
    }
    // A text predicate accepts the same spellings as a column assignment,
    // including hyphenated UUIDs and compressed IPv6 addresses.
    if let (Value::Text(literal), native) | (native, Value::Text(literal)) = (left, right) {
        if matches!(
            native,
            Value::Uuid(_)
                | Value::MacAddr(_)
                | Value::IpAddr(_)
                | Value::RowRef(_, _)
                | Value::VectorRef(_, _)
        ) {
            return reddb_types::coerce::coerce(literal, native.data_type(), None)
                .is_ok_and(|parsed| parsed == *native);
        }
    }
    if let Some(ordering) = reddb_types::value_compare::compare_by_type(left, right) {
        return ordering == Some(Ordering::Equal);
    }
    if let (Some(left), Some(right)) = (runtime_value_text(left), runtime_value_text(right)) {
        return left == right;
    }

    if let (Value::Boolean(left), Value::Boolean(right)) = (left, right) {
        return left == right;
    }

    left == right
}

pub fn runtime_partial_cmp(
    left: &Value,
    right: &Value,
    secret_input: &impl Fn(Value) -> Option<Value>,
) -> Option<Ordering> {
    if matches!(left, Value::Secret(_)) || matches!(right, Value::Secret(_)) {
        let left = secret_input(left.clone())?;
        let right = secret_input(right.clone())?;
        return runtime_partial_cmp(&left, &right, secret_input);
    }
    match (left, right) {
        (Value::Uuid(a), Value::Uuid(b)) => return Some(a.cmp(b)),
        (Value::Uuid(uuid), Value::Text(text)) | (Value::Text(text), Value::Uuid(uuid)) => {
            let Value::Uuid(parsed) =
                reddb_types::coerce::coerce(text, reddb_types::DataType::Uuid, None).ok()?
            else {
                return None;
            };
            let order = uuid.cmp(&parsed);
            return Some(if matches!(left, Value::Uuid(_)) {
                order
            } else {
                order.reverse()
            });
        }
        _ => {}
    }
    if let Some(ordering) = runtime_exact_numeric_cmp(left, right) {
        return Some(ordering);
    }

    if let (Some(left), Some(right)) = (runtime_value_number(left), runtime_value_number(right)) {
        return left.partial_cmp(&right);
    }

    match (left, right) {
        (Value::Temperature(a), Value::Temperature(b)) => return Some(a.cmp(b)),
        (Value::Timestamp(left), Value::Timestamp(right)) => return Some(left.cmp(right)),
        (Value::TimestampMs(left), Value::TimestampMs(right)) => return Some(left.cmp(right)),
        (Value::Date(left), Value::Date(right)) => return Some(left.cmp(right)),
        (Value::Time(left), Value::Time(right)) => return Some(left.cmp(right)),
        (Value::Duration(left), Value::Duration(right)) => return Some(left.cmp(right)),
        _ => {}
    }

    // Fast text path: borrow the string slice when possible (avoids two
    // String clones), then compare abbreviated 8-byte keys first — full
    // str::cmp only if the first 8 bytes are equal.
    if let (Some(ls), Some(rs)) = (runtime_value_text_str(left), runtime_value_text_str(right)) {
        let l_abbrev = text_abbrev_key(ls);
        let r_abbrev = text_abbrev_key(rs);
        return Some(match l_abbrev.cmp(&r_abbrev) {
            Ordering::Equal => ls.cmp(rs),
            other => other,
        });
    }
    if let Some(ordering) = reddb_types::value_compare::compare_by_type(left, right) {
        return ordering;
    }
    // Slower path for non-String text variants (RowRef, VectorRef, formatted values).
    if let (Some(left), Some(right)) = (runtime_value_text(left), runtime_value_text(right)) {
        return Some(left.as_str().cmp(right.as_str()));
    }

    match (left, right) {
        (Value::Boolean(left), Value::Boolean(right)) => Some(left.cmp(right)),
        _ => None,
    }
}

/// Order for a sort, a MIN or a MAX, where every pair needs one. Values without
/// a common order, such as two currencies, follow their text.
pub fn runtime_sort_cmp(
    left: &Value,
    right: &Value,
    secret_input: &impl Fn(Value) -> Option<Value>,
) -> Option<Ordering> {
    runtime_partial_cmp(left, right, secret_input).or_else(|| {
        if matches!(left, Value::Secret(_)) || matches!(right, Value::Secret(_)) {
            return None;
        }
        Some(runtime_value_text(left)?.cmp(&runtime_value_text(right)?))
    })
}

pub fn runtime_exact_numeric_cmp(left: &Value, right: &Value) -> Option<Ordering> {
    runtime_exact_integer_cmp(left, right).or_else(|| {
        if matches!(left, Value::DecimalText(_)) || matches!(right, Value::DecimalText(_)) {
            reddb_types::value_compare::partial_compare_values(left, right)
        } else {
            None
        }
    })
}

pub fn runtime_exact_integer_cmp(left: &Value, right: &Value) -> Option<Ordering> {
    // A wide integer SUM uses DecimalText beyond the signed 64-bit range.
    if matches!(left, Value::DecimalText(_)) || matches!(right, Value::DecimalText(_)) {
        let integer = |value: &Value| match value {
            Value::Integer(value) | Value::BigInt(value) => Some(i128::from(*value)),
            Value::UnsignedInteger(value) => Some(i128::from(*value)),
            Value::DecimalText(value) => value.parse::<i128>().ok(),
            _ => None,
        };
        return Some(integer(left)?.cmp(&integer(right)?));
    }
    match (left, right) {
        (
            Value::Integer(left) | Value::BigInt(left),
            Value::Integer(right) | Value::BigInt(right),
        ) => Some(left.cmp(right)),
        (Value::UnsignedInteger(left), Value::UnsignedInteger(right)) => Some(left.cmp(right)),
        (Value::Integer(left) | Value::BigInt(left), Value::UnsignedInteger(right)) => {
            Some(if *left < 0 {
                Ordering::Less
            } else {
                (*left as u64).cmp(right)
            })
        }
        (Value::UnsignedInteger(left), Value::Integer(right) | Value::BigInt(right)) => {
            Some(if *right < 0 {
                Ordering::Greater
            } else {
                left.cmp(&(*right as u64))
            })
        }
        _ => None,
    }
}

pub fn runtime_value_number(value: &Value) -> Option<f64> {
    match value {
        Value::Integer(value) => Some(*value as f64),
        Value::UnsignedInteger(value) => Some(*value as f64),
        Value::BigInt(value) => Some(*value as f64),
        Value::Float(value) => Some(*value),
        Value::Timestamp(value) => Some(*value as f64),
        Value::Duration(value) => Some(*value as f64),
        _ => None,
    }
}

pub fn value_as_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(value) | Value::BigInt(value) => Some(*value),
        Value::UnsignedInteger(value) => i64::try_from(*value).ok(),
        _ => None,
    }
}

/// Coerce a value to `u64` — used by the H3 scalars whose cell ids are
/// full 64-bit unsigned (#1575).
pub fn value_as_u64(value: &Value) -> Option<u64> {
    match value {
        Value::UnsignedInteger(value) => Some(*value),
        Value::Integer(value) | Value::BigInt(value) => u64::try_from(*value).ok(),
        _ => None,
    }
}

pub fn runtime_value_text(value: &Value) -> Option<String> {
    match value {
        Value::Text(value) => Some(value.to_string()),
        Value::NodeRef(value) => Some(value.clone()),
        Value::EdgeRef(value) => Some(value.clone()),
        Value::RowRef(table, row_id) => Some(format!("{table}:{row_id}")),
        Value::VectorRef(collection, vector_id) => Some(format!("{collection}:{vector_id}")),
        Value::IpAddr(value) => Some(value.to_string()),
        Value::MacAddr(value) => Some(format!(
            "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
            value[0], value[1], value[2], value[3], value[4], value[5]
        )),
        Value::Uuid(value) => Some(
            value
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>(),
        ),
        Value::Boolean(value) => Some(value.to_string()),
        Value::Integer(value) => Some(value.to_string()),
        Value::UnsignedInteger(value) => Some(value.to_string()),
        Value::Float(value) => Some(value.to_string()),
        Value::Timestamp(value) => Some(value.to_string()),
        Value::Duration(value) => Some(value.to_string()),
        Value::Null => None,
        Value::Json(bytes) => String::from_utf8(bytes.clone()).ok(),
        Value::Blob(_) | Value::Vector(_) => None,
        Value::Color([r, g, b]) => Some(format!("#{:02X}{:02X}{:02X}", r, g, b)),
        Value::Email(s) => Some(s.clone()),
        Value::Url(s) => Some(s.clone()),
        Value::Phone(n) => Some(format!("+{}", n)),
        Value::Semver(packed) => Some(format!(
            "{}.{}.{}",
            packed / 1_000_000,
            (packed / 1_000) % 1_000,
            packed % 1_000
        )),
        Value::Cidr(ip, prefix) => Some(format!(
            "{}.{}.{}.{}/{}",
            (ip >> 24) & 0xFF,
            (ip >> 16) & 0xFF,
            (ip >> 8) & 0xFF,
            ip & 0xFF,
            prefix
        )),
        Value::Date(days) => Some(days.to_string()),
        Value::Time(ms) => {
            let total_secs = ms / 1000;
            Some(format!(
                "{:02}:{:02}:{:02}",
                total_secs / 3600,
                (total_secs / 60) % 60,
                total_secs % 60
            ))
        }
        Value::Decimal(v) => Some(Value::Decimal(*v).display_string()),
        Value::DecimalText(v) => Some(v.clone()),
        Value::EnumValue(i) => Some(format!("enum({})", i)),
        Value::Array(_) => None,
        Value::TimestampMs(ms) => Some(ms.to_string()),
        Value::Ipv4(ip) => Some(format!(
            "{}.{}.{}.{}",
            (ip >> 24) & 0xFF,
            (ip >> 16) & 0xFF,
            (ip >> 8) & 0xFF,
            ip & 0xFF
        )),
        Value::Ipv6(bytes) => Some(format!("{}", std::net::Ipv6Addr::from(*bytes))),
        Value::Subnet(ip, mask) => {
            let prefix = mask.leading_ones();
            Some(format!(
                "{}.{}.{}.{}/{}",
                (ip >> 24) & 0xFF,
                (ip >> 16) & 0xFF,
                (ip >> 8) & 0xFF,
                ip & 0xFF,
                prefix
            ))
        }
        Value::Port(p) => Some(p.to_string()),
        Value::Latitude(micro) => Some(format!("{:.6}", *micro as f64 / 1_000_000.0)),
        Value::Longitude(micro) => Some(format!("{:.6}", *micro as f64 / 1_000_000.0)),
        Value::GeoPoint(lat, lon) => Some(format!(
            "{:.6},{:.6}",
            *lat as f64 / 1_000_000.0,
            *lon as f64 / 1_000_000.0
        )),
        Value::Country2(c) => Some(String::from_utf8_lossy(c).to_string()),
        Value::Country3(c) => Some(String::from_utf8_lossy(c).to_string()),
        Value::Lang2(c) => Some(String::from_utf8_lossy(c).to_string()),
        Value::Lang5(c) => Some(String::from_utf8_lossy(c).to_string()),
        Value::Currency(c) => Some(String::from_utf8_lossy(c).to_string()),
        Value::AssetCode(code) => Some(code.clone()),
        Value::Money(_) => Some(value.display_string()),
        Value::ColorAlpha([r, g, b, a]) => Some(format!("#{:02X}{:02X}{:02X}{:02X}", r, g, b, a)),
        Value::BigInt(v) => Some(v.to_string()),
        Value::KeyRef(pair) => Some(format!("{}:{}", pair.0, pair.1)),
        Value::DocRef(col, id) => Some(format!("{}#{}", col, id)),
        Value::TableRef(name) => Some(name.clone()),
        Value::PageRef(page_id) => Some(format!("page:{}", page_id)),
        Value::Secret(_) | Value::Password(_) => Some("***".to_string()),
        Value::Temperature(value) => Some(value.to_string()),
        Value::Cron(value) => Some(value.to_string()),
    }
}

/// Borrow-only text view — only covers variants whose value is already
/// a `String` field (no allocations). Used by `runtime_partial_cmp` to
/// avoid cloning text values when comparing.
pub fn runtime_value_text_str(value: &Value) -> Option<&str> {
    match value {
        Value::Text(s) => Some(s.as_ref()),
        Value::NodeRef(s) | Value::EdgeRef(s) | Value::TableRef(s) => Some(s.as_str()),
        Value::Email(s) | Value::Url(s) => Some(s.as_str()),
        _ => None,
    }
}

/// Like `runtime_value_text` but returns `Cow::Borrowed` when the value
/// already holds a `String` (Text, Email, Url, ref types) — zero alloc for
/// the common case in Like/StartsWith/EndsWith/Contains hot-path filters.
pub fn runtime_value_text_cow(value: &Value) -> Option<std::borrow::Cow<'_, str>> {
    if let Some(s) = runtime_value_text_str(value) {
        return Some(std::borrow::Cow::Borrowed(s));
    }
    runtime_value_text(value).map(std::borrow::Cow::Owned)
}

/// Abbreviated sort key for a text slice: first 8 bytes in big-endian as a
/// `u64`. Shorter strings are zero-padded. Comparing this key first avoids
/// a full `str::cmp` in the typical case where the first 8 bytes differ —
/// mirrors PostgreSQL varlena abbreviated key optimisation (varlena.c:98-130).
#[inline]
pub fn text_abbrev_key(s: &str) -> u64 {
    let bytes = s.as_bytes();
    let len = bytes.len().min(8);
    let mut key = [0u8; 8];
    key[..len].copy_from_slice(&bytes[..len]);
    u64::from_be_bytes(key)
}

pub fn table_column_name(field: &FieldRef) -> Option<&str> {
    match field {
        FieldRef::TableColumn { column, .. } => Some(column.as_str()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_equality_preserves_formatted_comparisons() {
        for kind in [Value::RowRef, Value::VectorRef, Value::DocRef] {
            let value = kind("tenant:a#1".into(), u64::MAX);
            for other in [
                value.clone(),
                kind("tenant:a#2".into(), u64::MAX),
                kind("tenant:a#1".into(), u64::MAX - 1),
                Value::RowRef("tenant:a#1".into(), u64::MAX),
                Value::VectorRef("tenant:a#1".into(), u64::MAX),
                Value::DocRef("tenant:a#1".into(), u64::MAX),
            ] {
                let expected = runtime_value_text(&value) == runtime_value_text(&other);
                assert_eq!(runtime_values_equal(&value, &other), expected);
                assert_eq!(
                    compare_runtime_values(&value, &other, CompareOp::Ne, &Some),
                    !expected
                );
            }
        }
    }
}
