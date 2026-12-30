use crate::types::DataType;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionKind {
    Scalar,
    Aggregate,
    Window,
    Volatile,
}

#[derive(Debug, Clone, Copy)]
pub struct FunctionEntry {
    pub name: &'static str,
    pub arg_types: &'static [DataType],
    pub return_type: DataType,
    pub kind: FunctionKind,
    pub variadic: bool,
}

const fn entry(
    name: &'static str,
    arg_types: &'static [DataType],
    return_type: DataType,
    kind: FunctionKind,
    variadic: bool,
) -> FunctionEntry {
    FunctionEntry {
        name,
        arg_types,
        return_type,
        kind,
        variadic,
    }
}

const fn scalar(name: &'static str, args: &'static [DataType], result: DataType) -> FunctionEntry {
    entry(name, args, result, FunctionKind::Scalar, false)
}

const fn variadic(
    name: &'static str,
    args: &'static [DataType],
    result: DataType,
) -> FunctionEntry {
    entry(name, args, result, FunctionKind::Scalar, true)
}

const fn aggregate(
    name: &'static str,
    args: &'static [DataType],
    result: DataType,
) -> FunctionEntry {
    entry(name, args, result, FunctionKind::Aggregate, false)
}

const fn volatile(
    name: &'static str,
    args: &'static [DataType],
    result: DataType,
) -> FunctionEntry {
    entry(name, args, result, FunctionKind::Volatile, false)
}

const ARGS_INT: &[DataType] = &[DataType::Integer];
const ARGS_FLOAT: &[DataType] = &[DataType::Float];
const ARGS_DECIMAL: &[DataType] = &[DataType::Decimal];
const ARGS_TWO_INTS: &[DataType] = &[DataType::Integer, DataType::Integer];
const ARGS_FLOAT_INT: &[DataType] = &[DataType::Float, DataType::Integer];
const ARGS_DECIMAL_INT: &[DataType] = &[DataType::Decimal, DataType::Integer];
const ARGS_BIGINT: &[DataType] = &[DataType::BigInt];
const ARGS_ARRAY: &[DataType] = &[DataType::Array];
const ARGS_ARRAY_INT: &[DataType] = &[DataType::Array, DataType::Integer];
const ARGS_TEXT: &[DataType] = &[DataType::Text];
const ARGS_TWO_TEXT: &[DataType] = &[DataType::Text, DataType::Text];
const ARGS_THREE_TEXT: &[DataType] = &[DataType::Text, DataType::Text, DataType::Text];
const ARGS_TWO_TEXT_INT: &[DataType] = &[DataType::Text, DataType::Text, DataType::Integer];
const ARGS_TEXT_INT: &[DataType] = &[DataType::Text, DataType::Integer];
const ARGS_TEXT_TWO_INT: &[DataType] = &[DataType::Text, DataType::Integer, DataType::Integer];
const ARGS_NONE: &[DataType] = &[];
const ARGS_TWO_FLOATS: &[DataType] = &[DataType::Float, DataType::Float];
const ARGS_GEO_PAIR: &[DataType] = &[DataType::GeoPoint, DataType::GeoPoint];
const ARGS_FOUR_FLOATS: &[DataType] = &[
    DataType::Float,
    DataType::Float,
    DataType::Float,
    DataType::Float,
];
const ARGS_GEO_WITHIN: &[DataType] = &[DataType::GeoPoint, DataType::Array];
const ARGS_TIME_BUCKET: &[DataType] = &[DataType::Text, DataType::Timestamp];
const ARGS_H3_INDEX: &[DataType] = &[DataType::Float, DataType::Float, DataType::Integer];
const ARGS_H3_CELL: &[DataType] = &[DataType::UnsignedInteger];
const ARGS_H3_RING: &[DataType] = &[DataType::UnsignedInteger, DataType::Integer];
const ARGS_H3_POINT: &[DataType] = &[DataType::GeoPoint, DataType::Integer];
const ARGS_VERIFY_PWD: &[DataType] = &[DataType::Password, DataType::Text];
const ARGS_MONEY: &[DataType] = &[DataType::Money];
const ARGS_TEMPERATURE: &[DataType] = &[DataType::Temperature];
const ARGS_TEMPERATURE_VALUE: &[DataType] = &[DataType::Temperature, DataType::Text];
const ARGS_ONE_TEXT: &[DataType] = &[DataType::Text];
const ARGS_TWO_TEXT_ANY: &[DataType] = &[DataType::Text, DataType::Text];

const ARGS_JSON_TEXT: &[DataType] = &[DataType::Text];
const ARGS_JSON_JSON: &[DataType] = &[DataType::Json];
const ARGS_JSON_EXTRACT_TEXT: &[DataType] = &[DataType::Text, DataType::Text];
const ARGS_JSON_EXTRACT_JSON: &[DataType] = &[DataType::Json, DataType::Text];
const ARGS_CONTAINS_TEXT: &[DataType] = &[DataType::Text, DataType::Text];
const ARGS_CONTAINS_JSON: &[DataType] = &[DataType::Json, DataType::Text];
const ARGS_CONTAINS_ARRAY: &[DataType] = &[DataType::Array, DataType::Text];
const ARGS_JSON_SET_TEXT: &[DataType] = &[DataType::Text, DataType::Text, DataType::Unknown];
const ARGS_JSON_SET_JSON: &[DataType] = &[DataType::Json, DataType::Text, DataType::Unknown];

pub const FUNCTION_CATALOG: &[FunctionEntry] = &[
    aggregate("COUNT", ARGS_INT, DataType::Integer),
    aggregate("COUNT", ARGS_TEXT, DataType::Integer),
    aggregate("COUNT", ARGS_FLOAT, DataType::Integer),
    aggregate("SUM", ARGS_INT, DataType::Integer),
    aggregate("SUM", ARGS_BIGINT, DataType::BigInt),
    aggregate("SUM", ARGS_FLOAT, DataType::Float),
    aggregate("AVG", ARGS_INT, DataType::Float),
    aggregate("AVG", ARGS_FLOAT, DataType::Float),
    aggregate("MIN", ARGS_INT, DataType::Integer),
    aggregate("MIN", ARGS_FLOAT, DataType::Float),
    aggregate("MIN", ARGS_TEXT, DataType::Text),
    aggregate("MAX", ARGS_INT, DataType::Integer),
    aggregate("MAX", ARGS_FLOAT, DataType::Float),
    aggregate("MAX", ARGS_TEXT, DataType::Text),
    aggregate("STDDEV", ARGS_FLOAT, DataType::Float),
    aggregate("VARIANCE", ARGS_FLOAT, DataType::Float),
    aggregate("GROUP_CONCAT", ARGS_TWO_TEXT, DataType::Text),
    aggregate("STRING_AGG", ARGS_TWO_TEXT, DataType::Text),
    scalar("UPPER", ARGS_TEXT, DataType::Text),
    scalar("REGEXP_LIKE", ARGS_TWO_TEXT, DataType::Boolean),
    scalar("STARTS_WITH", ARGS_TWO_TEXT, DataType::Boolean),
    scalar("STRPOS", ARGS_TWO_TEXT, DataType::Integer),
    scalar("ASCII", ARGS_TEXT, DataType::Integer),
    scalar("CHR", ARGS_INT, DataType::Text),
    scalar("TRANSLATE", ARGS_THREE_TEXT, DataType::Text),
    scalar("SPLIT_PART", ARGS_TWO_TEXT_INT, DataType::Text),
    scalar("LOWER", ARGS_TEXT, DataType::Text),
    scalar("LENGTH", ARGS_TEXT, DataType::Integer),
    scalar("CHAR_LENGTH", ARGS_TEXT, DataType::Integer),
    scalar("CHARACTER_LENGTH", ARGS_TEXT, DataType::Integer),
    scalar("OCTET_LENGTH", ARGS_TEXT, DataType::Integer),
    scalar("CARDINALITY", ARGS_ARRAY, DataType::Integer),
    scalar("ARRAY_LENGTH", ARGS_ARRAY_INT, DataType::Integer),
    scalar("BIT_LENGTH", ARGS_TEXT, DataType::Integer),
    scalar("SUBSTRING", ARGS_TWO_TEXT, DataType::Text),
    scalar("SUBSTRING", ARGS_TEXT_INT, DataType::Text),
    scalar("SUBSTRING", ARGS_TEXT_TWO_INT, DataType::Text),
    scalar("SUBSTR", ARGS_TEXT_INT, DataType::Text),
    scalar("SUBSTR", ARGS_TEXT_TWO_INT, DataType::Text),
    scalar("POSITION", ARGS_TWO_TEXT, DataType::Integer),
    scalar("TRIM", ARGS_TEXT, DataType::Text),
    scalar("TRIM", ARGS_TWO_TEXT, DataType::Text),
    scalar("LTRIM", ARGS_TEXT, DataType::Text),
    scalar("LTRIM", ARGS_TWO_TEXT, DataType::Text),
    scalar("RTRIM", ARGS_TEXT, DataType::Text),
    scalar("RTRIM", ARGS_TWO_TEXT, DataType::Text),
    scalar("BTRIM", ARGS_TEXT, DataType::Text),
    scalar("BTRIM", ARGS_TWO_TEXT, DataType::Text),
    variadic("CONCAT", ARGS_TEXT, DataType::Text),
    variadic("CONCAT_WS", ARGS_TEXT, DataType::Text),
    scalar("REVERSE", ARGS_TEXT, DataType::Text),
    scalar("LEFT", ARGS_TEXT_INT, DataType::Text),
    scalar("RIGHT", ARGS_TEXT_INT, DataType::Text),
    scalar("QUOTE_LITERAL", ARGS_TEXT, DataType::Text),
    variadic("COALESCE", ARGS_TEXT, DataType::Text),
    scalar(
        "NULLIF",
        &[DataType::Unknown, DataType::Unknown],
        DataType::Unknown,
    ),
    variadic("GREATEST", &[DataType::Unknown], DataType::Unknown),
    variadic("LEAST", &[DataType::Unknown], DataType::Unknown),
    scalar("ABS", ARGS_INT, DataType::Integer),
    scalar("ABS", ARGS_FLOAT, DataType::Float),
    scalar("ROUND", ARGS_FLOAT, DataType::Float),
    scalar("ROUND", ARGS_DECIMAL, DataType::Decimal),
    scalar("ROUND", ARGS_TWO_INTS, DataType::Integer),
    scalar("ROUND", ARGS_FLOAT_INT, DataType::Float),
    scalar("ROUND", ARGS_DECIMAL_INT, DataType::Decimal),
    scalar("FLOOR", ARGS_FLOAT, DataType::Float),
    scalar("FLOOR", ARGS_DECIMAL, DataType::Decimal),
    scalar("CEIL", ARGS_FLOAT, DataType::Float),
    scalar("CEIL", ARGS_DECIMAL, DataType::Decimal),
    scalar("SQRT", ARGS_FLOAT, DataType::Float),
    scalar("POWER", ARGS_TWO_FLOATS, DataType::Float),
    scalar("POW", ARGS_TWO_FLOATS, DataType::Float),
    scalar("EXP", ARGS_FLOAT, DataType::Float),
    scalar("LN", ARGS_FLOAT, DataType::Float),
    scalar("LOG", ARGS_FLOAT, DataType::Float),
    scalar("LOG", ARGS_TWO_FLOATS, DataType::Float),
    scalar("LOG10", ARGS_FLOAT, DataType::Float),
    scalar("SIN", ARGS_FLOAT, DataType::Float),
    scalar("COS", ARGS_FLOAT, DataType::Float),
    scalar("TAN", ARGS_FLOAT, DataType::Float),
    scalar("ASIN", ARGS_FLOAT, DataType::Float),
    scalar("ARCSIN", ARGS_FLOAT, DataType::Float),
    scalar("ACOS", ARGS_FLOAT, DataType::Float),
    scalar("ARCCOS", ARGS_FLOAT, DataType::Float),
    scalar("ATAN", ARGS_FLOAT, DataType::Float),
    scalar("ARCTAN", ARGS_FLOAT, DataType::Float),
    scalar("ATAN2", ARGS_TWO_FLOATS, DataType::Float),
    scalar("COT", ARGS_FLOAT, DataType::Float),
    scalar("DEGREES", ARGS_FLOAT, DataType::Float),
    scalar("RADIANS", ARGS_FLOAT, DataType::Float),
    scalar("PI", ARGS_NONE, DataType::Float),
    volatile("NOW", ARGS_NONE, DataType::TimestampMs),
    volatile("CURRENT_TIMESTAMP", ARGS_NONE, DataType::TimestampMs),
    volatile("CURRENT_DATE", ARGS_NONE, DataType::Date),
    volatile("UUIDV7", ARGS_NONE, DataType::Uuid),
    volatile("UUID_V7", ARGS_NONE, DataType::Uuid),
    volatile("GEN_RANDOM_UUID", ARGS_NONE, DataType::Uuid),
    volatile("CURRENT_TENANT", ARGS_NONE, DataType::Text),
    volatile("CURRENT_USER", ARGS_NONE, DataType::Text),
    volatile("SESSION_USER", ARGS_NONE, DataType::Text),
    volatile("CURRENT_ROLE", ARGS_NONE, DataType::Text),
    scalar("TIME_BUCKET", ARGS_TIME_BUCKET, DataType::TimestampMs),
    scalar(
        "DATE_TRUNC",
        &[DataType::Text, DataType::Unknown],
        DataType::TimestampMs,
    ),
    scalar(
        "EXTRACT",
        &[DataType::Text, DataType::Unknown],
        DataType::DecimalText,
    ),
    scalar("GEO_DISTANCE", ARGS_GEO_PAIR, DataType::Float),
    scalar("GEO_DISTANCE", ARGS_FOUR_FLOATS, DataType::Float),
    scalar("GEO_BEARING", ARGS_FOUR_FLOATS, DataType::Float),
    scalar("HAVERSINE", ARGS_FOUR_FLOATS, DataType::Float),
    scalar("VINCENTY", ARGS_FOUR_FLOATS, DataType::Float),
    variadic("POLYGON", ARGS_FLOAT, DataType::Array),
    scalar("GEO_WITHIN", ARGS_GEO_WITHIN, DataType::Boolean),
    scalar("H3_INDEX", ARGS_H3_INDEX, DataType::UnsignedInteger),
    scalar("H3_CELL", ARGS_H3_POINT, DataType::UnsignedInteger),
    scalar("H3_PARENT", ARGS_H3_RING, DataType::UnsignedInteger),
    scalar("H3_TO_LATLNG", ARGS_H3_CELL, DataType::Array),
    scalar("H3_RING", ARGS_H3_RING, DataType::Array),
    volatile("VERIFY_PASSWORD", ARGS_VERIFY_PWD, DataType::Boolean),
    scalar("MONEY", ARGS_ONE_TEXT, DataType::Money),
    scalar("CRON", ARGS_TEXT, DataType::Cron),
    scalar("CRON", ARGS_TWO_TEXT, DataType::Cron),
    scalar(
        "CRON_NEXT",
        &[DataType::Cron, DataType::TimestampMs],
        DataType::TimestampMs,
    ),
    scalar(
        "CRON_NEXT",
        &[DataType::Cron, DataType::Timestamp],
        DataType::TimestampMs,
    ),
    scalar(
        "CRON_OVERLAPS",
        &[DataType::Cron, DataType::TimestampMs, DataType::TimestampMs],
        DataType::Boolean,
    ),
    scalar(
        "CRON_OVERLAPS",
        &[DataType::Cron, DataType::Timestamp, DataType::Timestamp],
        DataType::Boolean,
    ),
    scalar(
        "CRON_OVERLAPS",
        &[DataType::Cron, DataType::TimestampMs, DataType::Timestamp],
        DataType::Boolean,
    ),
    scalar(
        "CRON_OVERLAPS",
        &[DataType::Cron, DataType::Timestamp, DataType::TimestampMs],
        DataType::Boolean,
    ),
    scalar("TEMPERATURE", ARGS_ONE_TEXT, DataType::Temperature),
    scalar("TEMPERATURE_UNIT", ARGS_TEMPERATURE, DataType::Text),
    scalar("TEMPERATURE_VALUE", ARGS_TEMPERATURE_VALUE, DataType::Float),
    scalar("MONEY", ARGS_TWO_TEXT_ANY, DataType::Money),
    scalar("MONEY_ASSET", ARGS_MONEY, DataType::AssetCode),
    scalar("MONEY_MINOR", ARGS_MONEY, DataType::BigInt),
    scalar("MONEY_SCALE", ARGS_MONEY, DataType::Integer),
    scalar("JSON_PARSE", ARGS_JSON_TEXT, DataType::Json),
    scalar("JSON_EXTRACT", ARGS_JSON_EXTRACT_TEXT, DataType::Text),
    scalar("JSON_EXTRACT", ARGS_JSON_EXTRACT_JSON, DataType::Text),
    scalar("JSON_EXTRACT_TEXT", ARGS_JSON_EXTRACT_TEXT, DataType::Text),
    scalar("JSON_EXTRACT_TEXT", ARGS_JSON_EXTRACT_JSON, DataType::Text),
    scalar("CONTAINS", ARGS_CONTAINS_TEXT, DataType::Boolean),
    scalar("CONTAINS", ARGS_CONTAINS_JSON, DataType::Boolean),
    scalar("CONTAINS", ARGS_CONTAINS_ARRAY, DataType::Boolean),
    scalar("JSON_REMOVE", ARGS_JSON_TEXT, DataType::Json),
    scalar("JSON_REMOVE", ARGS_JSON_JSON, DataType::Json),
    variadic("JSON_REMOVE", ARGS_JSON_EXTRACT_TEXT, DataType::Json),
    variadic("JSON_REMOVE", ARGS_JSON_EXTRACT_JSON, DataType::Json),
    scalar("JSON_SET", ARGS_JSON_SET_TEXT, DataType::Json),
    scalar("JSON_SET", ARGS_JSON_SET_JSON, DataType::Json),
    scalar("JSON_ARRAY_LENGTH", ARGS_JSON_TEXT, DataType::Integer),
    scalar("JSON_ARRAY_LENGTH", ARGS_JSON_JSON, DataType::Integer),
    scalar("JSON_ARRAY_LENGTH", ARGS_ARRAY, DataType::Integer),
    scalar("JSON_TYPEOF", ARGS_JSON_TEXT, DataType::Text),
    scalar("JSON_TYPEOF", ARGS_JSON_JSON, DataType::Text),
    scalar("JSON_TYPEOF", ARGS_ARRAY, DataType::Text),
    scalar("JSONB_TYPEOF", ARGS_JSON_TEXT, DataType::Text),
    scalar("JSONB_TYPEOF", ARGS_JSON_JSON, DataType::Text),
    scalar("JSONB_TYPEOF", ARGS_ARRAY, DataType::Text),
    variadic(
        "JSON_EXTRACT_PATH_TEXT",
        &[DataType::Array, DataType::Text],
        DataType::Text,
    ),
    variadic(
        "JSONB_EXTRACT_PATH_TEXT",
        &[DataType::Array, DataType::Text],
        DataType::Text,
    ),
    variadic(
        "JSON_EXTRACT_PATH_TEXT",
        ARGS_JSON_EXTRACT_TEXT,
        DataType::Text,
    ),
    variadic(
        "JSON_EXTRACT_PATH_TEXT",
        ARGS_JSON_EXTRACT_JSON,
        DataType::Text,
    ),
    variadic(
        "JSONB_EXTRACT_PATH_TEXT",
        ARGS_JSON_EXTRACT_TEXT,
        DataType::Text,
    ),
    variadic(
        "JSONB_EXTRACT_PATH_TEXT",
        ARGS_JSON_EXTRACT_JSON,
        DataType::Text,
    ),
    variadic("JSON_BUILD_ARRAY", &[DataType::Unknown], DataType::Json),
    variadic("JSON_BUILD_OBJECT", &[DataType::Unknown], DataType::Json),
    scalar("JSON_VALID", ARGS_TEXT, DataType::Boolean),
    variadic("JSON_ARRAY", &[DataType::Unknown], DataType::Json),
    variadic("JSON_OBJECT", &[DataType::Unknown], DataType::Json),
];

pub fn lookup(name: &str) -> Vec<&'static FunctionEntry> {
    FUNCTION_CATALOG
        .iter()
        .filter(|e| e.name.eq_ignore_ascii_case(name))
        .collect()
}

pub fn resolve(name: &str, arg_types: &[DataType]) -> Option<&'static FunctionEntry> {
    crate::coercion_spine::resolve_function(name, arg_types).map(|(entry, _)| entry)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookup_is_case_insensitive_and_returns_overloads() {
        let count = lookup("count");
        assert!(count.len() >= 3);
        assert!(count.iter().all(|entry| entry.name == "COUNT"));
        assert!(lookup("missing_function").is_empty());
    }

    #[test]
    fn catalog_pins_key_function_kinds_and_variadic_flags() {
        let now = lookup("NOW").into_iter().next().expect("NOW");
        assert_eq!(now.kind, FunctionKind::Volatile);
        assert!(now.arg_types.is_empty());
        assert_eq!(now.return_type, DataType::TimestampMs);

        let coalesce = lookup("COALESCE").into_iter().next().expect("COALESCE");
        assert_eq!(coalesce.kind, FunctionKind::Scalar);
        assert!(coalesce.variadic);
        assert_eq!(coalesce.return_type, DataType::Text);

        let sum = lookup("SUM")
            .into_iter()
            .find(|entry| entry.arg_types == [DataType::BigInt])
            .expect("SUM(bigint)");
        assert_eq!(sum.kind, FunctionKind::Aggregate);
        assert_eq!(sum.return_type, DataType::BigInt);
    }

    #[test]
    fn resolve_delegates_to_coercion_spine() {
        let abs_int = resolve("ABS", &[DataType::Integer]).expect("ABS(int)");
        assert_eq!(abs_int.return_type, DataType::Integer);

        let abs_float = resolve("ABS", &[DataType::Float]).expect("ABS(float)");
        assert_eq!(abs_float.return_type, DataType::Float);

        assert!(resolve("ABS", &[DataType::Text]).is_none());
        assert!(resolve("DOES_NOT_EXIST", &[DataType::Integer]).is_none());
    }
}
