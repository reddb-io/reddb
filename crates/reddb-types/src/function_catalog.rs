//! Function catalog — static table of built-in scalar / aggregate
//! function signatures used by the Fase 3 expression typer to
//! resolve `Expr::FunctionCall` nodes to a concrete return type.
//!
//! Mirrors PostgreSQL's `pg_proc` catalog with a deliberately
//! narrow row shape: a single (name, arg_types, return_type, kind)
//! entry per overload. Multiple entries may share the same name —
//! the resolver picks the one whose argument types match (after
//! implicit coercion) using the `func_select_candidate` heuristic
//! described in the roadmap (parte 4 of the plan file).
//!
//! The table is `const &[FunctionEntry]` so it lives in the
//! read-only segment and lookups stay cache-friendly. Linear
//! scan is fine for the ~30 entries the catalog covers today.
//! Future weeks can switch to a `HashMap<&'static str, &[…]>`
//! grouped by name when the table grows past ~500 entries.
//!
//! ## Coverage today
//!
//! Aggregates: COUNT, SUM, AVG, MIN, MAX (the five SQL-standard
//! ones). Each has multiple overloads for the numeric category.
//!
//! Scalars covered:
//!
//! - String: UPPER, LOWER, LENGTH, COALESCE
//! - Math:   ABS, ROUND, FLOOR, CEIL
//! - Time:   NOW, CURRENT_TIMESTAMP, CURRENT_DATE, TIME_BUCKET
//! - Geo:    GEO_DISTANCE, GEO_BEARING, HAVERSINE, GEO_WITHIN, POLYGON
//! - Misc:   VERIFY_PASSWORD
//!
//! Variadic functions (COALESCE, GREATEST, LEAST, CONCAT) are
//! marked with `variadic: true` and the resolver treats their
//! `arg_types` slice as a description of the *uniform* element
//! type — the catalog can't enumerate every arity, so the typer
//! checks each call-site argument against `arg_types[0]` instead.
//!
//! ## What's NOT in this catalog
//!
//! - User-defined functions (CREATE FUNCTION) — separate runtime
//!   table, queried after the static catalog yields no match.
//! - Polymorphic signatures (anyelement, anyarray) — Fase 3 W4.
//! - Operator functions backing `+`, `-`, `*` — those go in
//!   `pg_operator` equivalent which we haven't built yet.

use crate::types::DataType;

/// Function classification — affects resolver behavior and
/// downstream planner cost estimation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionKind {
    /// Pure scalar function: same input → same output, no side
    /// effects, no row-context dependency. The planner is free
    /// to constant-fold or push-down through joins.
    Scalar,
    /// Aggregate function: consumes a Vec of input values, produces
    /// a single output. Only valid in projection lists / HAVING /
    /// window frames.
    Aggregate,
    /// Window function: like aggregate but evaluates over an
    /// ORDER BY frame. Stays in projection lists only.
    Window,
    /// Side-effecting / time-dependent function: NOW(), RANDOM().
    /// The planner cannot cache results across rows.
    Volatile,
}

/// One signature in the static function catalog.
#[derive(Debug, Clone, Copy)]
pub struct FunctionEntry {
    pub name: &'static str,
    pub arg_types: &'static [DataType],
    pub return_type: DataType,
    pub kind: FunctionKind,
    /// The last argument type repeats for additional arguments.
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

// ── Argument-list constants used by multiple entries ──
// These are static slices so the FunctionEntry::arg_types pointer
// stays the same across overloads sharing identical signatures.
// The compiler interns the slice symbols so there's no duplicate
// storage even if multiple entries reference the same array.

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
// `GEO_WITHIN(point, POLYGON(...))` — the polygon arrives as the flat
// `[lat0, lon0, …]` array `POLYGON` builds.
const ARGS_GEO_WITHIN: &[DataType] = &[DataType::GeoPoint, DataType::Array];
const ARGS_TIME_BUCKET: &[DataType] = &[DataType::Text, DataType::Timestamp];
// H3 hexagonal index scalars (#1575). Cell ids are u64.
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

// JSON function signatures (Phase 1.4 PG parity).
//
// RedDB accepts both Text and Json inputs interchangeably — the evaluator
// parses text on the fly. We list the Text overload in the catalog so
// existing text-column calls resolve without a cast; an explicit Json
// overload is included for schemas that actually use the Json type.
const ARGS_JSON_TEXT: &[DataType] = &[DataType::Text];
const ARGS_JSON_JSON: &[DataType] = &[DataType::Json];
const ARGS_JSON_EXTRACT_TEXT: &[DataType] = &[DataType::Text, DataType::Text];
const ARGS_JSON_EXTRACT_JSON: &[DataType] = &[DataType::Json, DataType::Text];
const ARGS_CONTAINS_TEXT: &[DataType] = &[DataType::Text, DataType::Text];
const ARGS_CONTAINS_JSON: &[DataType] = &[DataType::Json, DataType::Text];
const ARGS_CONTAINS_ARRAY: &[DataType] = &[DataType::Array, DataType::Text];
// JSON_SET takes (json, path, value). Value type is Unknown — the evaluator
// coerces any scalar at runtime (int, float, bool, text, or another json).
const ARGS_JSON_SET_TEXT: &[DataType] = &[DataType::Text, DataType::Text, DataType::Unknown];
const ARGS_JSON_SET_JSON: &[DataType] = &[DataType::Json, DataType::Text, DataType::Unknown];

/// The static function catalog. Append-only; removing a row is a
/// breaking change that may invalidate cached plans referencing
/// the function. Each block is grouped by category for readability.
pub const FUNCTION_CATALOG: &[FunctionEntry] = &[
    // ─────────────────────────────────────────────────────────────
    // Aggregate functions
    // ─────────────────────────────────────────────────────────────
    //
    // COUNT(*) and COUNT(col) are both modelled as `Integer →
    // Integer` here; the parser distinguishes the star form via
    // a separate Projection variant so the catalog doesn't need
    // a magic asterisk overload.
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
    // ─────────────────────────────────────────────────────────────
    // Scalar — string
    // ─────────────────────────────────────────────────────────────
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
    // COALESCE is variadic over a uniform element type. The
    // resolver matches each call-site arg against arg_types[0]
    // (any concrete type), and the return type is propagated
    // from the first non-null argument's type at typing time.
    variadic("COALESCE", ARGS_TEXT, DataType::Text),
    scalar(
        "NULLIF",
        &[DataType::Unknown, DataType::Unknown],
        DataType::Unknown,
    ),
    variadic("GREATEST", &[DataType::Unknown], DataType::Unknown),
    variadic("LEAST", &[DataType::Unknown], DataType::Unknown),
    // ─────────────────────────────────────────────────────────────
    // Scalar — math
    // ─────────────────────────────────────────────────────────────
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
    // ─────────────────────────────────────────────────────────────
    // Scalar — time
    // ─────────────────────────────────────────────────────────────
    //
    // NOW / CURRENT_TIMESTAMP / CURRENT_DATE are no-arg volatile
    // scalars that read the wall clock at evaluation time. The
    // planner must not constant-fold them across rows.
    volatile("NOW", ARGS_NONE, DataType::TimestampMs),
    volatile("CURRENT_TIMESTAMP", ARGS_NONE, DataType::TimestampMs),
    volatile("CURRENT_DATE", ARGS_NONE, DataType::Date),
    // RFC 9562 time-ordered UUIDv7 (monotonic sub-ms counter) + random UUIDv4.
    volatile("UUIDV7", ARGS_NONE, DataType::Uuid),
    volatile("UUID_V7", ARGS_NONE, DataType::Uuid),
    volatile("GEN_RANDOM_UUID", ARGS_NONE, DataType::Uuid),
    // Phase 2.5.3 multi-tenancy + PG session identity scalars. Marked
    // Volatile so the planner cannot constant-fold them across rows
    // — the thread-local value is hot-swappable per statement.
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
    // ─────────────────────────────────────────────────────────────
    // Scalar — geo
    // ─────────────────────────────────────────────────────────────
    scalar("GEO_DISTANCE", ARGS_GEO_PAIR, DataType::Float),
    scalar("GEO_DISTANCE", ARGS_FOUR_FLOATS, DataType::Float),
    scalar("GEO_BEARING", ARGS_FOUR_FLOATS, DataType::Float),
    scalar("HAVERSINE", ARGS_FOUR_FLOATS, DataType::Float),
    scalar("VINCENTY", ARGS_FOUR_FLOATS, DataType::Float),
    // Geofencing (PRD #1939, #1945). `POLYGON` is variadic over its
    // coordinate list and yields the flat `[lat0, lon0, …]` array that
    // `GEO_WITHIN` tests a point against, returning a plain boolean so
    // the predicate composes with the rest of the WHERE clause.
    variadic("POLYGON", ARGS_FLOAT, DataType::Array),
    scalar("GEO_WITHIN", ARGS_GEO_WITHIN, DataType::Boolean),
    // H3 hexagonal index scalars (PRD #1574 slice 1, #1575). Pure
    // wrappers over `crate::geo::h3`. H3_INDEX returns a u64 cell id;
    // H3_TO_LATLNG returns a [lat, lon] array; H3_RING returns the
    // kRing as an array of cell ids.
    scalar("H3_INDEX", ARGS_H3_INDEX, DataType::UnsignedInteger),
    scalar("H3_CELL", ARGS_H3_POINT, DataType::UnsignedInteger),
    scalar("H3_PARENT", ARGS_H3_RING, DataType::UnsignedInteger),
    scalar("H3_TO_LATLNG", ARGS_H3_CELL, DataType::Array),
    scalar("H3_RING", ARGS_H3_RING, DataType::Array),
    // ─────────────────────────────────────────────────────────────
    // Scalar — security
    // ─────────────────────────────────────────────────────────────
    //
    // VERIFY_PASSWORD takes a hashed Password column + a candidate
    // plaintext Text and returns Boolean. Marked Volatile because
    // the underlying argon2id verify is intentionally slow and the
    // planner should not cache results.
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
    // ─────────────────────────────────────────────────────────────
    // Scalar — JSON (Phase 1.4 PG parity)
    // ─────────────────────────────────────────────────────────────
    //
    // JSON_PARSE(text) → Json
    //   Explicit string-to-JSON conversion. Unlike JSON_VALID, invalid JSON is
    //   a runtime error in evaluator paths that can surface errors.
    scalar("JSON_PARSE", ARGS_JSON_TEXT, DataType::Json),
    // JSON_EXTRACT(json_or_text, path) → Text
    //   Returns the value at `path` serialised as JSON text. Scalar strings
    //   come back with surrounding quotes; scalar numbers/booleans come back
    //   as bare tokens. Returns NULL when the path does not resolve.
    scalar("JSON_EXTRACT", ARGS_JSON_EXTRACT_TEXT, DataType::Text),
    scalar("JSON_EXTRACT", ARGS_JSON_EXTRACT_JSON, DataType::Text),
    // JSON_EXTRACT_TEXT(json_or_text, path) → Text
    //   Same as JSON_EXTRACT but strings come back unquoted (PG `->>` style).
    scalar("JSON_EXTRACT_TEXT", ARGS_JSON_EXTRACT_TEXT, DataType::Text),
    scalar("JSON_EXTRACT_TEXT", ARGS_JSON_EXTRACT_JSON, DataType::Text),
    scalar("CONTAINS", ARGS_CONTAINS_TEXT, DataType::Boolean),
    scalar("CONTAINS", ARGS_CONTAINS_JSON, DataType::Boolean),
    scalar("CONTAINS", ARGS_CONTAINS_ARRAY, DataType::Boolean),
    // JSON_SET(json_or_text, path, value) → Json
    //   Immutable update — returns a new JSON blob with `value` written at `path`.
    //   Creates missing parent objects/arrays on the path.
    scalar("JSON_SET", ARGS_JSON_SET_TEXT, DataType::Json),
    scalar("JSON_SET", ARGS_JSON_SET_JSON, DataType::Json),
    // JSON_ARRAY_LENGTH(json) → Integer
    scalar("JSON_ARRAY_LENGTH", ARGS_JSON_TEXT, DataType::Integer),
    scalar("JSON_ARRAY_LENGTH", ARGS_JSON_JSON, DataType::Integer),
    scalar("JSON_ARRAY_LENGTH", ARGS_ARRAY, DataType::Integer),
    // JSON_TYPEOF(json) → Text ("null" | "boolean" | "number" | "string" | "array" | "object")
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
    // JSON_VALID(text) → Boolean — returns true if the argument parses.
    scalar("JSON_VALID", ARGS_TEXT, DataType::Boolean),
    // JSON_ARRAY(any*) → Json — variadic array constructor.
    // Resolver uses arg_types[0] as the template; Unknown means "any scalar".
    variadic("JSON_ARRAY", &[DataType::Unknown], DataType::Json),
    // JSON_OBJECT(key, value, ...) → Json — variadic k/v pair object constructor.
    variadic("JSON_OBJECT", &[DataType::Unknown], DataType::Json),
];

/// Look up a function by name, returning the slice of overloads
/// (possibly empty). The resolver walks this slice and picks the
/// best match using its own coercion logic.
pub fn lookup(name: &str) -> Vec<&'static FunctionEntry> {
    FUNCTION_CATALOG
        .iter()
        .filter(|e| e.name.eq_ignore_ascii_case(name))
        .collect()
}

/// Resolve a function call to the best-matching overload. Returns
/// `None` when no overload matches the call-site argument types
/// (after implicit coercion).
///
/// **As of issue #82, this function delegates to
/// `coercion_spine::resolve_function`**. The spine owns the
/// coercion-aware overload-picking rule that used to live inline
/// here; the catalog itself is now a pure registry of `pg_proc`-style
/// rows. Callers that need the per-argument implicit-cast list
/// (which the runtime evaluator must apply before dispatch) should
/// call `coercion_spine::resolve_function` directly — this wrapper
/// only returns the entry to preserve the existing call-site
/// signature.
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
