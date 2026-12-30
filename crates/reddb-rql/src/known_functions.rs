//! The names a statement may call as a function.

use crate::sql_lowering;
use reddb_types::DataType;
use std::collections::HashSet;
use std::sync::LazyLock;

/// How a function answers the same call a second time, for the same caller and
/// while no table that the statement names has changed.
#[derive(Clone, Copy, PartialEq)]
enum Again {
    /// With the same value, so one answer can serve two callers.
    Same,
    /// Maybe with another one: it makes a new value, reads the clock or a state
    /// of its own, or changes something.
    Anew,
}

/// Functions outside the signature catalog: aggregates, functions that need
/// the database or the session, and internal names.
const UNCATALOGED: &[(&str, Again)] = {
    use Again::{Anew, Same};
    &[
        ("ADD", Same),
        ("SUB", Same),
        ("MUL", Same),
        ("DIV", Same),
        ("MOD", Same),
        ("CASE", Same),
        ("CAST", Same),
        ("CURRENT_TIME", Anew),
        ("USER", Same),
        ("GEO_DISTANCE_VINCENTY", Same),
        ("GEO_MIDPOINT", Same),
        ("__COLLATE_C", Same),
        ("LIKE", Same),
        ("ILIKE", Same),
        ("ENDS_WITH", Same),
        ("CRON_OCCURRENCES", Same),
        ("TIME_BUCKET_GAPFILL", Same),
        ("LOCF", Same),
        ("INTERPOLATE", Same),
        ("CONFIG", Anew),
        ("KV", Anew),
        ("__SECRET_REF", Anew),
        ("__KV_REF", Anew),
        ("PG_ADVISORY_LOCK", Anew),
        ("PG_TRY_ADVISORY_LOCK", Anew),
        ("PG_ADVISORY_UNLOCK", Anew),
        ("PG_ADVISORY_UNLOCK_ALL", Anew),
        ("EMBED", Same),
        ("ML_CLASSIFY", Anew),
        ("ML_PREDICT_PROBA", Anew),
        ("SEMANTIC_CACHE_GET", Anew),
        ("SEMANTIC_CACHE_PUT", Anew),
        ("CA_REGISTER", Anew),
        ("CA_DROP", Anew),
        ("CA_STATE", Anew),
        ("CA_LIST", Anew),
        ("CA_REFRESH", Anew),
        ("CA_QUERY", Anew),
        ("TS_ADAPTIVE_STATS", Anew),
        ("TS_ADAPTIVE_RESET", Anew),
        ("TS_ADAPTIVE_WINDOW", Anew),
        ("TS_HLL_MERGE_EVAL", Same),
        ("LIST_HYPERTABLES", Anew),
        ("SHOW_HYPERTABLES", Anew),
        ("LIST_MODELS", Anew),
        ("SHOW_MODELS", Anew),
        ("HYPERTABLE_PRUNE_CHUNKS", Anew),
        ("HYPERTABLE_DROP_CHUNKS_BEFORE", Anew),
        ("HYPERTABLE_SWEEP_EXPIRED", Anew),
        ("HYPERTABLE_SHOW_CHUNKS", Anew),
        ("HYPERTABLE_SWEEP_ALL_EXPIRED", Anew),
        ("HYPERTABLE_SET_TTL", Anew),
        ("HYPERTABLE_GET_TTL", Anew),
        ("HYPERTABLE_CHUNKS_EXPIRING_WITHIN", Anew),
        ("HLL_COUNT", Same),
        ("TDIGEST_QUANTILE", Same),
        ("JSON_TYPE", Same),
        ("HISTOGRAM_QUANTILE", Same),
        ("HISTOGRAM_MEAN", Same),
        ("HISTOGRAM_COUNT", Same),
        ("MODEL_REGISTER", Anew),
        ("MODEL_DROP", Anew),
        ("RED.LCA", Anew),
    ]
};

/// Functions that the catalog calls volatile because of the planner. For one
/// caller and the same arguments they have one answer.
const SAME_FOR_A_CALLER: &[&str] = &[
    "CURRENT_ROLE",
    "CURRENT_TENANT",
    "CURRENT_USER",
    "SESSION_USER",
    "VERIFY_PASSWORD",
];

/// Names with a meaning in one place only: `= ANY(…)`, `= SOME(…)`,
/// `ARRAY(SELECT json_array_elements_text(…))`, `SELECT FREQ(…)` of a sketch,
/// and `PASSWORD('…')` and `SECRET('…')` as a stored value.
const BOUND_TO_A_PLACE: &[&str] = &[
    "ANY",
    "SOME",
    "JSON_ARRAY_ELEMENTS_TEXT",
    "FREQ",
    "PASSWORD",
    "SECRET",
];

/// What an argument of a function in [`SIGNATURES`] must be.
#[derive(Clone, Copy)]
enum Takes {
    Any,
    Text,
    Whole,
}

/// The arguments of the functions that need the database: how many of them a
/// call must have, and all that it may have. They answer NULL for a wrong
/// argument, which doesn't tell it from "nothing found".
const SIGNATURES: &[(&str, usize, &[Takes])] = {
    use Takes::{Any, Text, Whole};
    &[
        ("PG_ADVISORY_LOCK", 1, &[Whole]),
        ("PG_TRY_ADVISORY_LOCK", 1, &[Whole]),
        ("PG_ADVISORY_UNLOCK", 1, &[Whole]),
        ("PG_ADVISORY_UNLOCK_ALL", 0, &[]),
        ("ML_CLASSIFY", 2, &[Text, Any]),
        ("ML_PREDICT_PROBA", 2, &[Text, Any]),
        ("SEMANTIC_CACHE_GET", 2, &[Any, Any]),
        ("SEMANTIC_CACHE_PUT", 4, &[Any, Any, Any, Any]),
        (
            "CA_REGISTER",
            6,
            &[Text, Text, Text, Text, Text, Text, Text, Text],
        ),
        ("CA_DROP", 1, &[Text]),
        ("CA_STATE", 1, &[Text]),
        ("CA_LIST", 0, &[]),
        ("CA_REFRESH", 1, &[Text, Whole, Whole]),
        ("CA_QUERY", 3, &[Text, Whole, Text]),
        ("TS_ADAPTIVE_STATS", 0, &[]),
        ("TS_ADAPTIVE_RESET", 0, &[]),
        (
            "TS_ADAPTIVE_WINDOW",
            7,
            &[Text, Text, Text, Any, Text, Whole, Whole, Text, Whole],
        ),
        ("TS_HLL_MERGE_EVAL", 3, &[Any, Any, Whole]),
        ("LIST_HYPERTABLES", 0, &[]),
        ("SHOW_HYPERTABLES", 0, &[]),
        ("LIST_MODELS", 0, &[]),
        ("SHOW_MODELS", 0, &[]),
        ("HYPERTABLE_PRUNE_CHUNKS", 3, &[Text, Whole, Whole]),
        ("HYPERTABLE_DROP_CHUNKS_BEFORE", 2, &[Text, Whole]),
        ("HYPERTABLE_SWEEP_EXPIRED", 1, &[Text, Whole]),
        ("HYPERTABLE_SHOW_CHUNKS", 1, &[Text]),
        ("HYPERTABLE_SWEEP_ALL_EXPIRED", 0, &[Whole]),
        ("HYPERTABLE_SET_TTL", 2, &[Text, Any]),
        ("HYPERTABLE_GET_TTL", 1, &[Text]),
        (
            "HYPERTABLE_CHUNKS_EXPIRING_WITHIN",
            3,
            &[Text, Whole, Whole],
        ),
        ("MODEL_REGISTER", 3, &[Text, Text, Text, Text, Text]),
        ("MODEL_DROP", 1, &[Text]),
        ("RED.LCA", 2, &[Text, Text]),
    ]
};

/// Whether a function in [`SIGNATURES`] gets an argument of a type that it
/// doesn't take. `name` is in capitals. NULL is of every type.
pub fn has_wrong_argument(name: &str, arguments: &[DataType]) -> bool {
    let Some((_, _, takes)) = SIGNATURES.iter().find(|(known, ..)| *known == name) else {
        return false;
    };
    let takes: &[Takes] = match (name, arguments) {
        ("CA_REFRESH", [_, DataType::Text]) => &[Takes::Text, Takes::Text],
        ("CA_REFRESH", [_, _, DataType::Text]) => &[Takes::Text, Takes::Whole, Takes::Text],
        _ => takes,
    };
    arguments.iter().zip(takes).any(|(argument, takes)| {
        *argument != DataType::Nullable
            && match takes {
                Takes::Any => false,
                Takes::Text => *argument != DataType::Text,
                Takes::Whole => !matches!(
                    argument,
                    DataType::Integer | DataType::BigInt | DataType::UnsignedInteger
                ),
            }
    })
}

/// Functions that answer NULL for correct arguments without a NULL: nobody is
/// logged in, nothing is stored or found, the text isn't JSON.
const MAY_BE_NULL: &[&str] = &[
    "ARRAY_LENGTH",
    "CA_QUERY",
    "CA_STATE",
    "CONFIG",
    "CURRENT_ROLE",
    "CURRENT_TENANT",
    "CURRENT_USER",
    "EMBED",
    "H3_CELL",
    "H3_PARENT",
    "HLL_COUNT",
    "HYPERTABLE_GET_TTL",
    "JSON_ARRAY_LENGTH",
    "JSON_EXTRACT",
    "JSON_EXTRACT_TEXT",
    "JSON_EXTRACT_PATH_TEXT",
    "JSONB_EXTRACT_PATH_TEXT",
    "JSON_SET",
    "JSON_TYPE",
    "KV",
    "NULLIF",
    "PG_ADVISORY_LOCK",
    "RED.LCA",
    "SEMANTIC_CACHE_GET",
    "SESSION_USER",
    "SUBSTRING",
    "TDIGEST_QUANTILE",
    "TEMPERATURE",
    "TS_ADAPTIVE_WINDOW",
    "USER",
];

/// Whether NULL is an answer of this function, and not a failure, when no
/// argument is NULL. `name` is in capitals.
pub fn may_be_null(name: &str) -> bool {
    MAY_BE_NULL.contains(&name) || name.starts_with("__")
}

/// Whether an expression can call `name`, in any letter case.
pub fn is_function(name: &str) -> bool {
    static NAMES: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
        reddb_types::function_catalog::FUNCTION_CATALOG
            .iter()
            .map(|entry| entry.name)
            .chain(UNCATALOGED.iter().map(|(name, _)| *name))
            .collect()
    });
    let upper = name.to_ascii_uppercase();
    NAMES.contains(upper.as_str())
        || crate::parser::is_aggregate_function(&upper)
        || matches!(
            name,
            sql_lowering::AGGREGATE_FILTER | sql_lowering::ARRAY_AGG_DISTINCT
        )
        || sql_lowering::array_agg_order(name).is_some()
        || reddb_types::sql_array::is_array_function(name)
        || sql_lowering::is_sql_json_function(name)
        || sql_lowering::is_sql_temporal_function(name)
}

/// Whether a second call of `name` must run for itself, because the answer of
/// the first one may not be its own. In any letter case.
pub fn answers_anew(name: &str) -> bool {
    static NAMES: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
        use reddb_types::function_catalog::{FunctionKind, FUNCTION_CATALOG};
        FUNCTION_CATALOG
            .iter()
            .filter(|entry| entry.kind == FunctionKind::Volatile)
            .map(|entry| entry.name)
            .filter(|name| !SAME_FOR_A_CALLER.contains(name))
            .chain(
                UNCATALOGED
                    .iter()
                    .filter(|(_, again)| *again == Again::Anew)
                    .map(|(name, _)| *name),
            )
            // `RED.LCA`, and the word before its parenthesis.
            .flat_map(|name| [Some(name), name.rsplit_once('.').map(|(_, last)| last)])
            .flatten()
            .collect()
    });
    // Longer than every name in the list.
    let mut upper = [0; 48];
    let Some(upper) = upper.get_mut(..name.len()) else {
        return false;
    };
    upper.copy_from_slice(name.as_bytes());
    upper.make_ascii_uppercase();
    std::str::from_utf8(upper).is_ok_and(|name| NAMES.contains(name))
}

/// Whether a statement may call such a function, or reads a setting, a secret
/// or a key with `$config`, `$secret` or `$kv`. It looks at the words only, so
/// it can say yes without a reason, for a word in a text or a comment.
pub fn may_answer_anew(sql: &str) -> bool {
    let is_word = |byte: &u8| byte.is_ascii_alphanumeric() || *byte == b'_';
    let mut rest = sql;
    // One pass, because every hit of the result cache runs this.
    while let Some(start) = rest.as_bytes().iter().position(is_word) {
        let reference = start > 0 && rest.as_bytes()[start - 1] == b'$';
        let from_word = &rest[start..];
        let end = from_word.bytes().position(|byte| !is_word(&byte));
        let (word, after) = from_word.split_at(end.unwrap_or(from_word.len()));
        rest = after;
        if reference && word.as_bytes()[0].is_ascii_alphabetic() {
            return true;
        }
        // The name can stand in quotes. A space, also one that is not ASCII, or
        // a comment can stand before the parenthesis.
        let after = after.as_bytes();
        let after = after.strip_prefix(b"\"").unwrap_or(after);
        let is_call = matches!(
            after.trim_ascii_start().first(),
            Some(b'(' | b'/' | b'-' | 0x0b | 0x80..)
        );
        // `CURRENT_DATE` needs no parenthesis.
        let alone = || {
            word.as_bytes()
                .get(..8)
                .is_some_and(|start| start.eq_ignore_ascii_case(b"current_"))
        };
        if (is_call || alone()) && answers_anew(word) {
            return true;
        }
    }
    false
}

/// How many arguments a call of `name` takes, at least and at most. `None` when
/// this isn't known here, as for an aggregate.
fn argument_count(name: &str) -> Option<(usize, usize)> {
    use reddb_types::function_catalog::FunctionKind::{Scalar, Volatile};
    let upper = name.to_ascii_uppercase();
    if let Some((_, least, takes)) = SIGNATURES.iter().find(|(known, ..)| *known == upper) {
        return Some((*least, takes.len()));
    }
    match upper.as_str() {
        "CURRENT_TIME" | "USER" => return Some((0, 0)),
        "HLL_COUNT" | "HISTOGRAM_MEAN" | "HISTOGRAM_COUNT" => return Some((1, 1)),
        "HISTOGRAM_QUANTILE" => return Some((2, 2)),
        "CONFIG" | "EMBED" | "TDIGEST_QUANTILE" => return Some((1, 2)),
        "ENDS_WITH" => return Some((2, 2)),
        // `SELECT CONTAINS('a') FROM f` asks a filter.
        "CONTAINS" => return Some((1, 2)),
        "KV" => return Some((2, 3)),
        // Points or coordinates.
        "GEO_DISTANCE"
        | "HAVERSINE"
        | "VINCENTY"
        | "GEO_DISTANCE_VINCENTY"
        | "GEO_BEARING"
        | "GEO_MIDPOINT" => return Some((2, 4)),
        // `TIME_BUCKET(5m)` reads the timestamp of the row.
        "TIME_BUCKET" => return Some((1, 2)),
        "TIME_BUCKET_GAPFILL" | "LOCF" | "INTERPOLATE" => return Some((1, 1)),
        "JSON_ARRAY" | "JSON_OBJECT" => return None,
        "JSON_ARRAY_LENGTH" | "JSON_TYPE" => return Some((1, 2)),
        "JSON_BUILD_ARRAY" | "JSON_BUILD_OBJECT" => return Some((0, usize::MAX)),
        "JSON_EXTRACT_PATH_TEXT" | "JSONB_EXTRACT_PATH_TEXT" => return Some((2, usize::MAX)),
        "JSONB_TYPEOF" => return Some((1, 1)),
        _ => {}
    }
    if sql_lowering::is_sql_json_function(name)
        || sql_lowering::is_sql_temporal_function(name)
        || reddb_types::sql_array::is_array_function(name)
    {
        return None;
    }
    let mut count: Option<(usize, usize)> = None;
    for entry in reddb_types::function_catalog::FUNCTION_CATALOG {
        if entry.name != upper {
            continue;
        }
        if !matches!(entry.kind, Scalar | Volatile) {
            return None;
        }
        let least = entry.arg_types.len();
        let most = if entry.variadic { usize::MAX } else { least };
        let (min, max) = count.unwrap_or((least, most));
        count = Some((min.min(least), max.max(most)));
    }
    count
}

/// Why a call of `name` with this many arguments can't have a value: the
/// function doesn't exist, or it takes another number of arguments.
pub(crate) fn refusal(name: &str, arguments: usize) -> Option<String> {
    let shown = name.to_ascii_lowercase();
    let shown = shown.escape_debug();
    if !may_be_called(name) {
        return Some(format!("function {shown} does not exist"));
    }
    if name.eq_ignore_ascii_case("JSON_BUILD_OBJECT") && !arguments.is_multiple_of(2) {
        return Some(format!("function {shown} takes key and value pairs"));
    }
    let (least, most) = argument_count(name)?;
    if (least..=most).contains(&arguments) {
        return None;
    }
    let takes = match (least, most) {
        (0, 0) => "no arguments".to_string(),
        (1, 1) => "1 argument".to_string(),
        (1, usize::MAX) => "at least 1 argument".to_string(),
        (_, usize::MAX) => format!("at least {least} arguments"),
        _ if least == most => format!("{least} arguments"),
        _ if least + 1 == most => format!("{least} or {most} arguments"),
        _ => format!("{least} to {most} arguments"),
    };
    Some(format!("function {shown} takes {takes}, not {arguments}"))
}

/// Every name that a statement can call as a function, without those for
/// internal use.
pub fn names() -> impl Iterator<Item = &'static str> {
    reddb_types::function_catalog::FUNCTION_CATALOG
        .iter()
        .map(|entry| entry.name)
        .chain(UNCATALOGED.iter().map(|(name, _)| *name))
        .chain([
            "JSONB_SET",
            "DATE_TRUNC",
            "DATE_BIN",
            "EXTRACT",
            "MAKE_INTERVAL_SECS",
            "CARDINALITY",
            "ARRAY_LENGTH",
        ])
        .filter(|name| !name.starts_with("__"))
}

/// Whether the parser accepts a call of `name`. The parser doesn't know the
/// place of the call, so a name bound to a place passes everywhere.
pub(crate) fn may_be_called(name: &str) -> bool {
    is_function(name)
        || BOUND_TO_A_PLACE
            .iter()
            .any(|bound| bound.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use crate::parser::{parse, parse_stored};
    use crate::ParseErrorKind;

    /// Every function that must run for each caller is found in a statement, in
    /// every spelling that the parser takes.
    #[test]
    fn a_call_that_answers_anew_is_found_behind_any_space() {
        let mut found = 0;
        for name in super::names() {
            let anew = super::answers_anew(name);
            found += usize::from(anew);
            let lower = name.to_ascii_lowercase();
            for call in [
                format!("{name}("),
                format!("{lower}("),
                format!("{lower} ("),
                format!("{lower}\n("),
                format!("{lower}\u{0b}("),
                format!("{lower}\u{2003}("),
                format!("{lower}/* note */("),
                format!("{lower} -- note\n("),
                format!("\"{lower}\"("),
            ] {
                let sql = format!("SELECT length({call}'a')) FROM t WHERE id = 1");
                assert_eq!(super::may_answer_anew(&sql), anew, "{sql:?}");
            }
        }
        assert!(found > 30, "{found}");
        for name in [
            "UUIDV7",
            "gen_random_uuid",
            "NOW",
            "KV",
            "PG_TRY_ADVISORY_LOCK",
        ] {
            assert!(super::answers_anew(name), "{name}");
        }
        for (sql, anew) in [
            ("SELECT CURRENT_DATE", true),
            ("SELECT current_timestamp FROM t", true),
            ("SELECT red . lca('a', 'b')", true),
            ("SELECT id FROM t WHERE v = $config.a.b", true),
            ("SELECT $red.secret.a", true),
            ("SELECT 1", false),
            ("SELECT id, balance FROM t WHERE id = $1", false),
            ("SELECT my_kv(1)", false),
            ("SELECT kv_id, count(*) FROM t", false),
            ("SELECT kv FROM t", false),
            ("SELECT CURRENT_USER, current_tenant()", false),
        ] {
            assert_eq!(super::may_answer_anew(sql), anew, "{sql}");
        }
    }

    #[test]
    fn every_schema_function_and_every_catalog_entry_can_be_called() {
        for entry in reddb_types::function_catalog::FUNCTION_CATALOG {
            assert!(super::is_function(entry.name), "{}", entry.name);
            assert!(super::is_function(&entry.name.to_ascii_lowercase()));
        }
        assert!(!super::is_function("FREQ") && super::may_be_called("freq"));
    }

    #[test]
    fn an_unknown_function_is_refused_in_every_place() {
        for sql in [
            "SELECT nope(n) FROM t",
            "SELECT n FROM t WHERE NOT (nope(n) = 1)",
            "SELECT n FROM t WHERE nope(n)",
            "SELECT n FROM t WHERE n IN (1, nope(n))",
            "SELECT n FROM t WHERE n BETWEEN 1 AND nope(n)",
            "SELECT n FROM t WHERE nope(n) IS NULL",
            "SELECT n FROM t WHERE LOWER(nope(n)) = 'a'",
            "SELECT n FROM t WHERE CASE WHEN nope(n) THEN TRUE ELSE FALSE END",
            "SELECT n FROM t WHERE n = (SELECT MAX(nope(m)) FROM u)",
            "SELECT n FROM t WHERE EXISTS (SELECT 1 FROM u WHERE nope(u.m) = 1)",
            "SELECT n FROM t GROUP BY nope(n)",
            "SELECT n, COUNT(*) FROM t GROUP BY n HAVING nope(n) = 1",
            "SELECT n FROM t ORDER BY nope(n)",
            "SELECT SUM(n) FILTER (WHERE nope(n) = 1) FROM t",
            "SELECT ROW_NUMBER() OVER (PARTITION BY nope(n)) FROM t",
            "SELECT * FROM t JOIN u ON t.n = u.n WHERE nope(t.n) = 1",
            "WITH v AS (SELECT nope(n) AS n FROM t) SELECT * FROM v",
            "SELECT n FROM t UNION SELECT nope(m) FROM u",
            "INSERT INTO t (n) VALUES (1), (nope(2))",
            "INSERT INTO t (n) SELECT nope(m) FROM u",
            "UPDATE t SET n = nope(n)",
            "UPDATE t SET n = 1 WHERE NOT (nope(n) = 1)",
            "DELETE FROM t WHERE NOT (nope(n) = 1)",
            "CREATE TABLE c (n INT CHECK (nope(n) > 0))",
            "CREATE VIEW v AS SELECT n FROM t WHERE nope(n) = 1",
            "CREATE POLICY p ON t USING (NOT (nope(n) = 1))",
            "EXPLAIN SELECT n FROM t WHERE nope(n) = 1",
            "SELECT pg_catalog.nope(n) FROM t",
            "SELECT \"nope\"(n) FROM t",
            "SELECT NOPE(n) FROM t",
        ] {
            let error = parse(sql).expect_err(sql);
            assert!(error.message.contains("does not exist"), "{sql}: {error}");
        }
        let error = parse("DELETE FROM t WHERE NOT (Nope(n) = 1)").unwrap_err();
        assert_eq!(error.kind, ParseErrorKind::FunctionCall);
        assert_eq!(error.to_string(), "function nope does not exist");
    }

    #[test]
    fn a_wrong_number_of_arguments_is_refused() {
        for (call, takes) in [
            ("SUBSTR(s)", "function substr takes 2 or 3 arguments, not 1"),
            ("LOWER()", "function lower takes 1 argument, not 0"),
            ("Lower(s, s)", "function lower takes 1 argument, not 2"),
            ("NOW(1)", "function now takes no arguments, not 1"),
            (
                "COALESCE()",
                "function coalesce takes at least 1 argument, not 0",
            ),
            (
                "GEO_DISTANCE(n)",
                "function geo_distance takes 2 to 4 arguments, not 1",
            ),
        ] {
            for sql in [
                format!("SELECT {call} FROM t"),
                format!("DELETE FROM t WHERE NOT ({call} = 1)"),
                format!("UPDATE t SET n = {call}"),
            ] {
                let error = parse(&sql).expect_err(&sql);
                assert_eq!(error.to_string(), takes, "{sql}");
            }
        }
    }

    #[test]
    fn a_right_number_of_arguments_is_accepted() {
        for call in [
            "SUBSTRING(s FROM 2 FOR 3)",
            "SUBSTRING(s, 'a.c')",
            "TRIM(BOTH 'x' FROM s)",
            "TRIM(s)",
            "POSITION('a' IN s)",
            "EXTRACT(year FROM at)",
            "DATE_TRUNC('day', at)",
            "time_bucket(5m)",
            "time_bucket(5m, at)",
            "CONCAT(s, 'a', n, n)",
            "JSON_ARRAY()",
            "JSON_OBJECT('a', 1)",
            "GEO_DISTANCE(place, 1.0, 2.0)",
            "HAVERSINE(1, 2, 3, 4)",
            "LOG(n)",
            "LOG(2, n)",
            "MONEY('BTC', '1')",
            "CRON('0 0 * * *')",
            "CONFIG(red.ai.default, 'x')",
            "KV(settings, name)",
            "COUNT(*)",
            "COUNT(DISTINCT n)",
            "STRING_AGG(s, ',')",
            "NOW()",
            "CURRENT_TIMESTAMP",
            "CURRENT_USER()",
        ] {
            let sql = format!("SELECT {call} FROM t");
            assert!(parse(&sql).is_ok(), "{sql}: {:?}", parse(&sql).err());
        }
    }

    #[test]
    fn known_names_are_accepted_in_any_case() {
        for sql in [
            "SELECT lower(name), Coalesce(a, b), nullif(a, b) FROM t",
            "SELECT n FROM t WHERE n = ANY($1) OR n = SOME($2)",
            "SELECT ARRAY(SELECT json_array_elements_text(tags)) FROM t",
            "SELECT FREQ('a') FROM clicks",
            "INSERT INTO t (a, b) VALUES (PASSWORD('x'), secret('y'))",
            "SELECT RANK() OVER (ORDER BY n), LAG(n) OVER (ORDER BY n) FROM t",
            "SELECT COUNT(DISTINCT n), ARRAY_AGG(n ORDER BY n DESC) FROM t",
            "SELECT name FROM t WHERE name ILIKE 'a%' AND name COLLATE \"C\" > 'b'",
            "SELECT body->>'a', body #>> '{a,b}' FROM t",
            "SELECT now(), CURRENT_TIMESTAMP, CURRENT_TENANT(), make_interval(secs => 5)",
            "SELECT red.lca('a', 'b')",
        ] {
            assert!(parse(sql).is_ok(), "{sql}: {:?}", parse(sql).err());
        }
    }

    #[test]
    fn stored_text_is_read_and_names_the_unknown_function() {
        let sql = "CREATE POLICY p ON t USING (nope(n) = LOWER(a) OR other(n) = 1)";
        let (parsed, unknown) = parse_stored(sql).unwrap();
        assert!(matches!(
            parsed.query,
            crate::ast::QueryExpr::CreatePolicy(_)
        ));
        assert_eq!(unknown.as_deref(), Some("function nope does not exist"));
        let (_, refused) = parse_stored("CREATE POLICY p ON t USING (LOWER(a, b) = 'x')").unwrap();
        assert_eq!(
            refused.as_deref(),
            Some("function lower takes 1 argument, not 2")
        );
        let (_, unknown) = parse_stored("CREATE POLICY p ON t USING (n = 1)").unwrap();
        assert_eq!(unknown, None);
        assert!(parse_stored("CREATE POLICY p ON").is_err());
    }

    #[test]
    fn sqlite_json_helpers_accept_expected_arities_and_reject_invalid() {
        for sql in [
            "SELECT JSON_VALID(raw) FROM t",
            "SELECT JSON_TYPE(raw) FROM t",
            "SELECT JSON_TYPE(raw, '$.a') FROM t",
            "SELECT JSON_ARRAY_LENGTH(raw) FROM t",
            "SELECT JSON_ARRAY_LENGTH(raw, '$.items') FROM t",
        ] {
            assert!(parse(sql).is_ok(), "{sql}: {:?}", parse(sql).err());
        }
        for sql in [
            "SELECT JSON_TYPE() FROM t",
            "SELECT JSON_TYPE(raw, '$.a', 1) FROM t",
            "SELECT JSON_ARRAY_LENGTH() FROM t",
            "SELECT JSON_ARRAY_LENGTH(raw, '$.items', 1) FROM t",
            "SELECT JSON_VALID() FROM t",
            "SELECT JSON_VALID(raw, 1) FROM t",
        ] {
            assert!(parse(sql).is_err(), "{sql} should be rejected");
        }
    }

    #[test]
    fn histogram_functions_are_recognized_with_arity_checks() {
        for sql in [
            "SELECT region, HISTOGRAM_STATE(latency_ms, 10, 50, 100) FROM metrics GROUP BY region",
            "SELECT HISTOGRAM_MERGE(h) FROM rollups",
            "SELECT HISTOGRAM_QUANTILE(h, 0.95), HISTOGRAM_MEAN(h), HISTOGRAM_COUNT(h) \
             FROM rollups",
            "SELECT histogram_quantile(histogram_merge(h), 0.95), \
                    histogram_mean(histogram_merge(h)), \
                    histogram_count(histogram_merge(h)) \
             FROM rollups",
        ] {
            assert!(parse(sql).is_ok(), "{sql}: {:?}", parse(sql).err());
        }
        for (sql, expected) in [
            (
                "SELECT HISTOGRAM_QUANTILE(h) FROM rollups",
                "function histogram_quantile takes 2 arguments, not 1",
            ),
            (
                "SELECT HISTOGRAM_QUANTILE(h, 0.5, 0.9) FROM rollups",
                "function histogram_quantile takes 2 arguments, not 3",
            ),
            (
                "SELECT HISTOGRAM_MEAN() FROM rollups",
                "function histogram_mean takes 1 argument, not 0",
            ),
            (
                "SELECT HISTOGRAM_MEAN(h, 1) FROM rollups",
                "function histogram_mean takes 1 argument, not 2",
            ),
            (
                "SELECT HISTOGRAM_COUNT() FROM rollups",
                "function histogram_count takes 1 argument, not 0",
            ),
            (
                "SELECT HISTOGRAM_COUNT(h, 1) FROM rollups",
                "function histogram_count takes 1 argument, not 2",
            ),
        ] {
            let error = parse(sql).expect_err(sql);
            assert_eq!(error.to_string(), expected, "{sql}");
        }
    }
}
