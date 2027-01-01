pub(super) const FAILED_TRANSACTION: &str =
    "current transaction is aborted, commands ignored until end of transaction block";

fn definition_sqlstate(detail: &str) -> Option<&'static str> {
    let (exists, missing) = if detail.starts_with("schema ") {
        ("42P06", "3F000")
    } else if detail.starts_with("policy ") || detail.starts_with("server ") {
        ("42710", "42704")
    } else if detail.starts_with("foreign table ") {
        ("42P07", "42704")
    } else if detail.starts_with("savepoint ") {
        ("XX000", "3B001")
    } else if detail.starts_with("fdw object '") || detail.starts_with("fdw wrapper '") {
        return Some("42704");
    } else if detail.starts_with("fdw option '") {
        return Some("HV002");
    } else if detail.starts_with("view ") && detail.contains(" is not materialized") {
        return Some("0A000");
    } else {
        return None;
    };
    if detail.ends_with(" already exists") {
        Some(exists)
    } else if detail.ends_with(" does not exist") {
        Some(missing)
    } else {
        None
    }
}

pub(crate) fn classify_sqlstate(msg: &str) -> &'static str {
    if msg.starts_with("commit_uncertain: ") {
        return "XX000";
    }
    if msg.starts_with("read-only violation:") {
        return "25006";
    }
    if msg.ends_with("CREATE INDEX CONCURRENTLY cannot run inside a transaction block") {
        return "25001";
    }
    if msg.ends_with("retry CREATE INDEX CONCURRENTLY") {
        return "40001";
    }
    if msg.contains("CREATE INDEX CONCURRENTLY supports only") {
        return "0A000";
    }
    if msg.ends_with("could not obtain row lock") {
        return "55P03";
    }
    if msg.ends_with("concurrent row change during locking lookup") {
        return "40001";
    }
    if msg.ends_with("FOR UPDATE requires SELECT * on one declared table") {
        return "0A000";
    }
    if msg.contains(FAILED_TRANSACTION) {
        return "25P02";
    }
    let lower = msg.to_ascii_lowercase();
    if lower.contains("duration:query_cancelled:request_deadline") {
        return "57014";
    }
    let detail = lower.strip_prefix("query error: ").unwrap_or(&lower);
    let definition = lower.strip_prefix("not found: ").unwrap_or(detail);
    if let Some(code) = definition_sqlstate(definition) {
        code
    } else if detail.starts_with("temporary tables do not support ") {
        "0A000"
    } else if detail.starts_with("foreign key violation:") {
        "23503"
    } else if detail.starts_with("cannot insert a non-default value into identity column '")
        || detail.starts_with("cannot update identity column '")
    {
        "428C9"
    } else if detail.starts_with("identity sequence for '") && detail.ends_with("' is exhausted") {
        "2200H"
    } else if matches!(
        detail,
        "on conflict do update cannot affect a row twice"
            | "scalar subquery returned more than one row"
            | "merge command cannot affect row a second time"
    ) {
        "21000"
    } else if detail.starts_with("serialization conflict:") {
        "40001"
    } else if detail.starts_with("batch insert violates uniqueness rule '")
        || ((detail.starts_with("primary key '") || detail.starts_with("unique constraint '"))
            && detail.contains("' violated on collection '"))
        || detail.starts_with("duplicate key violates ")
        || (detail.starts_with("cannot create unique index '")
            && detail.contains(" share the same ("))
    {
        "23505"
    } else if detail.starts_with("missing required column '")
        || (detail.starts_with("column '")
            && (detail.ends_with("' cannot be null") || detail.contains("' can't be not null: ")))
        || (detail.starts_with("primary key '") && detail.contains("' requires non-null column '"))
    {
        "23502"
    } else if detail.starts_with("column '") && detail.ends_with(": check constraint violated") {
        "23514"
    } else if detail == "division by zero" {
        "22012"
    } else if detail.starts_with("numeric overflow in ")
        || detail.ends_with(" failed: numeric overflow")
    {
        "22003"
    } else if detail == "invalid regular expression" {
        "2201B"
    } else if matches!(
        detail,
        "field position must not be zero" | "character number must be positive"
    ) {
        "22023"
    } else if matches!(
        detail,
        "null character not permitted"
            | "requested character not valid for encoding"
            | "requested character too large for encoding"
    ) {
        "54000"
    } else if detail == "operator ~ requires text operands"
        || detail.starts_with("nullif cannot compare arguments of types ")
        || detail.starts_with("operator isdistinctfrom not defined for ")
        || detail.starts_with("operator isnotdistinctfrom not defined for ")
        || detail.starts_with("unary neg not defined for ")
    {
        "42883"
    } else if detail.starts_with("join aggregate column ") && detail.ends_with(" is ambiguous") {
        "42702"
    } else if detail.starts_with("join aggregate column ")
        && detail.contains(" must appear in group by")
    {
        "42803"
    } else if detail == "cannot determine type of empty array" {
        "42P18"
    } else if detail == "array function requires an array argument" {
        "42883"
    } else if detail == "multidimensional arrays are unsupported" {
        "0A000"
    } else if detail == "having requires a boolean expression"
        || detail == "where requires a boolean expression"
        || detail == "array elements have incompatible types"
        || detail.starts_with("greatest cannot compare arguments of types ")
        || detail.starts_with("least cannot compare arguments of types ")
        || lower.contains("filter requires a boolean expression")
    {
        "42804"
    } else if detail == "duplicate column in create table as" {
        "42701"
    } else if lower.contains("aggregate functions are not allowed in filter")
        || detail == "aggregate functions are not allowed in where"
        || detail.starts_with("subquery uses ungrouped column ")
    {
        "42803"
    } else if lower.contains("filter requires an aggregate function") {
        "42809"
    } else if detail.starts_with("join aggregate column ") && detail.ends_with(" does not exist") {
        "42703"
    } else if lower.contains("order by position ") && lower.contains(" is not in the select list") {
        "42P10"
    } else if detail.starts_with("function ") && detail.ends_with(" does not exist") {
        "42883"
    } else if lower.contains("not found") || lower.contains("does not exist") {
        "42P01"
    } else if lower.contains("parse") || lower.contains("expected") || lower.contains("syntax") {
        "42601"
    } else if lower.contains("already exists") {
        "42P07"
    } else if lower.contains("permission") || lower.contains("auth") {
        "28000"
    } else {
        "XX000"
    }
}
