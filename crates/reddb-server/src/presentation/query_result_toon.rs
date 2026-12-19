//! Direct zero-allocation `ColumnarRow -> TOON / TOONL` encoder (`M-13A`).
//!
//! Streams [`RuntimeQueryResult`] directly from [`UnifiedRecord::columnar()`]
//! into any [`std::fmt::Write`] sink (including [`RedDBRuntime::serialize_query_json_with`]'s
//! budget-admitted `OwnedQueryBuffer`) without constructing intermediate
//! `JsonValue` / `BTreeMap` DOM trees or per-cell `String` allocations.
//!
//! Wire format parity:
//! - **TOON (`text/toon; charset=utf-8`)**: matches `reddb-client`'s canonical
//!   tabular TOON format (`[N]{c1,c2,...}:\n  v1,v2,...\n`) byte-for-byte on
//!   tabular results, and emits a compact TOON key-value summary for DML/DDL
//!   acknowledgements that return no rows.
//! - **TOONL (`application/toonl; charset=utf-8`)**: line-oriented streaming
//!   TOON using an unbounded tabular header (`[]{c1,c2,...}:\n`) followed by
//!   one newline-terminated row (`  v1,v2,...\n`) per record.

use std::fmt;
use std::sync::Arc;

use crate::query_payload_render::write_storage_value_json;
use crate::runtime::RuntimeQueryResult;
use crate::storage::query::unified::UnifiedRecord;
use reddb_types::serde_json::{write_i64, write_u64};
use reddb_types::Value as StorageValue;

const INLINE_COLUMN_SLOTS: usize = 16;

/// Negotiated wire format for HTTP `/query` and MCP tool outputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QueryResponseFormat {
    #[default]
    Json,
    Toon,
    Toonl,
}

impl QueryResponseFormat {
    /// Canonical MIME `Content-Type` header value for HTTP responses.
    #[inline]
    pub const fn content_type(self) -> &'static str {
        match self {
            Self::Json => "application/json",
            Self::Toon => "text/toon; charset=utf-8",
            Self::Toonl => "application/toonl; charset=utf-8",
        }
    }

    /// Canonical lowercase format name (`json`, `toon`, `toonl`).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Toon => "toon",
            Self::Toonl => "toonl",
        }
    }

    /// Parse an explicit format name (e.g. MCP tool `format` argument or
    /// `X-RedDB-Format` header).
    pub fn from_name(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.eq_ignore_ascii_case("json") {
            Some(Self::Json)
        } else if trimmed.eq_ignore_ascii_case("toon") {
            Some(Self::Toon)
        } else if trimmed.eq_ignore_ascii_case("toonl") {
            Some(Self::Toonl)
        } else {
            None
        }
    }

    /// Negotiate format from HTTP query parameters (`?format=toon|toonl`),
    /// `X-RedDB-Format` header, or RFC 9110 `Accept` header (in that precedence
    /// order), defaulting to [`Self::Json`].
    pub fn from_http_request(
        headers: &std::collections::BTreeMap<String, String>,
        query: &std::collections::BTreeMap<String, String>,
    ) -> Self {
        if let Some(fmt) = query.get("format").and_then(|v| Self::from_name(v)) {
            return fmt;
        }
        if let Some(fmt) = headers
            .get("x-reddb-format")
            .and_then(|v| Self::from_name(v))
        {
            return fmt;
        }
        Self::from_accept_header(headers.get("accept").map(String::as_str))
    }

    /// Negotiate response format from an HTTP `Accept` header per RFC 9110.
    ///
    /// - Missing, empty, or `*/*` defaults to [`Self::Json`] (zero breaking
    ///   change for existing clients).
    /// - Supports `text/toon`, `application/toon`, `application/toonl`,
    ///   `text/toonl`, `application/x-toonl`, and `application/json`.
    /// - Respects `q` quality weights (`0.0..=1.0`; `q=0` excludes a type),
    ///   prefers specific media types over wildcards at equal `q`, and breaks
    ///   equal-specificity ties by header appearance order.
    pub fn from_accept_header(accept: Option<&str>) -> Self {
        let Some(raw) = accept else {
            return Self::Json;
        };
        let raw = raw.trim();
        if raw.is_empty() {
            return Self::Json;
        }
        // Fast path: common exact headers without parameters or commas.
        if !raw.contains(',') && !raw.contains(';') {
            if raw.eq_ignore_ascii_case("application/json") || raw == "*/*" {
                return Self::Json;
            }
            if raw.eq_ignore_ascii_case("text/toon") || raw.eq_ignore_ascii_case("application/toon")
            {
                return Self::Toon;
            }
            if raw.eq_ignore_ascii_case("application/toonl")
                || raw.eq_ignore_ascii_case("text/toonl")
                || raw.eq_ignore_ascii_case("application/x-toonl")
            {
                return Self::Toonl;
            }
            return Self::Json;
        }

        // Candidate scoring: (q_milli: u16, specificity: u8, neg_order: usize, format)
        // Specificity: 2 = exact type/subtype, 1 = type/*, 0 = */*
        let mut best: Option<(u16, u8, usize, Self)> = None;
        for (order, part) in raw.split(',').enumerate() {
            let mut segments = part.split(';');
            let Some(media_raw) = segments.next() else {
                continue;
            };
            let media = media_raw.trim();
            if media.is_empty() {
                continue;
            }
            let mut q_milli: u16 = 1000;
            let mut valid_q = true;
            for param in segments {
                let param = param.trim();
                if let Some((k, v)) = param.split_once('=') {
                    if k.trim().eq_ignore_ascii_case("q") {
                        match parse_q_value_milli(v.trim()) {
                            Some(q) => q_milli = q,
                            None => valid_q = false,
                        }
                    }
                }
            }
            if !valid_q || q_milli == 0 {
                continue;
            }
            let candidate = if media.eq_ignore_ascii_case("text/toon")
                || media.eq_ignore_ascii_case("application/toon")
            {
                Some((2u8, Self::Toon))
            } else if media.eq_ignore_ascii_case("application/toonl")
                || media.eq_ignore_ascii_case("text/toonl")
                || media.eq_ignore_ascii_case("application/x-toonl")
            {
                Some((2u8, Self::Toonl))
            } else if media.eq_ignore_ascii_case("application/json")
                || media.eq_ignore_ascii_case("text/json")
            {
                Some((2u8, Self::Json))
            } else if media.eq_ignore_ascii_case("application/*")
                || media.eq_ignore_ascii_case("text/*")
            {
                Some((1u8, Self::Json))
            } else if media == "*/*" {
                Some((0u8, Self::Json))
            } else {
                None
            };

            let Some((specificity, fmt)) = candidate else {
                continue;
            };
            let should_replace = match best {
                None => true,
                Some((best_q, best_spec, best_order, _)) => {
                    q_milli > best_q
                        || (q_milli == best_q && specificity > best_spec)
                        || (q_milli == best_q && specificity == best_spec && order < best_order)
                }
            };
            if should_replace {
                best = Some((q_milli, specificity, order, fmt));
            }
        }
        best.map_or(Self::Json, |(_, _, _, fmt)| fmt)
    }
}

fn parse_q_value_milli(raw: &str) -> Option<u16> {
    let parsed: f32 = raw.parse().ok()?;
    if !parsed.is_finite() || !(0.0..=1.0).contains(&parsed) {
        return None;
    }
    Some((parsed * 1000.0).round() as u16)
}

/// Stack-inline schema-to-column index map avoiding heap allocations for tables
/// with up to [`INLINE_COLUMN_SLOTS`] (16) projected columns.
struct ColumnSlotCache {
    schema_ptr: usize,
    len: usize,
    inline: [Option<usize>; INLINE_COLUMN_SLOTS],
    spill: Vec<Option<usize>>,
}

impl ColumnSlotCache {
    #[inline]
    fn new() -> Self {
        Self {
            schema_ptr: 0,
            len: 0,
            inline: [None; INLINE_COLUMN_SLOTS],
            spill: Vec::new(),
        }
    }

    #[inline]
    fn resolve(&mut self, schema: &Arc<Vec<Arc<str>>>, columns: &[&str]) {
        let ptr = Arc::as_ptr(schema) as usize;
        if self.schema_ptr == ptr && self.len == columns.len() {
            return;
        }
        self.schema_ptr = ptr;
        self.len = columns.len();
        if columns.len() <= INLINE_COLUMN_SLOTS {
            self.spill.clear();
            for (idx, col) in columns.iter().enumerate() {
                // Mirror `UnifiedRecord::get`: last occurrence wins when schema
                // has duplicate names (e.g. sys key + user column).
                self.inline[idx] = schema.iter().rposition(|name| name.as_ref() == *col);
            }
        } else {
            self.spill.clear();
            self.spill.reserve(columns.len());
            for col in columns {
                self.spill
                    .push(schema.iter().rposition(|name| name.as_ref() == *col));
            }
        }
    }

    #[inline]
    fn slot(&self, col_idx: usize) -> Option<usize> {
        if self.len <= INLINE_COLUMN_SLOTS {
            self.inline[col_idx]
        } else {
            self.spill[col_idx]
        }
    }
}

/// Stream a [`RuntimeQueryResult`] directly as canonical TOON (`text/toon`)
/// into `out` without building an intermediate `JsonValue` DOM.
pub(crate) fn write_runtime_query_toon<W: fmt::Write + ?Sized>(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    out: &mut W,
) -> fmt::Result {
    write_runtime_query_toon_inner(result, entity_types, capabilities, false, out)
}

/// Stream a [`RuntimeQueryResult`] directly as line-oriented TOONL
/// (`application/toonl`) into `out` without building an intermediate
/// `JsonValue` DOM.
pub(crate) fn write_runtime_query_toonl<W: fmt::Write + ?Sized>(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    out: &mut W,
) -> fmt::Result {
    write_runtime_query_toon_inner(result, entity_types, capabilities, true, out)
}

fn write_runtime_query_toon_inner<W: fmt::Write + ?Sized>(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    streaming_lines: bool,
    out: &mut W,
) -> fmt::Result {
    let records = crate::presentation::query_view::filter_query_records(
        &result.result.records,
        entity_types,
        capabilities,
    );

    // Non-SELECT DML/DDL acknowledgements that return no rows emit a compact
    // TOON key-value summary instead of an empty `[0]{}:` table.
    if result.statement_type != "select" && records.is_empty() && result.result.columns.is_empty() {
        out.write_str("ok: true\nstatement: ")?;
        write_toon_str(out, result.statement)?;
        out.write_str("\naffected_rows: ")?;
        write_u64(out, result.affected_rows)?;
        out.write_char('\n')?;
        if let Some(bookmark) = result.bookmark.as_deref() {
            out.write_str("bookmark: ")?;
            write_toon_str(out, bookmark)?;
            out.write_char('\n')?;
        }
        if let Some(notice) = result.notice.as_deref() {
            out.write_str("notice: ")?;
            write_toon_str(out, notice)?;
            out.write_char('\n')?;
        }
        return Ok(());
    }

    // Resolve output column names: prefer explicit `result.columns`, falling
    // back to the first record's fields if a query omitted column metadata.
    let inferred: Vec<Arc<str>> = if result.result.columns.is_empty() {
        records
            .first()
            .map_or_else(Vec::new, UnifiedRecord::column_names)
    } else {
        Vec::new()
    };
    let mut col_refs_inline: [&str; INLINE_COLUMN_SLOTS] = [""; INLINE_COLUMN_SLOTS];
    let mut col_refs_spill: Vec<&str> = Vec::new();
    let col_count: usize;

    if !result.result.columns.is_empty() {
        col_count = result.result.columns.len();
        if col_count <= INLINE_COLUMN_SLOTS {
            for (idx, col) in result.result.columns.iter().enumerate() {
                col_refs_inline[idx] = col.as_str();
            }
        } else {
            col_refs_spill.reserve(col_count);
            for col in &result.result.columns {
                col_refs_spill.push(col.as_str());
            }
        }
    } else {
        col_count = inferred.len();
        if col_count <= INLINE_COLUMN_SLOTS {
            for (idx, col) in inferred.iter().enumerate() {
                col_refs_inline[idx] = col.as_ref();
            }
        } else {
            col_refs_spill.reserve(col_count);
            for col in &inferred {
                col_refs_spill.push(col.as_ref());
            }
        }
    }
    let columns: &[&str] = if col_count <= INLINE_COLUMN_SLOTS {
        &col_refs_inline[..col_count]
    } else {
        &col_refs_spill[..col_count]
    };

    let row_count = if streaming_lines {
        None
    } else {
        Some(records.len())
    };
    write_toon_header(row_count, columns, out)?;

    let mut slot_cache = ColumnSlotCache::new();
    for record in records.iter() {
        write_toon_record_row(record, columns, &mut slot_cache, out)?;
    }
    Ok(())
}

/// Write a TOON (`[N]{c1,c2}:\n`) or streaming TOONL (`[]{c1,c2}:\n`) header.
pub(crate) fn write_toon_header<W: fmt::Write + ?Sized>(
    row_count: Option<usize>,
    columns: &[&str],
    out: &mut W,
) -> fmt::Result {
    out.write_char('[')?;
    if let Some(count) = row_count {
        write_u64(out, count as u64)?;
    }
    out.write_str("]{")?;
    for (idx, col) in columns.iter().enumerate() {
        if idx > 0 {
            out.write_char(',')?;
        }
        write_toon_key(out, col)?;
    }
    out.write_str("}:\n")
}

/// Write one indented TOON row (`  v1,v2,...\n`) using direct O(1) columnar
/// indexing whenever `record` carries a schema-shared [`ColumnarRow`].
fn write_toon_record_row<W: fmt::Write + ?Sized>(
    record: &UnifiedRecord,
    columns: &[&str],
    slot_cache: &mut ColumnSlotCache,
    out: &mut W,
) -> fmt::Result {
    out.write_str("  ")?;
    if let Some(columnar) = record.columnar() {
        slot_cache.resolve(columnar.schema, columns);
        for (col_idx, col_name) in columns.iter().enumerate() {
            if col_idx > 0 {
                out.write_char(',')?;
            }
            let cell = slot_cache
                .slot(col_idx)
                .and_then(|val_idx| columnar.values.get(val_idx))
                .or_else(|| record.get(col_name));
            match cell {
                Some(value) => write_storage_value_toon(out, value)?,
                None => out.write_str("null")?,
            }
        }
    } else {
        for (col_idx, col_name) in columns.iter().enumerate() {
            if col_idx > 0 {
                out.write_char(',')?;
            }
            match record.get(col_name) {
                Some(value) => write_storage_value_toon(out, value)?,
                None => out.write_str("null")?,
            }
        }
    }
    out.write_char('\n')
}

/// Adapter that wraps a [`fmt::Write`] sink and escapes every written character
/// as a TOON double-quoted string body on the fly (zero intermediate `String`).
struct ToonQuotedBodyWriter<'a, W: fmt::Write + ?Sized> {
    out: &'a mut W,
}

impl<W: fmt::Write + ?Sized> fmt::Write for ToonQuotedBodyWriter<'_, W> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        write_toon_escaped_body(self.out, s)
    }
}

/// Stream a [`StorageValue`] directly into `out` in TOON scalar syntax with
/// zero per-cell heap allocations on primitive, text, UUID, IP, color, geo,
/// and decimal values.
pub(crate) fn write_storage_value_toon<W: fmt::Write + ?Sized>(
    out: &mut W,
    value: &StorageValue,
) -> fmt::Result {
    match value {
        StorageValue::Null => out.write_str("null"),
        StorageValue::Boolean(b) => out.write_str(if *b { "true" } else { "false" }),
        StorageValue::Integer(v)
        | StorageValue::BigInt(v)
        | StorageValue::Timestamp(v)
        | StorageValue::TimestampMs(v)
        | StorageValue::Duration(v) => write_i64(out, *v),
        StorageValue::UnsignedInteger(v) | StorageValue::Phone(v) => write_u64(out, *v),
        StorageValue::Date(d) => write_i64(out, i64::from(*d)),
        StorageValue::Time(t) => write_u64(out, u64::from(*t)),
        StorageValue::EnumValue(e) => write_u64(out, u64::from(*e)),
        StorageValue::Port(p) => write_u64(out, u64::from(*p)),
        StorageValue::PageRef(p) => write_u64(out, u64::from(*p)),
        StorageValue::Float(v) => write_toon_f64(out, *v),
        StorageValue::Latitude(micro) | StorageValue::Longitude(micro) => {
            write_toon_f64(out, *micro as f64 / 1_000_000.0)
        }
        StorageValue::Text(s) => write_toon_str(out, s),
        StorageValue::Email(s)
        | StorageValue::Url(s)
        | StorageValue::AssetCode(s)
        | StorageValue::NodeRef(s)
        | StorageValue::EdgeRef(s)
        | StorageValue::TableRef(s) => write_toon_str(out, s),
        // Mask secrets and passwords identically to the JSON wire surface.
        StorageValue::Secret(_) | StorageValue::Password(_) => out.write_str("***"),
        StorageValue::Uuid(bytes) => {
            let mut hex_buf = [0u8; 32];
            encode_hex_to_slice(bytes, &mut hex_buf);
            // SAFETY: `encode_hex_to_slice` emits strictly lowercase ASCII hex digits.
            let hex_str = std::str::from_utf8(&hex_buf).expect("ascii hex");
            write_toon_str(out, hex_str)
        }
        StorageValue::Blob(bytes) => write_toon_hex_bytes(out, bytes),
        StorageValue::Color([r, g, b]) => write!(out, "#{r:02X}{g:02X}{b:02X}"),
        StorageValue::ColorAlpha([r, g, b, a]) => write!(out, "#{r:02X}{g:02X}{b:02X}{a:02X}"),
        StorageValue::Ipv4(ip) => write!(
            out,
            "{}.{}.{}.{}",
            (ip >> 24) & 0xFF,
            (ip >> 16) & 0xFF,
            (ip >> 8) & 0xFF,
            ip & 0xFF
        ),
        StorageValue::Ipv6(bytes) => write!(out, "\"{}\"", std::net::Ipv6Addr::from(*bytes)),
        StorageValue::IpAddr(addr) => match addr {
            std::net::IpAddr::V4(v4) => write!(out, "{v4}"),
            std::net::IpAddr::V6(v6) => write!(out, "\"{v6}\""),
        },
        StorageValue::MacAddr(b) => write!(
            out,
            "\"{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}\"",
            b[0], b[1], b[2], b[3], b[4], b[5]
        ),
        StorageValue::Cidr(ip, prefix) => write!(
            out,
            "{}.{}.{}.{}/{}",
            (ip >> 24) & 0xFF,
            (ip >> 16) & 0xFF,
            (ip >> 8) & 0xFF,
            ip & 0xFF,
            prefix
        ),
        StorageValue::Subnet(ip, mask) => write!(
            out,
            "{}.{}.{}.{}/{}",
            (ip >> 24) & 0xFF,
            (ip >> 16) & 0xFF,
            (ip >> 8) & 0xFF,
            ip & 0xFF,
            mask.leading_ones()
        ),
        StorageValue::Semver(packed) => write!(
            out,
            "{}.{}.{}",
            packed / 1_000_000,
            (packed / 1_000) % 1_000,
            packed % 1_000
        ),
        StorageValue::GeoPoint(lat, lon) => write!(
            out,
            "\"{:.6},{:.6}\"",
            *lat as f64 / 1_000_000.0,
            *lon as f64 / 1_000_000.0
        ),
        StorageValue::Country2(c) => write_toon_fixed_ascii(out, c),
        StorageValue::Country3(c) => write_toon_fixed_ascii(out, c),
        StorageValue::Lang2(c) => write_toon_fixed_ascii(out, c),
        StorageValue::Lang5(c) => write_toon_fixed_ascii(out, c),
        StorageValue::Currency(c) => write_toon_fixed_ascii(out, c),
        StorageValue::Decimal(v) => {
            let scaled = StorageValue::Decimal(*v).display_string();
            out.write_str(&scaled)
        }
        StorageValue::DecimalText(s) => write_toon_str(out, s),
        // Structured/composite values are serialized as compact JSON inside a
        // TOON quoted scalar so commas/brackets/colons never split tabular rows.
        StorageValue::Array(_)
        | StorageValue::Vector(_)
        | StorageValue::Json(_)
        | StorageValue::Money(_)
        | StorageValue::VectorRef(_, _)
        | StorageValue::RowRef(_, _)
        | StorageValue::KeyRef(_)
        | StorageValue::DocRef(_, _)
        | StorageValue::Temperature(_)
        | StorageValue::Cron(_) => {
            out.write_char('"')?;
            let mut quoted = ToonQuotedBodyWriter { out };
            write_storage_value_json(&mut quoted, value)?;
            out.write_char('"')
        }
    }
}

#[inline]
fn write_toon_f64<W: fmt::Write + ?Sized>(out: &mut W, value: f64) -> fmt::Result {
    if value.is_finite() {
        write!(out, "{value}")
    } else if value.is_nan() {
        out.write_str("\"NaN\"")
    } else if value.is_sign_positive() {
        out.write_str("\"Infinity\"")
    } else {
        out.write_str("\"-Infinity\"")
    }
}

#[inline]
fn write_toon_fixed_ascii<W: fmt::Write + ?Sized>(out: &mut W, bytes: &[u8]) -> fmt::Result {
    match std::str::from_utf8(bytes) {
        Ok(s) => write_toon_str(out, s),
        Err(_) => write_toon_str(out, &String::from_utf8_lossy(bytes)),
    }
}

#[inline]
fn encode_hex_to_slice(src: &[u8], dst: &mut [u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for (idx, &byte) in src.iter().enumerate() {
        dst[idx * 2] = HEX[(byte >> 4) as usize];
        dst[idx * 2 + 1] = HEX[(byte & 0x0F) as usize];
    }
}

fn write_toon_hex_bytes<W: fmt::Write + ?Sized>(out: &mut W, bytes: &[u8]) -> fmt::Result {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    if bytes.is_empty() {
        return out.write_str("\"\"");
    }
    // Quote if the hex string could parse as a decimal number (all digits 0-9,
    // or digits with a single `e` exponent) so round-trip parsing keeps it string.
    let all_decimal_or_exp = bytes.iter().all(|&b| {
        let hi = b >> 4;
        let lo = b & 0x0F;
        (hi <= 9 || hi == 0x0E) && (lo <= 9 || lo == 0x0E)
    });
    if all_decimal_or_exp {
        out.write_char('"')?;
    }
    let mut chunk = [0u8; 64];
    for slice in bytes.chunks(32) {
        for (i, &b) in slice.iter().enumerate() {
            chunk[i * 2] = HEX[(b >> 4) as usize];
            chunk[i * 2 + 1] = HEX[(b & 0x0F) as usize];
        }
        let s = std::str::from_utf8(&chunk[..slice.len() * 2]).expect("ascii hex");
        out.write_str(s)?;
    }
    if all_decimal_or_exp {
        out.write_char('"')?;
    }
    Ok(())
}

#[inline]
pub(crate) fn write_toon_key<W: fmt::Write + ?Sized>(out: &mut W, key: &str) -> fmt::Result {
    if is_toon_bare_key(key) {
        out.write_str(key)
    } else {
        write_toon_quoted_str(out, key)
    }
}

#[inline]
pub(crate) fn write_toon_str<W: fmt::Write + ?Sized>(out: &mut W, value: &str) -> fmt::Result {
    if is_toon_bare_string(value) {
        out.write_str(value)
    } else {
        write_toon_quoted_str(out, value)
    }
}

#[inline]
fn is_toon_bare_key(value: &str) -> bool {
    let bytes = value.as_bytes();
    let Some(&first) = bytes.first() else {
        return false;
    };
    if !(first == b'_' || first.is_ascii_alphabetic()) {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|&b| b == b'_' || b == b'-' || b == b'.' || b.is_ascii_alphanumeric())
}

#[inline]
fn is_toon_bare_string(value: &str) -> bool {
    let bytes = value.as_bytes();
    let Some(&first) = bytes.first() else {
        return false;
    };
    if first == b'-' || first.is_ascii_whitespace() || bytes[bytes.len() - 1].is_ascii_whitespace()
    {
        return false;
    }
    if matches!(value, "true" | "false" | "null") {
        return false;
    }
    // Fast pre-filter: only invoke `f64::from_str` when the leading byte could
    // start a Rust float literal (digits, `+`, `.`, `inf`/`infinity`, `nan`).
    if (first.is_ascii_digit() || matches!(first, b'+' | b'.' | b'i' | b'I' | b'n' | b'N'))
        && value.parse::<f64>().is_ok()
    {
        return false;
    }
    !bytes
        .iter()
        .any(|&b| b < 0x20 || matches!(b, b',' | b':' | b'{' | b'}' | b'[' | b']' | b'"' | b'\\'))
}

fn write_toon_quoted_str<W: fmt::Write + ?Sized>(out: &mut W, value: &str) -> fmt::Result {
    out.write_char('"')?;
    write_toon_escaped_body(out, value)?;
    out.write_char('"')
}

fn write_toon_escaped_body<W: fmt::Write + ?Sized>(out: &mut W, value: &str) -> fmt::Result {
    let bytes = value.as_bytes();
    let mut chunk_start = 0usize;
    for (idx, &b) in bytes.iter().enumerate() {
        let escaped: Option<&str> = match b {
            b'"' => Some("\\\""),
            b'\\' => Some("\\\\"),
            b'\n' => Some("\\n"),
            b'\r' => Some("\\r"),
            b'\t' => Some("\\t"),
            0x00..=0x1F => None,
            _ => continue,
        };
        if idx > chunk_start {
            out.write_str(&value[chunk_start..idx])?;
        }
        if let Some(esc) = escaped {
            out.write_str(esc)?;
        } else {
            write!(out, "\\u{:04x}", b)?;
        }
        chunk_start = idx + 1;
    }
    if chunk_start < bytes.len() {
        out.write_str(&value[chunk_start..])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::presentation::query_result_json::write_runtime_query_json;
    use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
    use reddb_rql::modes::QueryMode;

    fn make_select_result(columns: Vec<&str>, rows: Vec<Vec<StorageValue>>) -> RuntimeQueryResult {
        let schema: Arc<Vec<Arc<str>>> = Arc::new(columns.iter().map(|c| Arc::from(*c)).collect());
        let mut unified =
            UnifiedResult::with_columns(columns.iter().map(|c| (*c).to_string()).collect());
        for vals in rows {
            unified.push(UnifiedRecord::with_schema(Arc::clone(&schema), vals));
        }
        RuntimeQueryResult {
            query: "SELECT * FROM items".to_string(),
            mode: QueryMode::Sql,
            statement: "select",
            statement_type: "select",
            engine: "runtime-fast",
            result: unified,
            affected_rows: 0,
            bookmark: None,
            notice: None,
        }
    }

    #[test]
    fn matches_reddb_client_toon_golden_vectors_byte_for_byte() {
        let res = make_select_result(
            vec!["id", "name", "note"],
            vec![
                vec![
                    StorageValue::Integer(1),
                    StorageValue::text("Ada"),
                    StorageValue::text("quote \" comma ,"),
                ],
                vec![
                    StorageValue::Integer(2),
                    StorageValue::text("Linus"),
                    StorageValue::text("tab\tline\nend"),
                ],
            ],
        );
        let mut out = String::new();
        write_runtime_query_toon(&res, &None, &None, &mut out).unwrap();
        assert_eq!(
            out,
            "[2]{id,name,note}:\n  1,Ada,\"quote \\\" comma ,\"\n  2,Linus,\"tab\\tline\\nend\"\n"
        );

        // Edge-case scalar quoting parity with `reddb-client/src/row_format.rs`.
        let edge = make_select_result(
            vec![
                "label", "empty", "dash", "truthy", "nullable", "count", "enabled",
            ],
            vec![vec![
                StorageValue::text("a,b"),
                StorageValue::text(""),
                StorageValue::text("-x"),
                StorageValue::text("true"),
                StorageValue::Null,
                StorageValue::Integer(7),
                StorageValue::Boolean(false),
            ]],
        );
        let mut edge_out = String::new();
        write_runtime_query_toon(&edge, &None, &None, &mut edge_out).unwrap();
        assert_eq!(
            edge_out,
            "[1]{label,empty,dash,truthy,nullable,count,enabled}:\n  \"a,b\",\"\",\"-x\",\"true\",null,7,false\n"
        );
    }

    #[test]
    fn encodes_toonl_streaming_header_and_custom_types_with_secret_masking() {
        let res = make_select_result(
            vec![
                "uuid", "ip4", "ip6", "geo", "color", "secret", "pass", "tags", "nan_val",
            ],
            vec![vec![
                StorageValue::Uuid([0xab; 16]),
                StorageValue::Ipv4(0x0A_00_00_01),
                StorageValue::Ipv6([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]),
                StorageValue::GeoPoint(37_774_900, -122_419_400),
                StorageValue::Color([0xFF, 0x00, 0x7A]),
                StorageValue::Secret(b"top-secret".to_vec()),
                StorageValue::Password("hunter2".to_string()),
                StorageValue::Array(vec![StorageValue::Integer(1), StorageValue::text("ok")]),
                StorageValue::Float(f64::NAN),
            ]],
        );
        let mut out = String::new();
        write_runtime_query_toonl(&res, &None, &None, &mut out).unwrap();
        assert!(out.starts_with("[]{uuid,ip4,ip6,geo,color,secret,pass,tags,nan_val}:\n"));
        assert!(out.contains("abababababababababababababababab"));
        assert!(out.contains("10.0.0.1"));
        assert!(out.contains("\"::1\""));
        assert!(out.contains("\"37.774900,-122.419400\""));
        assert!(out.contains("#FF007A"));
        assert!(out.contains(",***,***,"));
        assert!(!out.contains("top-secret"));
        assert!(!out.contains("hunter2"));
        assert!(out.contains("\"[1,\\\"ok\\\"]\""));
        assert!(out.contains("\"NaN\""));
    }

    #[test]
    fn encodes_wide_tables_above_inline_slot_cap_and_dml_summary() {
        let cols: Vec<String> = (0..20).map(|i| format!("c{i}")).collect();
        let col_refs: Vec<&str> = cols.iter().map(String::as_str).collect();
        let row: Vec<StorageValue> = (0..20).map(|i| StorageValue::Integer(i)).collect();
        let res = make_select_result(col_refs, vec![row]);
        let mut out = String::new();
        write_runtime_query_toon(&res, &None, &None, &mut out).unwrap();
        assert!(out.starts_with(
            "[1]{c0,c1,c2,c3,c4,c5,c6,c7,c8,c9,c10,c11,c12,c13,c14,c15,c16,c17,c18,c19}:\n"
        ));
        assert!(out.ends_with("  0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19\n"));

        let dml = RuntimeQueryResult {
            query: "INSERT INTO t VALUES (1)".to_string(),
            mode: QueryMode::Sql,
            statement: "insert",
            statement_type: "insert",
            engine: "runtime-dml-fast",
            result: UnifiedResult::default(),
            affected_rows: 3,
            bookmark: Some("1:42".to_string()),
            notice: None,
        };
        let mut dml_out = String::new();
        write_runtime_query_toon(&dml, &None, &None, &mut dml_out).unwrap();
        assert_eq!(
            dml_out,
            "ok: true\nstatement: insert\naffected_rows: 3\nbookmark: \"1:42\"\n"
        );
    }

    #[test]
    fn accept_header_negotiation_handles_q_weights_and_wildcards() {
        assert_eq!(
            QueryResponseFormat::from_accept_header(None),
            QueryResponseFormat::Json
        );
        assert_eq!(
            QueryResponseFormat::from_accept_header(Some("*/*")),
            QueryResponseFormat::Json
        );
        assert_eq!(
            QueryResponseFormat::from_accept_header(Some("text/toon")),
            QueryResponseFormat::Toon
        );
        assert_eq!(
            QueryResponseFormat::from_accept_header(Some("application/toonl")),
            QueryResponseFormat::Toonl
        );
        assert_eq!(
            QueryResponseFormat::from_accept_header(Some(
                "text/toon, application/json;q=0.9, */*;q=0.1"
            )),
            QueryResponseFormat::Toon
        );
        assert_eq!(
            QueryResponseFormat::from_accept_header(Some(
                "application/json;q=0.8, application/toonl;q=0.95"
            )),
            QueryResponseFormat::Toonl
        );
        assert_eq!(
            QueryResponseFormat::from_accept_header(Some("text/toon;q=0, application/json;q=0.5")),
            QueryResponseFormat::Json
        );
        assert_eq!(
            QueryResponseFormat::from_accept_header(Some("application/json, text/toon;q=0.5")),
            QueryResponseFormat::Json
        );
    }

    #[test]
    fn toon_payload_is_dramatically_smaller_than_json_envelope() {
        let rows: Vec<Vec<StorageValue>> = (0..100)
            .map(|i| {
                vec![
                    StorageValue::Integer(i),
                    StorageValue::text(format!("tenant-{}", i % 10)),
                    StorageValue::Integer(i * 100),
                    StorageValue::text("active"),
                ]
            })
            .collect();
        let res = make_select_result(vec!["id", "tenant", "balance", "status"], rows);
        let mut json_out = String::new();
        write_runtime_query_json(&res, &None, &None, &mut json_out).unwrap();
        let mut toon_out = String::new();
        write_runtime_query_toon(&res, &None, &None, &mut toon_out).unwrap();
        assert!(
            toon_out.len() * 3 < json_out.len(),
            "expected TOON ({}) to be <1/3 the size of JSON envelope ({})",
            toon_out.len(),
            json_out.len()
        );
    }
}
