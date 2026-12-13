//! `PgWireAskRowEncoder` — pure encoder that turns an
//! [`AskResult`](super::ask_response_envelope::AskResult) into the
//! single-row Postgres-wire result set that #408 exposes to psycopg /
//! pgx / JDBC.
//!
//! Deep module: no I/O, no transport, no clock. Mirrors the slice-1
//! pattern used by #395, #396, #398, #400, #401, #402, #403, #405,
//! #406, #409, #411 — the contract is pinned in tests so the wiring
//! slice (extended-query handler in `wire::postgres`) cannot drop or
//! rename a column.
//!
//! ## Why a separate module
//!
//! The acceptance criteria for #408 demand that ASK over PG-wire
//! returns a single-row result set with stable columns and stable
//! OIDs across every PG client. Three different drivers (psycopg, pgx,
//! JDBC) read columns by index after a `RowDescription`; renaming or
//! reordering a column silently breaks every integration test in this
//! issue's blocker chain. Building the row in a tested deep module
//! keeps the wiring slice focused on "where do I hand these bytes to
//! the PG codec" and the contract here on "are the bytes right".
//!
//! ## Shape pinned by tests
//!
//! Twelve columns, alphabetised — exact same order as the JSON keys
//! [`AskResponseEnvelope::build`](super::ask_response_envelope::build)
//! emits. Sharing the order means a bridge that takes the envelope
//! JSON object and projects it column-wise stays index-aligned without
//! re-shuffling.
//!
//! | # | Name              | OID                  | Format                                      |
//! |---|-------------------|----------------------|---------------------------------------------|
//! | 0 | `answer`          | `text` (25)          | UTF-8                                       |
//! | 1 | `cache_hit`       | `bool` (16)          | `"t"` / `"f"`                               |
//! | 2 | `citations`       | `jsonb` (3802)       | compact JSON, marker-ascending              |
//! | 3 | `completion_tokens` | `int8` (20)        | decimal                                     |
//! | 4 | `cost_usd`        | `numeric` (1700)     | decimal, `f64::to_string` form              |
//! | 5 | `mode`            | `text` (25)          | `"strict"` / `"lenient"`                    |
//! | 6 | `model`           | `text` (25)          | UTF-8                                       |
//! | 7 | `prompt_tokens`   | `int8` (20)          | decimal                                     |
//! | 8 | `provider`        | `text` (25)          | UTF-8                                       |
//! | 9 | `retry_count`     | `int8` (20)          | decimal (0 or 1 per #395)                   |
//! |10 | `sources_flat`    | `jsonb` (3802)       | compact JSON, RRF order preserved           |
//! |11 | `validation`      | `jsonb` (3802)       | compact JSON `{errors, ok, warnings}`       |
//!
//! ## Why text format
//!
//! Binary format is opt-in via `Bind`'s result-column format codes.
//! The existing PG-wire surface (`wire::postgres::types`) only emits
//! text — see `value_to_pg_wire_bytes`. ASK rides the same codec, so
//! every cell here is a UTF-8 byte buffer.
//!
//! ## Why numeric for cost_usd
//!
//! PG `numeric` is the only PG type with arbitrary precision and no
//! representation loss across the wire. `float8` would round
//! `0.0000001` to scientific form and trip JDBC `BigDecimal` parsing.
//! `f64::to_string()` produces the canonical Rust form which PG's
//! `numeric` parser accepts verbatim.
//!
//! ## Why jsonb (not json)
//!
//! psycopg ≥ 3 maps `jsonb` to native dicts; pgx exposes a
//! `pgtype.JSONB` decoder; JDBC's PG driver routes `jsonb` to
//! `PGobject` with `getType() == "jsonb"`. Returning `jsonb` lets
//! every supported driver decode the column without an explicit cast.

use crate::runtime::ai::ask_response_envelope::{self, AskResult};
use crate::wire::postgres::types::PgOid;

/// One column in the ASK PG-wire result set.
///
/// `name` is always a `&'static str` — the column set is fixed at
/// compile time and no user-supplied string ever appears here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnDesc {
    pub name: &'static str,
    pub oid: PgOid,
}

/// The single-row ASK PG-wire result set. The wiring slice hands
/// `columns` to the `RowDescription` codec and `cells` to the
/// `DataRow` codec (one row, then `CommandComplete`).
#[derive(Debug, Clone)]
pub struct AskRow {
    pub columns: Vec<ColumnDesc>,
    pub cells: Vec<Option<Vec<u8>>>,
}

/// Canonical column list, in wire order. Kept private so callers can't
/// pull out a stale copy and drift from `encode()`.
const COLUMNS: &[ColumnDesc] = &[
    ColumnDesc {
        name: "answer",
        oid: PgOid::Text,
    },
    ColumnDesc {
        name: "cache_hit",
        oid: PgOid::Bool,
    },
    ColumnDesc {
        name: "citations",
        oid: PgOid::Jsonb,
    },
    ColumnDesc {
        name: "completion_tokens",
        oid: PgOid::Int8,
    },
    ColumnDesc {
        name: "cost_usd",
        oid: PgOid::Numeric,
    },
    ColumnDesc {
        name: "mode",
        oid: PgOid::Text,
    },
    ColumnDesc {
        name: "model",
        oid: PgOid::Text,
    },
    ColumnDesc {
        name: "prompt_tokens",
        oid: PgOid::Int8,
    },
    ColumnDesc {
        name: "provider",
        oid: PgOid::Text,
    },
    ColumnDesc {
        name: "retry_count",
        oid: PgOid::Int8,
    },
    ColumnDesc {
        name: "sources_flat",
        oid: PgOid::Jsonb,
    },
    ColumnDesc {
        name: "validation",
        oid: PgOid::Jsonb,
    },
];

/// Encode an [`AskResult`] as the single-row PG-wire result set.
///
/// Deterministic: re-running on byte-equal input is byte-equal output
/// (pinned by `encode_is_deterministic_across_calls`). Required by the
/// ASK determinism contract (#400) and by the cache-hit path (#403)
/// where the cached PG row must equal the freshly-encoded one.
pub fn encode(result: &AskResult) -> AskRow {
    let cells = vec![
        Some(result.answer.as_bytes().to_vec()),
        Some(if result.cache_hit {
            b"t".to_vec()
        } else {
            b"f".to_vec()
        }),
        Some(
            ask_response_envelope::citations_value(&result.citations)
                .to_string_compact()
                .into_bytes(),
        ),
        Some(result.completion_tokens.to_string().into_bytes()),
        Some(result.cost_usd.to_string().into_bytes()),
        Some(result.effective_mode.as_str().as_bytes().to_vec()),
        Some(result.model.as_bytes().to_vec()),
        Some(result.prompt_tokens.to_string().into_bytes()),
        Some(result.provider.as_bytes().to_vec()),
        Some(result.retry_count.to_string().into_bytes()),
        Some(
            ask_response_envelope::sources_value(&result.sources_flat)
                .to_string_compact()
                .into_bytes(),
        ),
        Some(
            ask_response_envelope::validation_value(&result.validation)
                .to_string_compact()
                .into_bytes(),
        ),
    ];
    AskRow {
        columns: COLUMNS.to_vec(),
        cells,
    }
}

/// Column descriptors only — the wiring slice needs these before it
/// knows the result body (PG protocol: `RowDescription` is sent before
/// `Execute` finishes). Exposed so the `Parse`/`Describe` codepath can
/// answer without running the query.
pub fn columns() -> Vec<ColumnDesc> {
    COLUMNS.to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::ai::ask_response_envelope::{
        AskResult, Citation, Mode, SourceRow, Validation, ValidationError, ValidationWarning,
    };

    fn fixture() -> AskResult {
        AskResult {
            answer: "X is 42 [^1].".into(),
            reasoning: crate::json::Value::Null,
            exploratory_queries: crate::json::Value::Array(Vec::new()),
            final_query: None,
            final_query_params: crate::json::Value::Array(Vec::new()),
            sources_flat: vec![SourceRow {
                urn: "urn:reddb:row:1".into(),
                payload: "{\"k\":\"v\"}".into(),
            }],
            citations: vec![Citation {
                marker: 1,
                urn: "urn:reddb:row:1".into(),
            }],
            validation: Validation {
                ok: true,
                warnings: vec![],
                errors: vec![],
            },
            cache_hit: false,
            provider: "openai".into(),
            model: "gpt-4o-mini".into(),
            prompt_tokens: 123,
            completion_tokens: 45,
            cost_usd: 0.000_321,
            effective_mode: Mode::Strict,
            retry_count: 0,
        }
    }

    fn encode_with(f: impl FnOnce(&mut AskResult)) -> AskRow {
        let mut r = fixture();
        f(&mut r);
        encode(&r)
    }

    fn cell_str(row: &AskRow, idx: usize) -> &str {
        std::str::from_utf8(row.cells[idx].as_ref().unwrap()).unwrap()
    }

    #[test]
    fn emits_exactly_twelve_columns() {
        let row = encode(&fixture());
        assert_eq!((row.columns.len(), row.cells.len()), (12, 12));
    }

    #[test]
    fn column_order_matches_envelope_alphabetical_order() {
        let names: Vec<_> = encode(&fixture()).columns.iter().map(|c| c.name).collect();
        assert_eq!(
            names,
            vec![
                "answer",
                "cache_hit",
                "citations",
                "completion_tokens",
                "cost_usd",
                "mode",
                "model",
                "prompt_tokens",
                "provider",
                "retry_count",
                "sources_flat",
                "validation"
            ]
        );
    }

    #[test]
    fn columns_helper_returns_same_descriptors_as_encode() {
        assert_eq!(columns(), encode(&fixture()).columns);
    }

    #[test]
    fn oids_match_pg_type_d_h_canonical_values() {
        let by_name: std::collections::BTreeMap<&str, PgOid> = encode(&fixture())
            .columns
            .iter()
            .map(|c| (c.name, c.oid))
            .collect();
        for (name, oid) in [
            ("answer", PgOid::Text),
            ("cache_hit", PgOid::Bool),
            ("citations", PgOid::Jsonb),
            ("completion_tokens", PgOid::Int8),
            ("cost_usd", PgOid::Numeric),
            ("mode", PgOid::Text),
            ("model", PgOid::Text),
            ("prompt_tokens", PgOid::Int8),
            ("provider", PgOid::Text),
            ("retry_count", PgOid::Int8),
            ("sources_flat", PgOid::Jsonb),
            ("validation", PgOid::Jsonb),
        ] {
            assert_eq!(by_name[name], oid);
        }
    }

    #[test]
    fn answer_text_preserved_with_inline_markers() {
        assert_eq!(cell_str(&encode(&fixture()), 0), "X is 42 [^1].");
    }

    #[test]
    fn cache_hit_serializes_as_pg_bool_text() {
        assert_eq!(cell_str(&encode_with(|r| r.cache_hit = false), 1), "f");
        assert_eq!(cell_str(&encode_with(|r| r.cache_hit = true), 1), "t");
    }

    #[test]
    fn citations_jsonb_is_marker_ascending() {
        let row = encode_with(|r| {
            r.citations = [(3, "urn:c"), (1, "urn:a"), (2, "urn:b")]
                .into_iter()
                .map(|(marker, u)| Citation {
                    marker,
                    urn: u.into(),
                })
                .collect()
        });
        let s = cell_str(&row, 2);
        let (p1, p2, p3) = (
            s.find("\"marker\":1").unwrap(),
            s.find("\"marker\":2").unwrap(),
            s.find("\"marker\":3").unwrap(),
        );
        assert!(p1 < p2 && p2 < p3, "order: {s}");
    }

    #[test]
    fn empty_citations_serialize_as_empty_array_not_null() {
        assert_eq!(cell_str(&encode_with(|r| r.citations.clear()), 2), "[]");
    }

    #[test]
    fn completion_tokens_is_decimal_text() {
        assert_eq!(cell_str(&encode_with(|r| r.completion_tokens = 0), 3), "0");
        assert_eq!(
            cell_str(&encode_with(|r| r.completion_tokens = 1_000_000), 3),
            "1000000"
        );
    }

    #[test]
    fn cost_usd_uses_canonical_rust_f64_form() {
        for (v, exp) in [(0.0, "0"), (0.000_321, "0.000321"), (1.5, "1.5")] {
            assert_eq!(cell_str(&encode_with(|r| r.cost_usd = v), 4), exp);
        }
    }

    #[test]
    fn mode_serialises_as_strict_or_lenient_text() {
        assert_eq!(
            cell_str(&encode_with(|r| r.effective_mode = Mode::Strict), 5),
            "strict"
        );
        assert_eq!(
            cell_str(&encode_with(|r| r.effective_mode = Mode::Lenient), 5),
            "lenient"
        );
    }

    #[test]
    fn model_and_provider_are_utf8_text() {
        let row = encode_with(|r| {
            r.model = "claude-sonnet-4-6".into();
            r.provider = "anthropic".into();
        });
        assert_eq!(
            (cell_str(&row, 6), cell_str(&row, 8)),
            ("claude-sonnet-4-6", "anthropic")
        );
    }

    #[test]
    fn prompt_tokens_is_decimal_text() {
        assert_eq!(
            cell_str(&encode_with(|r| r.prompt_tokens = 4096), 7),
            "4096"
        );
    }

    #[test]
    fn retry_count_is_zero_or_one() {
        assert_eq!(cell_str(&encode_with(|r| r.retry_count = 0), 9), "0");
        assert_eq!(cell_str(&encode_with(|r| r.retry_count = 1), 9), "1");
    }

    #[test]
    fn sources_flat_preserves_input_order() {
        let row = encode_with(|r| {
            r.sources_flat = ["urn:z", "urn:a"]
                .into_iter()
                .map(|u| SourceRow {
                    urn: u.into(),
                    payload: "{}".into(),
                })
                .collect()
        });
        let s = cell_str(&row, 10);
        assert!(
            s.find("urn:z").unwrap() < s.find("urn:a").unwrap(),
            "order: {s}"
        );
    }

    #[test]
    fn empty_sources_flat_serializes_as_empty_array() {
        assert_eq!(cell_str(&encode_with(|r| r.sources_flat.clear()), 10), "[]");
    }

    #[test]
    fn validation_jsonb_carries_ok_false_with_errors() {
        let row = encode_with(|r| {
            r.validation = Validation {
                ok: false,
                warnings: vec![],
                errors: vec![ValidationError {
                    kind: "out_of_range".into(),
                    detail: "marker 5 > sources_count 2".into(),
                }],
            }
        });
        let s = cell_str(&row, 11);
        assert!(
            s.contains("\"ok\":false")
                && s.contains("\"kind\":\"out_of_range\"")
                && s.contains("marker 5 > sources_count 2"),
            "got {s}"
        );
    }

    #[test]
    fn validation_jsonb_with_warnings_only_keeps_ok_true() {
        let row = encode_with(|r| {
            r.validation = Validation {
                ok: true,
                warnings: vec![ValidationWarning {
                    kind: "mode_fallback".into(),
                    detail: "provider does not support citations".into(),
                }],
                errors: vec![],
            }
        });
        let s = cell_str(&row, 11);
        assert!(
            s.contains("\"ok\":true") && s.contains("\"kind\":\"mode_fallback\""),
            "got {s}"
        );
    }

    #[test]
    fn validation_empty_arrays_are_present_not_null() {
        let cells = encode(&fixture());
        let s = cell_str(&cells, 11);
        assert!(
            s.contains("\"errors\":[]") && s.contains("\"warnings\":[]"),
            "got {s}"
        );
    }

    #[test]
    fn every_cell_is_some_no_nulls() {
        assert!(encode(&fixture()).cells.iter().all(|c| c.is_some()));
    }

    #[test]
    fn encode_is_deterministic_across_calls() {
        let (a, b) = (encode(&fixture()), encode(&fixture()));
        assert_eq!((a.columns, a.cells), (b.columns, b.cells));
    }

    #[test]
    fn cells_index_aligns_with_columns_index() {
        let row = encode(&fixture());
        for (i, col) in row.columns.iter().enumerate() {
            let cell = row.cells[i].as_ref().expect("no nulls");
            match col.name {
                "answer" => assert_eq!(cell.as_slice(), b"X is 42 [^1]."),
                "cache_hit" => assert_eq!(cell.as_slice(), b"f"),
                "citations" | "sources_flat" => assert!(cell.starts_with(b"[")),
                "completion_tokens" => assert_eq!(cell.as_slice(), b"45"),
                "cost_usd" => assert_eq!(cell.as_slice(), b"0.000321"),
                "mode" => assert_eq!(cell.as_slice(), b"strict"),
                "model" => assert_eq!(cell.as_slice(), b"gpt-4o-mini"),
                "prompt_tokens" => assert_eq!(cell.as_slice(), b"123"),
                "provider" => assert_eq!(cell.as_slice(), b"openai"),
                "retry_count" => assert_eq!(cell.as_slice(), b"0"),
                "validation" => assert!(cell.starts_with(b"{")),
                other => panic!("unexpected column {other}"),
            }
        }
    }

    #[test]
    fn answer_with_multibyte_utf8_round_trips_byte_for_byte() {
        let row = encode_with(|r| r.answer = "Café — résumé 中文 [^1]".into());
        assert_eq!(
            row.cells[0].as_ref().unwrap().as_slice(),
            "Café — résumé 中文 [^1]".as_bytes()
        );
    }

    #[test]
    fn jsonb_outputs_are_compact_not_pretty() {
        let row = encode(&fixture());
        for idx in [2usize, 10, 11] {
            let s = cell_str(&row, idx);
            assert!(
                !s.contains('\n') && !s.contains(": "),
                "col {idx} not compact: {s}"
            );
        }
    }

    #[test]
    fn columns_helper_is_callable_before_query_runs() {
        let cols = columns();
        assert_eq!((cols.len(), cols[0].name), (12, "answer"));
    }
}
