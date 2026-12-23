//! `reddb-io-types` — the neutral keystone crate for RedDB's logical type
//! system (ADR 0052).
//!
//! This crate sits at the **bottom of the workspace crate graph**: every
//! authority crate (`reddb-io-file`, `reddb-io-wire`, the planned
//! `reddb-io-rql` and `reddb-io-crypto`) may depend on it, but it depends on
//! **no other workspace crate**. It owns the core type vocabulary —
//! [`Value`], [`DataType`], [`SqlTypeName`], [`TypeModifier`],
//! [`TypeCategory`], [`ValueError`], and [`Row`] — together with the
//! [`value_codec`] serialization that `Value::to_bytes`/`from_bytes` delegate
//! to.
//!
//! The `reddb-server` `storage::schema` module no longer re-exports this
//! vocabulary; every server, test, and driver call site names this crate
//! directly.

// The byte-faithful re-home (ADR 0052) preserves `types`/`value_codec`
// exactly as they were authored under the server's crate-level
// `#![allow(unused_imports)]`. `types.rs` keeps `std::net::{Ipv4Addr,
// Ipv6Addr}` in its module-level `use` even though the non-test paths
// reference them fully-qualified and the test module re-imports them
// locally; carrying the allow here keeps the move a pure relocation.
#![allow(clippy::unwrap_used)]
#![allow(unused_imports)]
// Legacy allow for the too_many_lines ratchet (PRD #1252): pre-existing
// codec/type functions exceed the 120-line threshold. The lint bites on
// new/changed code; remove once those functions are split up.
#![allow(clippy::too_many_lines)]
// Legacy allow for the cast_possible_truncation ratchet (PRD #1252):
// pre-existing codec/coercion functions truncate via `as` on lengths and
// numeric narrowing. The lint bites on new/changed code; remove once those
// casts become explicit checked conversions.
#![allow(clippy::cast_possible_truncation)]

pub mod canonical_key;
pub mod cast_catalog;
pub mod catalog;
pub mod coerce;
pub mod coercion_spine;
pub mod conditional;
mod conversions;
pub mod distance;
pub mod document_body_codec;
pub mod duration;
pub mod encoding;
pub mod function_catalog;
pub mod index_hint;
pub mod json;
pub mod json_text;
pub mod key_dictionary;
pub mod knowledge;
pub mod numeric;
pub mod operator;
pub mod operator_catalog;
pub mod parametric;
pub mod polymorphic;
pub mod queue_mode;
pub mod serde_json;
pub mod sql_array;
pub mod table;
pub mod text;
pub mod types;
pub mod utils;
pub mod value_codec;
pub mod value_compare;
pub mod value_json;
pub mod vector_metadata;

pub use canonical_key::{value_to_canonical_key, CanonicalKey, CanonicalKeyFamily};
pub use operator::BinOp;
pub use table::{
    ColumnDef, Constraint, ConstraintType, IndexDef, IndexType, TableDef, TableDefError,
};
pub use types::{
    DataType, MoneyValue, Row, SqlTypeName, TypeCategory, TypeModifier, Value, ValueError,
};

pub mod temperature;
pub use temperature::{Temperature, TemperatureUnit};
pub mod cron;
pub use cron::CronSchedule;
