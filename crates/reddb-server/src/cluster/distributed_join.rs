#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Distributed SQL Join Engine & Pushdown Builder for multi-node sharded clusters.
//!
//! # Performance Sketch (STYLE.md §6)
//!
//! - **Co-located join**: `1` network round (`R` parallel local range-pair RPCs, zero row shuffle,
//!   `O(|L_r| + |R_r|)` hash join per range pair).
//! - **Broadcast join**: `1` build-side gather (`<= MAX_BROADCAST_ROWS` and `<= MAX_BROADCAST_BYTES`)
//!   + `1` parallel probe round across probe ranges; transparently degrades to hash-shuffle when the
//!   build side exceeds either budget.
//! - **Hash-shuffle join**: `2` rounds — parallel filtered range scan with local `blake3` bucket
//!   partitioning into `P` partitions + parallel per-partition hash join across live data nodes.
//! - **Pushdowns**: Single-side `WHERE` predicates push below the join when outer-join semantics
//!   permit; `GROUP BY` aggregates (`COUNT`/`SUM`/`AVG`/`MIN`/`MAX`) execute partial states locally
//!   before coordinator merge + `HAVING`; non-grouped `ORDER BY ... LIMIT` truncates each worker
//!   leg to `offset + limit` rows before returning over the wire.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::task::{Context, Poll};

use reddb_engine::query::labels::{field_ref_name, projection_name};
use reddb_rql::ast::{
    visit_expr, BinOp, CompareOp, Expr, FieldRef, Filter, JoinQuery, JoinType, OrderByClause,
    Projection, QueryExpr, SelectItem, TableQuery, TableSource, UnaryOp,
};
use reddb_rql::sql_lowering::{
    effective_join_filter, effective_join_projections, projection_to_expr, render_expr_label,
};
use reddb_types::canonical_key::{value_to_canonical_key, CanonicalKey};
use reddb_types::encoding::base64::Base64;
use reddb_types::encoding::base64_encode;
use reddb_types::types::f64_to_i64;
use reddb_types::value_compare::{compare_by_type, partial_compare_values, total_compare_values};
use reddb_types::Value;
use serde::{Deserialize, Serialize};

use crate::api::{RedDBError, RedDBResult};
use crate::cluster::ownership::{RangeBound, ShardKeyMode};
use crate::cluster::slot::PRODUCTION_HASH_SLOT_COUNT;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};

/// Internal SQL prefix used to multiplex distributed join fragment RPCs over existing
/// `ClusterForwardRequest` transport with zero protobuf schema changes.
pub const INTERNAL_DIST_JOIN_PREFIX: &str = "--__REDDB_INTERNAL_DIST_JOIN__:";

/// Maximum build-side row count allowed for a broadcast join before degrading to hash-shuffle.
pub const MAX_BROADCAST_ROWS: usize = 10_000;

/// Maximum build-side estimated byte size allowed for a broadcast join before degrading.
pub const MAX_BROADCAST_BYTES: usize = 16 * 1024 * 1024;

/// Default number of deterministic `blake3` partitions used by hash-shuffle joins.
pub const DEFAULT_SHUFFLE_PARTITIONS: usize = 16;

/// Upper bound on hash-shuffle partition count.
pub const MAX_SHUFFLE_PARTITIONS: usize = 128;

/// Hard upper bound on materialized rows per distributed join stage or final result.
pub const MAX_JOIN_MATERIALIZED_ROWS: usize = 250_000;

/// Hard upper bound on a single encoded distributed join fragment RPC envelope (bytes).
pub const MAX_DIST_JOIN_RPC_BYTES: usize = 32 * 1024 * 1024;

/// Hard nesting depth limit for predicates and expressions (DoS protection).
pub const MAX_PREDICATE_DEPTH: usize = 64;

/// Maximum number of tables allowed in a single multi-way distributed join query.
pub const MAX_MULTIWAY_JOIN_TABLES: usize = 8;

/// Maximum number of concurrent fragment RPCs dispatched per distributed join round.
pub const MAX_CONCURRENT_JOIN_RPCS: usize = 16;

const SHUFFLE_HASH_DOMAIN: &[u8] = b"reddb.cluster.dist_join.shuffle.v1\0";
const HIDDEN_SORT_COL_PREFIX: &str = "__reddb_dist_join_sort_";
const MULTIWAY_LEFT_SYNTH_ALIAS: &str = "__reddb_multiway_left";

const _: () = assert!(MAX_BROADCAST_ROWS > 0);
const _: () = assert!(MAX_BROADCAST_BYTES >= 64 * 1024);
const _: () = assert!(DEFAULT_SHUFFLE_PARTITIONS >= 1);
const _: () = assert!(DEFAULT_SHUFFLE_PARTITIONS <= MAX_SHUFFLE_PARTITIONS);
const _: () = assert!(MAX_JOIN_MATERIALIZED_ROWS >= MAX_BROADCAST_ROWS);
const _: () = assert!(MAX_DIST_JOIN_RPC_BYTES >= MAX_BROADCAST_BYTES);
const _: () = assert!(MAX_PREDICATE_DEPTH == 64);
const _: () = assert!(MAX_MULTIWAY_JOIN_TABLES >= 2);
const _: () = assert!(MAX_CONCURRENT_JOIN_RPCS >= 1);

/// Runtime cost and safety limits for distributed join planning and execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributedJoinConfig {
    pub max_broadcast_rows: usize,
    pub max_broadcast_bytes: usize,
    pub default_shuffle_partitions: usize,
    pub max_materialized_rows: usize,
}

impl Default for DistributedJoinConfig {
    fn default() -> Self {
        Self {
            max_broadcast_rows: MAX_BROADCAST_ROWS,
            max_broadcast_bytes: MAX_BROADCAST_BYTES,
            default_shuffle_partitions: DEFAULT_SHUFFLE_PARTITIONS,
            max_materialized_rows: MAX_JOIN_MATERIALIZED_ROWS,
        }
    }
}

impl DistributedJoinConfig {
    pub fn normalized(self) -> Self {
        Self {
            max_broadcast_rows: self.max_broadcast_rows.clamp(1, MAX_JOIN_MATERIALIZED_ROWS),
            max_broadcast_bytes: self.max_broadcast_bytes.clamp(1, MAX_DIST_JOIN_RPC_BYTES),
            default_shuffle_partitions: self
                .default_shuffle_partitions
                .clamp(1, MAX_SHUFFLE_PARTITIONS),
            max_materialized_rows: self
                .max_materialized_rows
                .clamp(1, MAX_JOIN_MATERIALIZED_ROWS),
        }
    }
}

/// Prometheus-ready atomic counters for distributed SQL join execution.
#[derive(Debug, Default)]
pub struct DistributedJoinMetrics {
    pub total: AtomicU64,
    pub colocated_total: AtomicU64,
    pub broadcast_total: AtomicU64,
    pub broadcast_fallback_to_shuffle_total: AtomicU64,
    pub hash_shuffle_total: AtomicU64,
    pub partial_agg_pushdown_total: AtomicU64,
    pub topn_pushdown_total: AtomicU64,
    pub rows_shuffled_total: AtomicU64,
    pub errors_total: AtomicU64,
}

/// Immutable point-in-time snapshot of [`DistributedJoinMetrics`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributedJoinMetricsSnapshot {
    pub total: u64,
    pub colocated_total: u64,
    pub broadcast_total: u64,
    pub broadcast_fallback_to_shuffle_total: u64,
    pub hash_shuffle_total: u64,
    pub partial_agg_pushdown_total: u64,
    pub topn_pushdown_total: u64,
    pub rows_shuffled_total: u64,
    pub errors_total: u64,
}

impl DistributedJoinMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> DistributedJoinMetricsSnapshot {
        DistributedJoinMetricsSnapshot {
            total: self.total.load(AtomicOrdering::Relaxed),
            colocated_total: self.colocated_total.load(AtomicOrdering::Relaxed),
            broadcast_total: self.broadcast_total.load(AtomicOrdering::Relaxed),
            broadcast_fallback_to_shuffle_total: self
                .broadcast_fallback_to_shuffle_total
                .load(AtomicOrdering::Relaxed),
            hash_shuffle_total: self.hash_shuffle_total.load(AtomicOrdering::Relaxed),
            partial_agg_pushdown_total: self
                .partial_agg_pushdown_total
                .load(AtomicOrdering::Relaxed),
            topn_pushdown_total: self.topn_pushdown_total.load(AtomicOrdering::Relaxed),
            rows_shuffled_total: self.rows_shuffled_total.load(AtomicOrdering::Relaxed),
            errors_total: self.errors_total.load(AtomicOrdering::Relaxed),
        }
    }

    pub fn to_prometheus_text(&self) -> String {
        let s = self.snapshot();
        let mut out = String::with_capacity(512);
        let _ = writeln!(out, "reddb_cluster_dist_join_total {}", s.total);
        let _ = writeln!(
            out,
            "reddb_cluster_dist_join_colocated_total {}",
            s.colocated_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_dist_join_broadcast_total {}",
            s.broadcast_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_dist_join_broadcast_fallback_to_shuffle_total {}",
            s.broadcast_fallback_to_shuffle_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_dist_join_hash_shuffle_total {}",
            s.hash_shuffle_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_dist_join_partial_agg_pushdown_total {}",
            s.partial_agg_pushdown_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_dist_join_topn_pushdown_total {}",
            s.topn_pushdown_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_dist_join_rows_shuffled_total {}",
            s.rows_shuffled_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_dist_join_errors_total {}",
            s.errors_total
        );
        out
    }
}

/// Lossless serde-native wire representation of [`reddb_types::Value`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "t", content = "v", rename_all = "snake_case")]
pub enum WireJoinValue {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    FloatBits(u64),
    Text(String),
    BlobBase64(String),
    EncodedBytesBase64(String),
}

impl WireJoinValue {
    pub fn from_value(value: &Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Boolean(flag) => Self::Bool(*flag),
            Value::Integer(num) => Self::Int(*num),
            Value::UnsignedInteger(num) => Self::Uint(*num),
            Value::Float(num) => Self::FloatBits(num.to_bits()),
            Value::Text(text) => Self::Text(text.to_string()),
            Value::Blob(bytes) => Self::BlobBase64(base64_encode(bytes)),
            other => Self::EncodedBytesBase64(base64_encode(&other.to_bytes())),
        }
    }

    pub fn to_value(&self) -> RedDBResult<Value> {
        match self {
            Self::Null => Ok(Value::Null),
            Self::Bool(flag) => Ok(Value::Boolean(*flag)),
            Self::Int(num) => Ok(Value::Integer(*num)),
            Self::Uint(num) => Ok(Value::UnsignedInteger(*num)),
            Self::FloatBits(bits) => Ok(Value::Float(f64::from_bits(*bits))),
            Self::Text(text) => Ok(Value::text(text.clone())),
            Self::BlobBase64(encoded) => {
                let bytes = Base64::Standard.decode(encoded).ok_or_else(|| {
                    RedDBError::InvalidOperation("malformed base64 blob in join fragment".into())
                })?;
                Ok(Value::Blob(bytes))
            }
            Self::EncodedBytesBase64(encoded) => {
                let bytes = Base64::Standard.decode(encoded).ok_or_else(|| {
                    RedDBError::InvalidOperation("malformed base64 value in join fragment".into())
                })?;
                let (val, consumed) = Value::from_bytes_with_limit(&bytes, MAX_DIST_JOIN_RPC_BYTES)
                    .map_err(|err| {
                        RedDBError::InvalidOperation(format!(
                            "failed to decode wire join value: {err}"
                        ))
                    })?;
                if consumed != bytes.len() {
                    return Err(RedDBError::InvalidOperation(
                        "trailing bytes in encoded wire join value".into(),
                    ));
                }
                Ok(val)
            }
        }
    }

    pub fn estimated_bytes(&self) -> usize {
        match self {
            Self::Null | Self::Bool(_) => 8,
            Self::Int(_) | Self::Uint(_) | Self::FloatBits(_) => 16,
            Self::Text(s) | Self::BlobBase64(s) | Self::EncodedBytesBase64(s) => {
                16usize.saturating_add(s.len())
            }
        }
    }
}

/// Wire row aligned positionally with [`WireRowBatch::columns`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireRow {
    pub values: Vec<WireJoinValue>,
}

impl WireRow {
    pub fn from_values(values: &[Value]) -> Self {
        Self {
            values: values.iter().map(WireJoinValue::from_value).collect(),
        }
    }

    pub fn to_values(&self) -> RedDBResult<Vec<Value>> {
        self.values.iter().map(WireJoinValue::to_value).collect()
    }

    pub fn estimated_bytes(&self) -> usize {
        self.values
            .iter()
            .fold(16usize, |acc, v| acc.saturating_add(v.estimated_bytes()))
    }
}

/// Columnar-header wire batch sent across distributed join RPC fragments.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireRowBatch {
    pub columns: Vec<String>,
    pub rows: Vec<WireRow>,
}

impl WireRowBatch {
    pub fn new(columns: Vec<String>, rows: Vec<WireRow>) -> Self {
        Self { columns, rows }
    }

    pub fn from_value_rows(columns: Vec<String>, rows: &[Vec<Value>]) -> Self {
        let wire_rows = rows.iter().map(|r| WireRow::from_values(r)).collect();
        Self {
            columns,
            rows: wire_rows,
        }
    }

    pub fn from_records(columns: Vec<String>, records: &[UnifiedRecord]) -> Self {
        let mut wire_rows = Vec::with_capacity(records.len());
        for record in records {
            let values = columns
                .iter()
                .map(|col| {
                    record
                        .get(col)
                        .map_or(WireJoinValue::Null, WireJoinValue::from_value)
                })
                .collect();
            wire_rows.push(WireRow { values });
        }
        Self {
            columns,
            rows: wire_rows,
        }
    }

    pub fn to_value_rows(&self) -> RedDBResult<Vec<Vec<Value>>> {
        self.validate(MAX_JOIN_MATERIALIZED_ROWS)?;
        self.rows.iter().map(WireRow::to_values).collect()
    }

    pub fn into_records(self) -> RedDBResult<Vec<UnifiedRecord>> {
        self.validate(MAX_JOIN_MATERIALIZED_ROWS)?;
        let schema: Arc<Vec<Arc<str>>> =
            Arc::new(self.columns.iter().map(|c| Arc::from(c.as_str())).collect());
        let mut records = Vec::with_capacity(self.rows.len());
        for row in self.rows {
            let vals = row.to_values()?;
            records.push(UnifiedRecord::with_schema(Arc::clone(&schema), vals));
        }
        Ok(records)
    }

    pub fn estimated_bytes(&self) -> usize {
        let header = self.columns.iter().fold(24usize, |acc, c| {
            acc.saturating_add(c.len()).saturating_add(8)
        });
        self.rows
            .iter()
            .fold(header, |acc, r| acc.saturating_add(r.estimated_bytes()))
    }

    pub fn validate(&self, max_rows: usize) -> RedDBResult<()> {
        if self.rows.len() > max_rows {
            return Err(RedDBError::MaterializationLimitExceeded {
                executor: "distributed_join",
                limit: max_rows,
                current: self.rows.len(),
            });
        }
        let expected_width = self.columns.len();
        for (idx, row) in self.rows.iter().enumerate() {
            if row.values.len() != expected_width {
                return Err(RedDBError::InvalidOperation(format!(
                    "wire row {idx} width {} does not match column header width {expected_width}",
                    row.values.len()
                )));
            }
        }
        Ok(())
    }
}

mod join_type_serde {
    use reddb_rql::ast::JoinType;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(
        value: &JoinType,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let tag = match value {
            JoinType::Inner => "inner",
            JoinType::LeftOuter => "left_outer",
            JoinType::RightOuter => "right_outer",
            JoinType::FullOuter => "full_outer",
            JoinType::Cross => "cross",
        };
        serializer.serialize_str(tag)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<JoinType, D::Error> {
        let raw = String::deserialize(deserializer)?;
        match raw.as_str() {
            "inner" => Ok(JoinType::Inner),
            "left_outer" => Ok(JoinType::LeftOuter),
            "right_outer" => Ok(JoinType::RightOuter),
            "full_outer" => Ok(JoinType::FullOuter),
            "cross" => Ok(JoinType::Cross),
            other => Err(serde::de::Error::custom(format!(
                "unknown join type '{other}'"
            ))),
        }
    }
}

/// Identifies the left or right input relation of a binary join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JoinSide {
    #[serde(rename = "left")]
    LeftInput,
    #[serde(rename = "right")]
    RightInput,
}

impl JoinSide {
    pub const fn opposite(self) -> Self {
        match self {
            Self::LeftInput => Self::RightInput,
            Self::RightInput => Self::LeftInput,
        }
    }
}

/// Serializable table-qualified (or unqualified) column reference.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JoinFieldRef {
    pub table: String,
    pub column: String,
}

impl JoinFieldRef {
    pub fn new(table: impl Into<String>, column: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            column: column.into(),
        }
    }

    pub fn unqualified(column: impl Into<String>) -> Self {
        Self {
            table: String::new(),
            column: column.into(),
        }
    }

    pub fn display_name(&self) -> String {
        if self.table.is_empty() {
            self.column.clone()
        } else {
            format!("{}.{}", self.table, self.column)
        }
    }
}

mod compare_op_serde {
    use reddb_rql::ast::CompareOp;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(
        value: &CompareOp,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let tag = match value {
            CompareOp::Eq => "eq",
            CompareOp::Ne => "ne",
            CompareOp::Lt => "lt",
            CompareOp::Le => "le",
            CompareOp::Gt => "gt",
            CompareOp::Ge => "ge",
        };
        serializer.serialize_str(tag)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<CompareOp, D::Error> {
        let raw = String::deserialize(deserializer)?;
        match raw.as_str() {
            "eq" => Ok(CompareOp::Eq),
            "ne" => Ok(CompareOp::Ne),
            "lt" => Ok(CompareOp::Lt),
            "le" => Ok(CompareOp::Le),
            "gt" => Ok(CompareOp::Gt),
            "ge" => Ok(CompareOp::Ge),
            other => Err(serde::de::Error::custom(format!(
                "unknown compare op '{other}'"
            ))),
        }
    }
}

/// Serializable SQL arithmetic binary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

/// Serializable scalar expression tree used in filters, projections, aggregates, and `ORDER BY`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JoinValueExpr {
    Literal {
        value: WireJoinValue,
    },
    Column {
        field: JoinFieldRef,
    },
    BinaryArith {
        op: JoinArithOp,
        lhs: Box<JoinValueExpr>,
        rhs: Box<JoinValueExpr>,
    },
    Neg {
        operand: Box<JoinValueExpr>,
    },
    AggSlot {
        index: usize,
    },
}

/// Serializable boolean predicate IR with SQL three-valued logic (`TRUE` / `FALSE` / `UNKNOWN`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JoinPredicate {
    Compare {
        lhs: JoinValueExpr,
        #[serde(with = "compare_op_serde")]
        op: CompareOp,
        rhs: JoinValueExpr,
    },
    And {
        left: Box<JoinPredicate>,
        right: Box<JoinPredicate>,
    },
    Or {
        left: Box<JoinPredicate>,
        right: Box<JoinPredicate>,
    },
    Not {
        inner: Box<JoinPredicate>,
    },
    IsNull {
        expr: JoinValueExpr,
    },
    IsNotNull {
        expr: JoinValueExpr,
    },
    InList {
        expr: JoinValueExpr,
        values: Vec<WireJoinValue>,
        negated: bool,
    },
    Between {
        expr: JoinValueExpr,
        low: WireJoinValue,
        high: WireJoinValue,
        negated: bool,
    },
    Like {
        expr: JoinValueExpr,
        pattern: String,
    },
    StartsWith {
        expr: JoinValueExpr,
        prefix: String,
    },
    EndsWith {
        expr: JoinValueExpr,
        suffix: String,
    },
    Contains {
        expr: JoinValueExpr,
        substring: String,
    },
}

/// Equi-join column pair `left_table.left_column = right_table.right_column`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JoinKeyPair {
    pub left_column: String,
    pub right_column: String,
}

/// Projected output column expression and rendered output label.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinProjectionCol {
    pub expr: JoinValueExpr,
    pub output_name: String,
}

/// Supported decomposable aggregate functions for partial pushdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinAggFunc {
    CountStar,
    CountCol,
    Sum,
    Avg,
    Min,
    Max,
}

/// Specification for a single aggregate computation slot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinAggItem {
    pub func: JoinAggFunc,
    pub input: Option<JoinValueExpr>,
    pub output_name: String,
}

/// Output column mapping for grouped/aggregated joins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JoinAggOutputCol {
    GroupKey {
        group_index: usize,
        output_name: String,
    },
    Aggregate {
        agg_index: usize,
        output_name: String,
    },
}

/// Partial aggregation & post-merge `HAVING` plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinAggPlan {
    pub group_by: Vec<JoinFieldRef>,
    pub aggregates: Vec<JoinAggItem>,
    pub outputs: Vec<JoinAggOutputCol>,
    pub having: Option<JoinPredicate>,
}

/// Single `ORDER BY` sort key item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinOrderItem {
    pub expr: JoinValueExpr,
    pub ascending: bool,
    pub nulls_first: bool,
}

/// Bounded Top-N (`ORDER BY ... OFFSET ... LIMIT`) plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinTopNPlan {
    pub order_by: Vec<JoinOrderItem>,
    pub offset: u64,
    pub limit: Option<u64>,
}

impl JoinTopNPlan {
    /// Maximum rows any single worker leg must retain before sending over the wire.
    pub fn worker_row_cap(&self, hard_cap: usize) -> Option<usize> {
        let limit = self.limit?;
        let combined = self.offset.saturating_add(limit);
        let cap = usize::try_from(combined).unwrap_or(hard_cap);
        Some(cap.min(hard_cap))
    }
}

/// Input table metadata, pushed-down single-side filter, and pruned column set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinTableSpec {
    pub table: String,
    pub alias: String,
    pub pushed_filter: Option<JoinPredicate>,
    pub required_columns: Option<Vec<String>>,
}

/// Shared execution specification sent inside worker join fragment requests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinSliceSpec {
    #[serde(with = "join_type_serde")]
    pub join_type: JoinType,
    pub left_table: String,
    pub left_alias: String,
    pub right_table: String,
    pub right_alias: String,
    pub equi_keys: Vec<JoinKeyPair>,
    pub using_columns: Vec<String>,
    pub residual_filter: Option<JoinPredicate>,
    pub projections: Option<Vec<JoinProjectionCol>>,
    pub agg: Option<JoinAggPlan>,
    pub top_n: Option<JoinTopNPlan>,
    pub max_output_rows: usize,
}

/// Decomposable partial aggregate accumulator merged across ranges or shuffle partitions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PartialAggState {
    Count {
        count: u64,
    },
    Sum {
        int_sum: Option<i64>,
        float_sum: f64,
        has_value: bool,
    },
    Avg {
        sum: f64,
        count: u64,
    },
    Min {
        value: Option<WireJoinValue>,
    },
    Max {
        value: Option<WireJoinValue>,
    },
}

impl PartialAggState {
    pub fn initial(func: JoinAggFunc) -> Self {
        match func {
            JoinAggFunc::CountStar | JoinAggFunc::CountCol => Self::Count { count: 0 },
            JoinAggFunc::Sum => Self::Sum {
                int_sum: Some(0),
                float_sum: 0.0,
                has_value: false,
            },
            JoinAggFunc::Avg => Self::Avg { sum: 0.0, count: 0 },
            JoinAggFunc::Min => Self::Min { value: None },
            JoinAggFunc::Max => Self::Max { value: None },
        }
    }

    pub fn observe(&mut self, func: JoinAggFunc, value: &Value) -> RedDBResult<()> {
        match (self, func) {
            (Self::Count { count }, JoinAggFunc::CountStar) => {
                *count = count.saturating_add(1);
                Ok(())
            }
            (Self::Count { count }, JoinAggFunc::CountCol) => {
                if !value.is_null() {
                    *count = count.saturating_add(1);
                }
                Ok(())
            }
            (
                Self::Sum {
                    int_sum,
                    float_sum,
                    has_value,
                },
                JoinAggFunc::Sum,
            ) => observe_sum_value(int_sum, float_sum, has_value, value),
            (Self::Avg { sum, count }, JoinAggFunc::Avg) => {
                if value.is_null() {
                    return Ok(());
                }
                let num = value_to_finite_f64(value, "AVG")?;
                *sum += num;
                *count = count.saturating_add(1);
                Ok(())
            }
            (Self::Min { value: slot }, JoinAggFunc::Min) => {
                if value.is_null() {
                    return Ok(());
                }
                update_extremum(slot, value, true)
            }
            (Self::Max { value: slot }, JoinAggFunc::Max) => {
                if value.is_null() {
                    return Ok(());
                }
                update_extremum(slot, value, false)
            }
            _ => Err(RedDBError::InvalidOperation(
                "mismatched partial aggregate state and function".into(),
            )),
        }
    }

    pub fn merge_from(&mut self, other: &Self) -> RedDBResult<()> {
        match (self, other) {
            (Self::Count { count: a }, Self::Count { count: b }) => {
                *a = a.saturating_add(*b);
                Ok(())
            }
            (
                Self::Sum {
                    int_sum: a_int,
                    float_sum: a_flt,
                    has_value: a_has,
                },
                Self::Sum {
                    int_sum: b_int,
                    float_sum: b_flt,
                    has_value: b_has,
                },
            ) => merge_sum_states(a_int, a_flt, a_has, *b_int, *b_flt, *b_has),
            (
                Self::Avg {
                    sum: a_sum,
                    count: a_cnt,
                },
                Self::Avg {
                    sum: b_sum,
                    count: b_cnt,
                },
            ) => {
                if !b_sum.is_finite() {
                    return Err(RedDBError::Query(
                        "non-finite partial AVG state received".into(),
                    ));
                }
                *a_sum += *b_sum;
                *a_cnt = a_cnt.saturating_add(*b_cnt);
                Ok(())
            }
            (Self::Min { value: a }, Self::Min { value: b }) => {
                if let Some(wire) = b {
                    let val = wire.to_value()?;
                    update_extremum(a, &val, true)?;
                }
                Ok(())
            }
            (Self::Max { value: a }, Self::Max { value: b }) => {
                if let Some(wire) = b {
                    let val = wire.to_value()?;
                    update_extremum(a, &val, false)?;
                }
                Ok(())
            }
            _ => Err(RedDBError::InvalidOperation(
                "incompatible partial aggregate states during merge".into(),
            )),
        }
    }

    pub fn finalize(&self) -> RedDBResult<Value> {
        match self {
            Self::Count { count } => {
                let signed = i64::try_from(*count).unwrap_or(i64::MAX);
                Ok(Value::Integer(signed))
            }
            Self::Sum {
                int_sum,
                float_sum,
                has_value,
            } => {
                if !*has_value {
                    return Ok(Value::Null);
                }
                match int_sum {
                    Some(v) => Ok(Value::Integer(*v)),
                    None => Ok(Value::Float(*float_sum)),
                }
            }
            Self::Avg { sum, count } => {
                if *count == 0 {
                    Ok(Value::Null)
                } else {
                    Ok(Value::Float(*sum / (*count as f64)))
                }
            }
            Self::Min { value } | Self::Max { value } => match value {
                Some(wire) => wire.to_value(),
                None => Ok(Value::Null),
            },
        }
    }
}

fn observe_sum_value(
    int_sum: &mut Option<i64>,
    float_sum: &mut f64,
    has_value: &mut bool,
    value: &Value,
) -> RedDBResult<()> {
    if value.is_null() {
        return Ok(());
    }
    match value {
        Value::Integer(v) | Value::BigInt(v) => {
            *has_value = true;
            if let Some(cur) = *int_sum {
                if let Some(next) = cur.checked_add(*v) {
                    *int_sum = Some(next);
                } else {
                    *int_sum = None;
                    *float_sum = (cur as f64) + (*v as f64);
                }
            } else {
                *float_sum += *v as f64;
            }
            Ok(())
        }
        Value::UnsignedInteger(v) => {
            *has_value = true;
            if let Ok(signed) = i64::try_from(*v) {
                if let Some(cur) = *int_sum {
                    if let Some(next) = cur.checked_add(signed) {
                        *int_sum = Some(next);
                        return Ok(());
                    }
                }
            }
            if let Some(cur) = int_sum.take() {
                *float_sum = cur as f64;
            }
            *float_sum += *v as f64;
            Ok(())
        }
        other => {
            let num = value_to_finite_f64(other, "SUM")?;
            *has_value = true;
            if let Some(cur) = int_sum.take() {
                *float_sum = cur as f64;
            }
            *float_sum += num;
            Ok(())
        }
    }
}

fn merge_sum_states(
    a_int: &mut Option<i64>,
    a_flt: &mut f64,
    a_has: &mut bool,
    b_int: Option<i64>,
    b_flt: f64,
    b_has: bool,
) -> RedDBResult<()> {
    if !b_flt.is_finite() {
        return Err(RedDBError::Query(
            "non-finite partial SUM state received".into(),
        ));
    }
    if !b_has {
        return Ok(());
    }
    if !*a_has {
        *a_int = b_int;
        *a_flt = b_flt;
        *a_has = true;
        return Ok(());
    }
    match (*a_int, b_int) {
        (Some(x), Some(y)) => {
            if let Some(sum) = x.checked_add(y) {
                *a_int = Some(sum);
            } else {
                *a_int = None;
                *a_flt = (x as f64) + (y as f64);
            }
        }
        (Some(x), None) => {
            *a_int = None;
            *a_flt = (x as f64) + b_flt;
        }
        (None, Some(y)) => {
            *a_flt += y as f64;
        }
        (None, None) => {
            *a_flt += b_flt;
        }
    }
    Ok(())
}

fn update_extremum(
    slot: &mut Option<WireJoinValue>,
    incoming: &Value,
    is_min: bool,
) -> RedDBResult<()> {
    let replace = match slot {
        None => true,
        Some(existing_wire) => {
            let existing = existing_wire.to_value()?;
            let ord = compare_values_total_sql(incoming, &existing);
            if is_min {
                ord == Ordering::Less
            } else {
                ord == Ordering::Greater
            }
        }
    };
    if replace {
        *slot = Some(WireJoinValue::from_value(incoming));
    }
    Ok(())
}

fn value_to_finite_f64(value: &Value, context: &str) -> RedDBResult<f64> {
    let num = match value {
        Value::Integer(v) | Value::BigInt(v) => *v as f64,
        Value::UnsignedInteger(v) => *v as f64,
        Value::Float(v) => *v,
        Value::Decimal(v) => reddb_types::types::decimal_to_f64(*v),
        other => {
            return Err(RedDBError::Query(format!(
                "{context} requires numeric input, got {:?}",
                other.data_type()
            )));
        }
    };
    if !num.is_finite() {
        return Err(RedDBError::Query(format!(
            "{context} encountered non-finite floating-point value"
        )));
    }
    Ok(num)
}

/// One group's partial aggregate state returned from a worker fragment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartialAggGroup {
    pub group_values: Vec<WireJoinValue>,
    pub states: Vec<PartialAggState>,
}

/// Collection of partial aggregate groups produced by a single worker range or partition.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PartialAggBatch {
    pub groups: Vec<PartialAggGroup>,
}

/// Internal fragment request routed across cluster nodes over existing forward RPC transport.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DistributedJoinFragmentRequest {
    /// Scan a single owned table range with pushed-down filter + column pruning, optionally
    /// hash-partitioning rows locally into `shuffle_partitions` buckets.
    ScanRangeSlice {
        table: String,
        range_id: u64,
        ownership_epoch: u64,
        pushed_filter: Option<JoinPredicate>,
        required_columns: Option<Vec<String>>,
        shuffle_partitions: Option<usize>,
        shuffle_key_columns: Vec<String>,
        shuffle_preserve_nulls: bool,
        soft_row_limit: Option<usize>,
        soft_byte_limit: Option<usize>,
        max_rows: usize,
    },
    /// Probe one local range against an inline broadcast build table.
    ExecuteBroadcastProbe {
        probe_side: JoinSide,
        probe_table: String,
        probe_range_id: u64,
        probe_ownership_epoch: u64,
        probe_filter: Option<JoinPredicate>,
        probe_required_columns: Option<Vec<String>>,
        build_batch: WireRowBatch,
        slice: Box<JoinSliceSpec>,
    },
    /// Execute a co-located join locally on a matched pair of ranges owned by the same node.
    ExecuteColocatedSlice {
        left_range_id: u64,
        left_ownership_epoch: u64,
        left_filter: Option<JoinPredicate>,
        left_required_columns: Option<Vec<String>>,
        right_range_id: u64,
        right_ownership_epoch: u64,
        right_filter: Option<JoinPredicate>,
        right_required_columns: Option<Vec<String>>,
        slice: Box<JoinSliceSpec>,
    },
    /// Execute a single hash-shuffle partition join from its left and right shuffled buckets.
    ExecuteShufflePartition {
        partition_id: usize,
        left_batch: WireRowBatch,
        right_batch: WireRowBatch,
        slice: Box<JoinSliceSpec>,
    },
}

mod usize_map_serde {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S, V>(
        map: &BTreeMap<usize, V>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
        V: Serialize,
    {
        use serde::ser::SerializeMap;
        let mut s = serializer.serialize_map(Some(map.len()))?;
        for (k, v) in map {
            s.serialize_entry(&k.to_string(), v)?;
        }
        s.end()
    }

    pub(super) fn deserialize<'de, D, V>(deserializer: D) -> Result<BTreeMap<usize, V>, D::Error>
    where
        D: Deserializer<'de>,
        V: Deserialize<'de>,
    {
        let raw = BTreeMap::<String, V>::deserialize(deserializer)?;
        let mut out = BTreeMap::new();
        for (k, v) in raw {
            let pid = k
                .parse::<usize>()
                .map_err(|_| serde::de::Error::custom(format!("invalid partition id '{k}'")))?;
            out.insert(pid, v);
        }
        Ok(out)
    }
}

/// Internal fragment reply returned by a worker node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DistributedJoinFragmentReply {
    Rows {
        batch: WireRowBatch,
        #[serde(default)]
        budget_exceeded: bool,
    },
    PartialAgg {
        batch: PartialAggBatch,
    },
    ShuffledBuckets {
        num_partitions: usize,
        #[serde(default)]
        columns: Vec<String>,
        #[serde(with = "usize_map_serde")]
        buckets: BTreeMap<usize, WireRowBatch>,
        total_rows: usize,
    },
}

/// Encode a [`DistributedJoinFragmentRequest`] as a prefixed JSON RPC envelope with strict byte
/// and structural validation.
pub fn encode_join_fragment_rpc(request: &DistributedJoinFragmentRequest) -> RedDBResult<String> {
    validate_fragment_request(request)?;
    let json = ::serde_json::to_string(request).map_err(|err| {
        RedDBError::InvalidOperation(format!("failed to encode join fragment RPC: {err}"))
    })?;
    let total_len = INTERNAL_DIST_JOIN_PREFIX.len().saturating_add(json.len());
    if total_len > MAX_DIST_JOIN_RPC_BYTES {
        return Err(RedDBError::InvalidOperation(format!(
            "encoded join fragment RPC size {total_len} exceeds limit {MAX_DIST_JOIN_RPC_BYTES}"
        )));
    }
    let mut encoded = String::with_capacity(total_len);
    encoded.push_str(INTERNAL_DIST_JOIN_PREFIX);
    encoded.push_str(&json);
    Ok(encoded)
}

/// Decode a prefixed JSON RPC envelope into a [`DistributedJoinFragmentRequest`].
///
/// Returns `Ok(None)` when `raw` does not start with [`INTERNAL_DIST_JOIN_PREFIX`].
pub fn decode_join_fragment_rpc(raw: &str) -> RedDBResult<Option<DistributedJoinFragmentRequest>> {
    let Some(payload) = raw.strip_prefix(INTERNAL_DIST_JOIN_PREFIX) else {
        return Ok(None);
    };
    if raw.len() > MAX_DIST_JOIN_RPC_BYTES {
        return Err(RedDBError::InvalidOperation(format!(
            "join fragment RPC envelope size {} exceeds limit {MAX_DIST_JOIN_RPC_BYTES}",
            raw.len()
        )));
    }
    if payload.trim().is_empty() {
        return Err(RedDBError::InvalidOperation(
            "join fragment RPC payload is empty".into(),
        ));
    }
    let request: DistributedJoinFragmentRequest =
        ::serde_json::from_str(payload).map_err(|err| {
            RedDBError::InvalidOperation(format!("malformed join fragment RPC payload: {err}"))
        })?;
    validate_fragment_request(&request)?;
    Ok(Some(request))
}

/// Encode a [`DistributedJoinFragmentReply`] as a JSON envelope enforcing [`MAX_DIST_JOIN_RPC_BYTES`].
pub fn encode_join_fragment_reply(reply: &DistributedJoinFragmentReply) -> RedDBResult<String> {
    validate_fragment_reply(reply)?;
    let encoded = ::serde_json::to_string(reply).map_err(|err| {
        RedDBError::InvalidOperation(format!("failed to encode join fragment reply: {err}"))
    })?;
    if encoded.len() > MAX_DIST_JOIN_RPC_BYTES {
        return Err(RedDBError::InvalidOperation(format!(
            "encoded join fragment reply size {} exceeds limit {MAX_DIST_JOIN_RPC_BYTES}",
            encoded.len()
        )));
    }
    Ok(encoded)
}

/// Decode a [`DistributedJoinFragmentReply`] with strict byte-size and structural checks.
pub fn decode_join_fragment_reply(raw: &str) -> RedDBResult<DistributedJoinFragmentReply> {
    if raw.len() > MAX_DIST_JOIN_RPC_BYTES {
        return Err(RedDBError::InvalidOperation(format!(
            "join fragment reply size {} exceeds limit {MAX_DIST_JOIN_RPC_BYTES}",
            raw.len()
        )));
    }
    let reply: DistributedJoinFragmentReply = ::serde_json::from_str(raw).map_err(|err| {
        RedDBError::InvalidOperation(format!("malformed join fragment reply: {err}"))
    })?;
    validate_fragment_reply(&reply)?;
    Ok(reply)
}

fn validate_fragment_request(request: &DistributedJoinFragmentRequest) -> RedDBResult<()> {
    match request {
        DistributedJoinFragmentRequest::ScanRangeSlice {
            table,
            ownership_epoch,
            pushed_filter,
            shuffle_partitions,
            shuffle_key_columns,
            max_rows,
            ..
        } => {
            if table.trim().is_empty() {
                return Err(RedDBError::InvalidOperation(
                    "ScanRangeSlice requires non-empty table name".into(),
                ));
            }
            if *ownership_epoch == 0 {
                return Err(RedDBError::InvalidOperation(
                    "ScanRangeSlice requires ownership_epoch >= 1".into(),
                ));
            }
            if *max_rows == 0 || *max_rows > MAX_JOIN_MATERIALIZED_ROWS {
                return Err(RedDBError::InvalidOperation(format!(
                    "ScanRangeSlice max_rows {max_rows} out of bounds 1..={MAX_JOIN_MATERIALIZED_ROWS}"
                )));
            }
            if let Some(parts) = shuffle_partitions {
                if *parts == 0 || *parts > MAX_SHUFFLE_PARTITIONS {
                    return Err(RedDBError::InvalidOperation(format!(
                        "shuffle_partitions {parts} out of bounds 1..={MAX_SHUFFLE_PARTITIONS}"
                    )));
                }
                if shuffle_key_columns.is_empty() {
                    return Err(RedDBError::InvalidOperation(
                        "shuffle scan requires at least one shuffle_key_column".into(),
                    ));
                }
            }
            if let Some(pred) = pushed_filter {
                validate_predicate_depth(pred, 1)?;
            }
            Ok(())
        }
        DistributedJoinFragmentRequest::ExecuteBroadcastProbe {
            probe_table,
            probe_ownership_epoch,
            probe_filter,
            build_batch,
            slice,
            ..
        } => {
            if probe_table.trim().is_empty() || *probe_ownership_epoch == 0 {
                return Err(RedDBError::InvalidOperation(
                    "ExecuteBroadcastProbe requires non-empty probe_table and epoch >= 1".into(),
                ));
            }
            build_batch.validate(MAX_JOIN_MATERIALIZED_ROWS)?;
            if let Some(pred) = probe_filter {
                validate_predicate_depth(pred, 1)?;
            }
            validate_slice_spec(slice)
        }
        DistributedJoinFragmentRequest::ExecuteColocatedSlice {
            left_ownership_epoch,
            right_ownership_epoch,
            left_filter,
            right_filter,
            slice,
            ..
        } => {
            if *left_ownership_epoch == 0 || *right_ownership_epoch == 0 {
                return Err(RedDBError::InvalidOperation(
                    "ExecuteColocatedSlice requires ownership_epoch >= 1 on both sides".into(),
                ));
            }
            if let Some(pred) = left_filter {
                validate_predicate_depth(pred, 1)?;
            }
            if let Some(pred) = right_filter {
                validate_predicate_depth(pred, 1)?;
            }
            validate_slice_spec(slice)
        }
        DistributedJoinFragmentRequest::ExecuteShufflePartition {
            partition_id,
            left_batch,
            right_batch,
            slice,
        } => {
            if *partition_id >= MAX_SHUFFLE_PARTITIONS {
                return Err(RedDBError::InvalidOperation(format!(
                    "shuffle partition_id {partition_id} >= MAX_SHUFFLE_PARTITIONS"
                )));
            }
            left_batch.validate(MAX_JOIN_MATERIALIZED_ROWS)?;
            right_batch.validate(MAX_JOIN_MATERIALIZED_ROWS)?;
            validate_slice_spec(slice)
        }
    }
}

fn validate_slice_spec(slice: &JoinSliceSpec) -> RedDBResult<()> {
    if slice.left_table.trim().is_empty() || slice.right_table.trim().is_empty() {
        return Err(RedDBError::InvalidOperation(
            "join slice requires non-empty left and right table names".into(),
        ));
    }
    if slice.max_output_rows == 0 || slice.max_output_rows > MAX_JOIN_MATERIALIZED_ROWS {
        return Err(RedDBError::InvalidOperation(format!(
            "join slice max_output_rows {} out of bounds",
            slice.max_output_rows
        )));
    }
    if slice.join_type != JoinType::Cross && slice.equi_keys.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "non-CROSS join slice requires at least one equi-join key pair".into(),
        ));
    }
    if let Some(pred) = &slice.residual_filter {
        validate_predicate_depth(pred, 1)?;
    }
    if let Some(projections) = &slice.projections {
        for proj in projections {
            validate_value_expr_depth(&proj.expr, 1)?;
        }
    }
    if let Some(agg) = &slice.agg {
        for item in &agg.aggregates {
            if let Some(input) = &item.input {
                validate_value_expr_depth(input, 1)?;
            }
        }
        if let Some(having) = &agg.having {
            validate_predicate_depth(having, 1)?;
        }
    }
    if let Some(top_n) = &slice.top_n {
        for item in &top_n.order_by {
            validate_value_expr_depth(&item.expr, 1)?;
        }
    }
    Ok(())
}

fn validate_fragment_reply(reply: &DistributedJoinFragmentReply) -> RedDBResult<()> {
    match reply {
        DistributedJoinFragmentReply::Rows { batch, .. } => {
            batch.validate(MAX_JOIN_MATERIALIZED_ROWS)
        }
        DistributedJoinFragmentReply::PartialAgg { batch } => {
            if batch.groups.len() > MAX_JOIN_MATERIALIZED_ROWS {
                return Err(RedDBError::MaterializationLimitExceeded {
                    executor: "distributed_join",
                    limit: MAX_JOIN_MATERIALIZED_ROWS,
                    current: batch.groups.len(),
                });
            }
            for group in &batch.groups {
                for state in &group.states {
                    match state {
                        PartialAggState::Sum { float_sum, .. } if !float_sum.is_finite() => {
                            return Err(RedDBError::InvalidOperation(
                                "non-finite SUM state in join fragment reply".into(),
                            ));
                        }
                        PartialAggState::Avg { sum, .. } if !sum.is_finite() => {
                            return Err(RedDBError::InvalidOperation(
                                "non-finite AVG state in join fragment reply".into(),
                            ));
                        }
                        _ => {}
                    }
                }
            }
            Ok(())
        }
        DistributedJoinFragmentReply::ShuffledBuckets {
            num_partitions,
            buckets,
            total_rows,
            ..
        } => {
            if *num_partitions == 0 || *num_partitions > MAX_SHUFFLE_PARTITIONS {
                return Err(RedDBError::InvalidOperation(format!(
                    "ShuffledBuckets num_partitions {num_partitions} out of bounds"
                )));
            }
            if *total_rows > MAX_JOIN_MATERIALIZED_ROWS {
                return Err(RedDBError::MaterializationLimitExceeded {
                    executor: "distributed_join",
                    limit: MAX_JOIN_MATERIALIZED_ROWS,
                    current: *total_rows,
                });
            }
            let mut counted = 0usize;
            for (&partition_id, batch) in buckets {
                if partition_id >= *num_partitions {
                    return Err(RedDBError::InvalidOperation(format!(
                        "bucket partition_id {partition_id} >= num_partitions {num_partitions}"
                    )));
                }
                batch.validate(MAX_JOIN_MATERIALIZED_ROWS)?;
                counted = counted.saturating_add(batch.rows.len());
            }
            if counted > MAX_JOIN_MATERIALIZED_ROWS {
                return Err(RedDBError::MaterializationLimitExceeded {
                    executor: "distributed_join",
                    limit: MAX_JOIN_MATERIALIZED_ROWS,
                    current: counted,
                });
            }
            Ok(())
        }
    }
}

fn validate_predicate_depth(pred: &JoinPredicate, depth: usize) -> RedDBResult<()> {
    if depth > MAX_PREDICATE_DEPTH {
        return Err(RedDBError::InvalidOperation(format!(
            "join predicate nesting exceeds maximum depth {MAX_PREDICATE_DEPTH}"
        )));
    }
    let next = depth.saturating_add(1);
    match pred {
        JoinPredicate::Compare { lhs, rhs, .. } => {
            validate_value_expr_depth(lhs, next)?;
            validate_value_expr_depth(rhs, next)
        }
        JoinPredicate::And { left, right } | JoinPredicate::Or { left, right } => {
            validate_predicate_depth(left, next)?;
            validate_predicate_depth(right, next)
        }
        JoinPredicate::Not { inner } => validate_predicate_depth(inner, next),
        JoinPredicate::IsNull { expr }
        | JoinPredicate::IsNotNull { expr }
        | JoinPredicate::InList { expr, .. }
        | JoinPredicate::Between { expr, .. }
        | JoinPredicate::Like { expr, .. }
        | JoinPredicate::StartsWith { expr, .. }
        | JoinPredicate::EndsWith { expr, .. }
        | JoinPredicate::Contains { expr, .. } => validate_value_expr_depth(expr, next),
    }
}

fn validate_value_expr_depth(expr: &JoinValueExpr, depth: usize) -> RedDBResult<()> {
    if depth > MAX_PREDICATE_DEPTH {
        return Err(RedDBError::InvalidOperation(format!(
            "join expression nesting exceeds maximum depth {MAX_PREDICATE_DEPTH}"
        )));
    }
    let next = depth.saturating_add(1);
    match expr {
        JoinValueExpr::Literal { .. }
        | JoinValueExpr::Column { .. }
        | JoinValueExpr::AggSlot { .. } => Ok(()),
        JoinValueExpr::Neg { operand } => validate_value_expr_depth(operand, next),
        JoinValueExpr::BinaryArith { lhs, rhs, .. } => {
            validate_value_expr_depth(lhs, next)?;
            validate_value_expr_depth(rhs, next)
        }
    }
}

/// Topology view of a single owned table range returned by [`DistributedJoinHost::table_ranges`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinRangeTarget {
    pub range_id: u64,
    pub owner_id: String,
    pub owner_grpc_addr: String,
    pub ownership_epoch: u64,
    pub shard_column: Option<String>,
    pub shard_key_mode: ShardKeyMode,
    pub slot_start: u16,
    pub slot_end: u16,
    pub lower_bound: RangeBound,
    pub upper_bound: RangeBound,
    pub logical_partition_id: Option<String>,
    pub estimated_rows: Option<u64>,
    pub estimated_bytes: Option<u64>,
}

/// Boxed `Send` future alias used by [`DistributedJoinHost`] to avoid extra async-trait crates.
pub type BoxJoinFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Cluster topology and fragment RPC port trait decoupling the distributed join engine from
/// `LiveClusterCoordinator` (enabling Wave F wiring and pure multi-shard tests).
pub trait DistributedJoinHost: Send + Sync {
    /// Inspect all currently owned ranges for `collection`.
    fn table_ranges(&self, collection: &str) -> Vec<JoinRangeTarget>;

    /// Return currently live data nodes as `(node_id, grpc_addr)`.
    fn live_data_nodes(&self) -> Vec<(String, String)>;

    /// Return this coordinator's local node identifier.
    fn local_node_id(&self) -> &str;

    /// Dispatch a join fragment request to `target_node_id` (locally or via remote gRPC).
    fn execute_fragment<'a>(
        &'a self,
        target_node_id: &'a str,
        req: DistributedJoinFragmentRequest,
    ) -> BoxJoinFuture<'a, RedDBResult<DistributedJoinFragmentReply>>;
}

/// Local storage read port used by [`handle_local_join_fragment`] on worker nodes.
pub trait LocalRangeScanner: Send + Sync {
    /// Scan rows belonging to `(table, range_id)` verified against `ownership_epoch`.
    /// Implementors may optionally honor `required_columns` as a projection pushdown hint.
    fn scan_local_range(
        &self,
        table: &str,
        range_id: u64,
        ownership_epoch: u64,
        required_columns: Option<&[String]>,
    ) -> RedDBResult<WireRowBatch>;
}

struct TryJoinAllBounded<'a, T> {
    futures: Vec<Option<BoxJoinFuture<'a, RedDBResult<T>>>>,
    results: Vec<Option<T>>,
    active: Vec<usize>,
    next_idx: usize,
    max_concurrency: usize,
}

impl<'a, T: Unpin> Future for TryJoinAllBounded<'a, T> {
    type Output = RedDBResult<Vec<T>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            while this.active.len() < this.max_concurrency && this.next_idx < this.futures.len() {
                this.active.push(this.next_idx);
                this.next_idx += 1;
            }
            if this.active.is_empty() {
                let mut out = Vec::with_capacity(this.results.len());
                for slot in &mut this.results {
                    if let Some(val) = slot.take() {
                        out.push(val);
                    }
                }
                return Poll::Ready(Ok(out));
            }
            let mut made_progress = false;
            let mut idx = 0;
            while idx < this.active.len() {
                let slot = this.active[idx];
                let poll_res = match this.futures[slot].as_mut() {
                    Some(fut) => fut.as_mut().poll(cx),
                    None => {
                        this.active.swap_remove(idx);
                        continue;
                    }
                };
                match poll_res {
                    Poll::Ready(Ok(val)) => {
                        this.futures[slot] = None;
                        this.results[slot] = Some(val);
                        this.active.swap_remove(idx);
                        made_progress = true;
                    }
                    Poll::Ready(Err(err)) => {
                        this.futures.clear();
                        this.active.clear();
                        return Poll::Ready(Err(err));
                    }
                    Poll::Pending => {
                        idx += 1;
                    }
                }
            }
            if !made_progress {
                return Poll::Pending;
            }
        }
    }
}

fn try_join_all_bounded<'a, T: Unpin>(
    futures: Vec<BoxJoinFuture<'a, RedDBResult<T>>>,
    max_concurrency: usize,
) -> TryJoinAllBounded<'a, T> {
    let count = futures.len();
    let mut results = Vec::with_capacity(count);
    for _ in 0..count {
        results.push(None);
    }
    let bounded = max_concurrency.max(1);
    TryJoinAllBounded {
        futures: futures.into_iter().map(Some).collect(),
        results,
        active: Vec::with_capacity(bounded.min(count)),
        next_idx: 0,
        max_concurrency: bounded,
    }
}

async fn execute_fragments_bounded<H: DistributedJoinHost + ?Sized>(
    host: &H,
    dispatches: Vec<(String, DistributedJoinFragmentRequest)>,
) -> RedDBResult<Vec<DistributedJoinFragmentReply>> {
    if dispatches.is_empty() {
        return Ok(Vec::new());
    }
    let semaphore = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_JOIN_RPCS));
    let mut futures: Vec<BoxJoinFuture<'_, RedDBResult<DistributedJoinFragmentReply>>> =
        Vec::with_capacity(dispatches.len());
    for (target_node_id, req) in dispatches {
        let sem = Arc::clone(&semaphore);
        futures.push(Box::pin(async move {
            let _permit = sem.acquire_owned().await.map_err(|_| {
                RedDBError::Internal(
                    "distributed join concurrency semaphore closed unexpectedly".into(),
                )
            })?;
            host.execute_fragment(&target_node_id, req).await
        }));
    }
    try_join_all_bounded(futures, MAX_CONCURRENT_JOIN_RPCS).await
}

/// Matched 1-to-1 pair of left and right ranges owned by the exact same node with identical bounds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColocatedRangePair {
    pub left_range_id: u64,
    pub right_range_id: u64,
    pub owner_id: String,
    pub owner_grpc_addr: String,
    pub left_ownership_epoch: u64,
    pub right_ownership_epoch: u64,
    pub slot_start: u16,
    pub slot_end: u16,
    pub lower_bound: RangeBound,
    pub upper_bound: RangeBound,
}

/// Cost-based physical execution strategy chosen by [`plan_distributed_join`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "strategy", rename_all = "snake_case")]
pub enum JoinStrategy {
    Colocated {
        left_table: String,
        right_table: String,
        join_key_left: String,
        join_key_right: String,
        pairs: Vec<ColocatedRangePair>,
    },
    Broadcast {
        build_side: JoinSide,
        max_rows: usize,
        max_bytes: usize,
    },
    HashShuffle {
        num_partitions: usize,
    },
}

/// Complete physical distributed join plan produced by [`plan_distributed_join`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributedJoinPlan {
    pub strategy: JoinStrategy,
    #[serde(with = "join_type_serde")]
    pub join_type: JoinType,
    pub left: JoinTableSpec,
    pub right: JoinTableSpec,
    pub equi_keys: Vec<JoinKeyPair>,
    pub using_columns: Vec<String>,
    pub residual_filter: Option<JoinPredicate>,
    pub projections: Option<Vec<JoinProjectionCol>>,
    pub agg: Option<JoinAggPlan>,
    pub top_n: Option<JoinTopNPlan>,
    pub max_output_rows: usize,
}

impl DistributedJoinPlan {
    pub fn slice_spec(&self) -> JoinSliceSpec {
        JoinSliceSpec {
            join_type: self.join_type,
            left_table: self.left.table.clone(),
            left_alias: self.left.alias.clone(),
            right_table: self.right.table.clone(),
            right_alias: self.right.alias.clone(),
            equi_keys: self.equi_keys.clone(),
            using_columns: self.using_columns.clone(),
            residual_filter: self.residual_filter.clone(),
            projections: self.projections.clone(),
            agg: self.agg.clone(),
            top_n: self.top_n.clone(),
            max_output_rows: self.max_output_rows,
        }
    }
}

#[derive(Debug, Clone)]
struct SideContext<'a> {
    left_table: &'a str,
    left_alias: &'a str,
    right_table: &'a str,
    right_alias: &'a str,
}

impl<'a> SideContext<'a> {
    fn resolve_table_qualifier(&self, qualifier: &str) -> Option<JoinSide> {
        if qualifier.is_empty() {
            return None;
        }
        let matches_left_alias = qualifier == self.left_alias;
        let matches_right_alias = qualifier == self.right_alias;
        if matches_left_alias && !matches_right_alias {
            return Some(JoinSide::LeftInput);
        }
        if matches_right_alias && !matches_left_alias {
            return Some(JoinSide::RightInput);
        }
        let matches_left_table = qualifier == self.left_table;
        let matches_right_table = qualifier == self.right_table;
        if matches_left_table && !matches_right_table {
            return Some(JoinSide::LeftInput);
        }
        if matches_right_table && !matches_left_table {
            return Some(JoinSide::RightInput);
        }
        None
    }
}

/// Analyze a parsed [`JoinQuery`] against cluster topology and produce a validated
/// [`DistributedJoinPlan`].
pub fn plan_distributed_join<H: DistributedJoinHost + ?Sized>(
    host: &H,
    query: &JoinQuery,
    config: DistributedJoinConfig,
) -> RedDBResult<DistributedJoinPlan> {
    let config = config.normalized();
    validate_join_query_eligibility(query)?;

    let left_tq = extract_plain_table_query(query.left.as_ref(), "left")?;
    let right_tq = extract_plain_table_query(query.right.as_ref(), "right")?;

    let left_alias = left_tq.alias.as_deref().unwrap_or(&left_tq.table);
    let right_alias = right_tq.alias.as_deref().unwrap_or(&right_tq.table);
    if left_alias == right_alias {
        return Err(RedDBError::InvalidOperation(format!(
            "distributed join requires distinct table names or aliases (duplicate '{left_alias}')"
        )));
    }
    let ctx = SideContext {
        left_table: &left_tq.table,
        left_alias,
        right_table: &right_tq.table,
        right_alias,
    };
    let join_type = query.join_type;

    let (mut equi_keys, raw_conjuncts) = extract_equi_keys_and_conjuncts(query, &ctx)?;
    if join_type == JoinType::Cross {
        equi_keys.clear();
    } else if equi_keys.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "distributed non-CROSS join requires at least one equi-join ON/USING key".into(),
        ));
    }

    let (left_leaf_pred, right_leaf_pred) = (
        lower_table_leaf_filter(left_tq)?,
        lower_table_leaf_filter(right_tq)?,
    );
    let (left_pushed_where, right_pushed_where, residual_filter) =
        split_where_predicates(raw_conjuncts, join_type, &ctx)?;
    let left_filter = combine_optional_and(left_leaf_pred, left_pushed_where);
    let right_filter = combine_optional_and(right_leaf_pred, right_pushed_where);

    let (projections, mut agg) = plan_projections_and_agg(query)?;
    let top_n = plan_top_n(query, projections.as_deref(), agg.as_mut())?;

    let (left_req_cols, right_req_cols) = compute_pruned_columns(
        &ctx,
        &equi_keys,
        &query.using_columns,
        left_filter.as_ref(),
        right_filter.as_ref(),
        residual_filter.as_ref(),
        projections.as_deref(),
        agg.as_ref(),
        top_n.as_ref(),
    );

    let left_ranges = host.table_ranges(&left_tq.table);
    let right_ranges = host.table_ranges(&right_tq.table);
    if left_ranges.is_empty() {
        return Err(RedDBError::NotFound(format!(
            "no cluster ranges found for left join table '{}'",
            left_tq.table
        )));
    }
    if right_ranges.is_empty() {
        return Err(RedDBError::NotFound(format!(
            "no cluster ranges found for right join table '{}'",
            right_tq.table
        )));
    }

    let strategy = choose_join_strategy(
        &left_tq.table,
        &right_tq.table,
        join_type,
        &equi_keys,
        &left_ranges,
        &right_ranges,
        config,
    );

    Ok(DistributedJoinPlan {
        strategy,
        join_type,
        left: JoinTableSpec {
            table: left_tq.table.clone(),
            alias: left_alias.to_owned(),
            pushed_filter: left_filter,
            required_columns: left_req_cols,
        },
        right: JoinTableSpec {
            table: right_tq.table.clone(),
            alias: right_alias.to_owned(),
            pushed_filter: right_filter,
            required_columns: right_req_cols,
        },
        equi_keys,
        using_columns: query.using_columns.clone(),
        residual_filter,
        projections,
        agg,
        top_n,
        max_output_rows: config.max_materialized_rows,
    })
}

fn validate_join_query_eligibility(query: &JoinQuery) -> RedDBResult<()> {
    if query.lateral {
        return Err(RedDBError::InvalidOperation(
            "distributed join does not support LATERAL joins".into(),
        ));
    }
    if query.limit_param.is_some() || query.offset_param.is_some() {
        return Err(RedDBError::InvalidOperation(
            "distributed join does not support unbound LIMIT/OFFSET parameters".into(),
        ));
    }
    if query
        .return_
        .iter()
        .any(|p| matches!(p, Projection::Window { .. }))
    {
        return Err(RedDBError::InvalidOperation(
            "distributed join does not support window functions".into(),
        ));
    }
    for item in &query.return_items {
        if let SelectItem::Expr { expr, .. } = item {
            check_expr_supported_for_distributed_join(expr)?;
        }
    }
    if let Some(having) = &query.having {
        check_expr_supported_for_distributed_join(having)?;
    }
    for order in &query.order_by {
        if let Some(expr) = &order.expr {
            check_expr_supported_for_distributed_join(expr)?;
        }
    }
    if let Some(filter) = effective_join_filter(query) {
        check_filter_supported_for_distributed_join(&filter, 1)?;
    }
    Ok(())
}

fn check_expr_supported_for_distributed_join(expr: &Expr) -> RedDBResult<()> {
    let mut unsupported: Option<&'static str> = None;
    visit_expr(expr, &mut |node| {
        if unsupported.is_some() {
            return;
        }
        match node {
            Expr::Subquery { .. } => {
                unsupported =
                    Some("distributed join does not support correlated or nested subqueries");
            }
            Expr::WindowFunctionCall { .. } => {
                unsupported = Some("distributed join does not support window functions");
            }
            Expr::Parameter { .. } => {
                unsupported = Some("distributed join does not support unbound parameters");
            }
            _ => {}
        }
    });
    if let Some(reason) = unsupported {
        return Err(RedDBError::InvalidOperation(reason.to_owned()));
    }
    Ok(())
}

fn check_filter_supported_for_distributed_join(filter: &Filter, depth: usize) -> RedDBResult<()> {
    if depth > MAX_PREDICATE_DEPTH {
        return Err(RedDBError::InvalidOperation(format!(
            "join filter nesting exceeds maximum depth {MAX_PREDICATE_DEPTH}"
        )));
    }
    let next = depth.saturating_add(1);
    match filter {
        Filter::CompareExpr { lhs, rhs, .. } => {
            check_expr_supported_for_distributed_join(lhs)?;
            check_expr_supported_for_distributed_join(rhs)
        }
        Filter::And(l, r) | Filter::Or(l, r) => {
            check_filter_supported_for_distributed_join(l, next)?;
            check_filter_supported_for_distributed_join(r, next)
        }
        Filter::Not(inner) => check_filter_supported_for_distributed_join(inner, next),
        Filter::Compare { .. }
        | Filter::CompareFields { .. }
        | Filter::IsNull(_)
        | Filter::IsNotNull(_)
        | Filter::In { .. }
        | Filter::Between { .. }
        | Filter::Like { .. }
        | Filter::StartsWith { .. }
        | Filter::EndsWith { .. }
        | Filter::Contains { .. } => Ok(()),
    }
}

fn extract_plain_table_query<'a>(
    expr: &'a QueryExpr,
    side_label: &str,
) -> RedDBResult<&'a TableQuery> {
    let QueryExpr::Table(tq) = expr else {
        return Err(RedDBError::InvalidOperation(format!(
            "distributed join requires plain table input on {side_label} side"
        )));
    };
    if !matches!(tq.source, None | Some(TableSource::Name(_))) {
        return Err(RedDBError::InvalidOperation(format!(
            "distributed join does not support subqueries or derived sources on {side_label} side"
        )));
    }
    if tq.table.trim().is_empty() {
        return Err(RedDBError::InvalidOperation(format!(
            "distributed join {side_label} table name must not be empty"
        )));
    }
    if tq.has_expansion()
        || tq.as_of.is_some()
        || tq.sessionize.is_some()
        || tq.distinct
        || !tq.distinct_on.is_empty()
        || !tq.group_by.is_empty()
        || !tq.group_by_exprs.is_empty()
        || tq.having.is_some()
        || tq.having_expr.is_some()
        || tq.limit.is_some()
        || tq.offset.is_some()
    {
        return Err(RedDBError::InvalidOperation(format!(
            "distributed join does not support nested query clauses on {side_label} table '{}'",
            tq.table
        )));
    }
    if let Some(where_expr) = &tq.where_expr {
        check_expr_supported_for_distributed_join(where_expr)?;
    }
    if let Some(filter) = &tq.filter {
        check_filter_supported_for_distributed_join(filter, 1)?;
    }
    Ok(tq)
}

fn lower_table_leaf_filter(tq: &TableQuery) -> RedDBResult<Option<JoinPredicate>> {
    let from_filter = match &tq.filter {
        Some(f) => Some(strip_table_qualifier_predicate(lower_filter(f, 1)?)),
        None => None,
    };
    let from_where = match &tq.where_expr {
        Some(e) => Some(strip_table_qualifier_predicate(lower_expr_to_predicate(
            e, 1, None,
        )?)),
        None => None,
    };
    Ok(combine_optional_and(from_filter, from_where))
}

fn extract_equi_keys_and_conjuncts(
    query: &JoinQuery,
    ctx: &SideContext<'_>,
) -> RedDBResult<(Vec<JoinKeyPair>, Vec<JoinPredicate>)> {
    let mut keys: Vec<JoinKeyPair> = Vec::new();
    let mut seen_pairs: BTreeSet<(String, String)> = BTreeSet::new();
    let mut push_key = |left_col: String, right_col: String| {
        if seen_pairs.insert((left_col.clone(), right_col.clone())) {
            keys.push(JoinKeyPair {
                left_column: left_col,
                right_column: right_col,
            });
        }
    };

    if query.join_type != JoinType::Cross {
        if let Some((l_col, r_col)) =
            extract_condition_pair(&query.on.left_field, &query.on.right_field, ctx)?
        {
            push_key(l_col, r_col);
        }
        for col in &query.using_columns {
            if col.trim().is_empty() {
                return Err(RedDBError::InvalidOperation(
                    "JOIN USING column name must not be empty".into(),
                ));
            }
            push_key(col.clone(), col.clone());
        }
    }

    let mut remaining = Vec::new();
    if let Some(filter) = effective_join_filter(query) {
        let mut raw_filters = Vec::new();
        flatten_filter_and(&filter, &mut raw_filters, 1)?;
        for f in raw_filters {
            let lowered = lower_filter(&f, 1)?;
            let mut lowered_conjuncts = Vec::new();
            flatten_join_predicate_and(lowered, &mut lowered_conjuncts);
            for pred in lowered_conjuncts {
                if query.join_type == JoinType::Inner {
                    if let Some((l_col, r_col)) = try_extract_equi_pair_from_predicate(&pred, ctx) {
                        push_key(l_col, r_col);
                        continue;
                    }
                }
                remaining.push(pred);
            }
        }
    }
    Ok((keys, remaining))
}

fn extract_condition_pair(
    left_field: &FieldRef,
    right_field: &FieldRef,
    ctx: &SideContext<'_>,
) -> RedDBResult<Option<(String, String)>> {
    let (lt, lc) = field_ref_table_col(left_field)?;
    let (rt, rc) = field_ref_table_col(right_field)?;
    if lc.is_empty() && rc.is_empty() {
        return Ok(None);
    }
    if lc.is_empty() || rc.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "join ON condition has an empty column name".into(),
        ));
    }
    let l_side = ctx.resolve_table_qualifier(lt);
    let r_side = ctx.resolve_table_qualifier(rt);
    match (l_side, r_side) {
        (Some(JoinSide::LeftInput), Some(JoinSide::RightInput))
        | (Some(JoinSide::LeftInput), None)
        | (None, Some(JoinSide::RightInput))
        | (None, None) => Ok(Some((lc.to_owned(), rc.to_owned()))),
        (Some(JoinSide::RightInput), Some(JoinSide::LeftInput))
        | (Some(JoinSide::RightInput), None)
        | (None, Some(JoinSide::LeftInput)) => Ok(Some((rc.to_owned(), lc.to_owned()))),
        (Some(JoinSide::LeftInput), Some(JoinSide::LeftInput))
        | (Some(JoinSide::RightInput), Some(JoinSide::RightInput)) => {
            Err(RedDBError::InvalidOperation(
                "join ON condition must reference both left and right tables".into(),
            ))
        }
    }
}

fn try_extract_equi_pair_from_predicate(
    pred: &JoinPredicate,
    ctx: &SideContext<'_>,
) -> Option<(String, String)> {
    let JoinPredicate::Compare {
        lhs: JoinValueExpr::Column { field: lf },
        op: CompareOp::Eq,
        rhs: JoinValueExpr::Column { field: rf },
    } = pred
    else {
        return None;
    };
    let l_side = ctx.resolve_table_qualifier(&lf.table)?;
    let r_side = ctx.resolve_table_qualifier(&rf.table)?;
    match (l_side, r_side) {
        (JoinSide::LeftInput, JoinSide::RightInput) => Some((lf.column.clone(), rf.column.clone())),
        (JoinSide::RightInput, JoinSide::LeftInput) => Some((rf.column.clone(), lf.column.clone())),
        _ => None,
    }
}

fn split_where_predicates(
    conjuncts: Vec<JoinPredicate>,
    join_type: JoinType,
    ctx: &SideContext<'_>,
) -> RedDBResult<(
    Option<JoinPredicate>,
    Option<JoinPredicate>,
    Option<JoinPredicate>,
)> {
    let left_push_safe = matches!(
        join_type,
        JoinType::Inner | JoinType::Cross | JoinType::LeftOuter
    );
    let right_push_safe = matches!(
        join_type,
        JoinType::Inner | JoinType::Cross | JoinType::RightOuter
    );

    let mut left_preds = Vec::new();
    let mut right_preds = Vec::new();
    let mut residual_preds = Vec::new();

    for pred in conjuncts {
        let usage = classify_predicate_sides(&pred, ctx);
        if usage.ambiguous || (usage.left && usage.right) || (!usage.left && !usage.right) {
            residual_preds.push(pred);
        } else if usage.left {
            if left_push_safe {
                left_preds.push(strip_table_qualifier_predicate(pred));
            } else {
                residual_preds.push(pred);
            }
        } else if usage.right {
            if right_push_safe {
                right_preds.push(strip_table_qualifier_predicate(pred));
            } else {
                residual_preds.push(pred);
            }
        }
    }

    Ok((
        fold_and_predicates(left_preds),
        fold_and_predicates(right_preds),
        fold_and_predicates(residual_preds),
    ))
}

#[derive(Debug, Default, Clone, Copy)]
struct SideUsage {
    left: bool,
    right: bool,
    ambiguous: bool,
}

fn classify_predicate_sides(pred: &JoinPredicate, ctx: &SideContext<'_>) -> SideUsage {
    let mut usage = SideUsage::default();
    visit_predicate_fields(
        pred,
        &mut |field| match ctx.resolve_table_qualifier(&field.table) {
            Some(JoinSide::LeftInput) => usage.left = true,
            Some(JoinSide::RightInput) => usage.right = true,
            None => usage.ambiguous = true,
        },
    );
    usage
}

fn visit_predicate_fields(pred: &JoinPredicate, visit: &mut impl FnMut(&JoinFieldRef)) {
    match pred {
        JoinPredicate::Compare { lhs, rhs, .. } => {
            visit_value_expr_fields(lhs, visit);
            visit_value_expr_fields(rhs, visit);
        }
        JoinPredicate::And { left, right } | JoinPredicate::Or { left, right } => {
            visit_predicate_fields(left, visit);
            visit_predicate_fields(right, visit);
        }
        JoinPredicate::Not { inner } => visit_predicate_fields(inner, visit),
        JoinPredicate::IsNull { expr }
        | JoinPredicate::IsNotNull { expr }
        | JoinPredicate::InList { expr, .. }
        | JoinPredicate::Between { expr, .. }
        | JoinPredicate::Like { expr, .. }
        | JoinPredicate::StartsWith { expr, .. }
        | JoinPredicate::EndsWith { expr, .. }
        | JoinPredicate::Contains { expr, .. } => visit_value_expr_fields(expr, visit),
    }
}

fn visit_value_expr_fields(expr: &JoinValueExpr, visit: &mut impl FnMut(&JoinFieldRef)) {
    match expr {
        JoinValueExpr::Literal { .. } | JoinValueExpr::AggSlot { .. } => {}
        JoinValueExpr::Column { field } => visit(field),
        JoinValueExpr::Neg { operand } => visit_value_expr_fields(operand, visit),
        JoinValueExpr::BinaryArith { lhs, rhs, .. } => {
            visit_value_expr_fields(lhs, visit);
            visit_value_expr_fields(rhs, visit);
        }
    }
}

fn strip_table_qualifier_predicate(pred: JoinPredicate) -> JoinPredicate {
    match pred {
        JoinPredicate::Compare { lhs, op, rhs } => JoinPredicate::Compare {
            lhs: strip_table_qualifier_expr(lhs),
            op,
            rhs: strip_table_qualifier_expr(rhs),
        },
        JoinPredicate::And { left, right } => JoinPredicate::And {
            left: Box::new(strip_table_qualifier_predicate(*left)),
            right: Box::new(strip_table_qualifier_predicate(*right)),
        },
        JoinPredicate::Or { left, right } => JoinPredicate::Or {
            left: Box::new(strip_table_qualifier_predicate(*left)),
            right: Box::new(strip_table_qualifier_predicate(*right)),
        },
        JoinPredicate::Not { inner } => JoinPredicate::Not {
            inner: Box::new(strip_table_qualifier_predicate(*inner)),
        },
        JoinPredicate::IsNull { expr } => JoinPredicate::IsNull {
            expr: strip_table_qualifier_expr(expr),
        },
        JoinPredicate::IsNotNull { expr } => JoinPredicate::IsNotNull {
            expr: strip_table_qualifier_expr(expr),
        },
        JoinPredicate::InList {
            expr,
            values,
            negated,
        } => JoinPredicate::InList {
            expr: strip_table_qualifier_expr(expr),
            values,
            negated,
        },
        JoinPredicate::Between {
            expr,
            low,
            high,
            negated,
        } => JoinPredicate::Between {
            expr: strip_table_qualifier_expr(expr),
            low,
            high,
            negated,
        },
        JoinPredicate::Like { expr, pattern } => JoinPredicate::Like {
            expr: strip_table_qualifier_expr(expr),
            pattern,
        },
        JoinPredicate::StartsWith { expr, prefix } => JoinPredicate::StartsWith {
            expr: strip_table_qualifier_expr(expr),
            prefix,
        },
        JoinPredicate::EndsWith { expr, suffix } => JoinPredicate::EndsWith {
            expr: strip_table_qualifier_expr(expr),
            suffix,
        },
        JoinPredicate::Contains { expr, substring } => JoinPredicate::Contains {
            expr: strip_table_qualifier_expr(expr),
            substring,
        },
    }
}

fn strip_table_qualifier_expr(expr: JoinValueExpr) -> JoinValueExpr {
    match expr {
        JoinValueExpr::Column { field } => JoinValueExpr::Column {
            field: JoinFieldRef::unqualified(field.column),
        },
        JoinValueExpr::Neg { operand } => JoinValueExpr::Neg {
            operand: Box::new(strip_table_qualifier_expr(*operand)),
        },
        JoinValueExpr::BinaryArith { op, lhs, rhs } => JoinValueExpr::BinaryArith {
            op,
            lhs: Box::new(strip_table_qualifier_expr(*lhs)),
            rhs: Box::new(strip_table_qualifier_expr(*rhs)),
        },
        other => other,
    }
}

fn flatten_filter_and<'a>(
    filter: &'a Filter,
    out: &mut Vec<&'a Filter>,
    depth: usize,
) -> RedDBResult<()> {
    if depth > MAX_PREDICATE_DEPTH {
        return Err(RedDBError::InvalidOperation(format!(
            "join filter nesting exceeds maximum depth {MAX_PREDICATE_DEPTH}"
        )));
    }
    match filter {
        Filter::And(l, r) => {
            flatten_filter_and(l, out, depth.saturating_add(1))?;
            flatten_filter_and(r, out, depth.saturating_add(1))
        }
        other => {
            out.push(other);
            Ok(())
        }
    }
}

fn flatten_join_predicate_and(pred: JoinPredicate, out: &mut Vec<JoinPredicate>) {
    match pred {
        JoinPredicate::And { left, right } => {
            flatten_join_predicate_and(*left, out);
            flatten_join_predicate_and(*right, out);
        }
        other => out.push(other),
    }
}

fn fold_and_predicates(preds: Vec<JoinPredicate>) -> Option<JoinPredicate> {
    preds.into_iter().reduce(|acc, next| JoinPredicate::And {
        left: Box::new(acc),
        right: Box::new(next),
    })
}

fn combine_optional_and(
    a: Option<JoinPredicate>,
    b: Option<JoinPredicate>,
) -> Option<JoinPredicate> {
    match (a, b) {
        (Some(left), Some(right)) => Some(JoinPredicate::And {
            left: Box::new(left),
            right: Box::new(right),
        }),
        (Some(p), None) | (None, Some(p)) => Some(p),
        (None, None) => None,
    }
}

fn field_ref_table_col(field: &FieldRef) -> RedDBResult<(&str, &str)> {
    match field {
        FieldRef::TableColumn { table, column } => Ok((table.as_str(), column.as_str())),
        other => Err(RedDBError::InvalidOperation(format!(
            "distributed join only supports table column references, got {other:?}"
        ))),
    }
}

fn field_ref_to_join_field(field: &FieldRef) -> RedDBResult<JoinFieldRef> {
    let (table, col) = field_ref_table_col(field)?;
    Ok(JoinFieldRef::new(table, col))
}

fn lower_filter(filter: &Filter, depth: usize) -> RedDBResult<JoinPredicate> {
    if depth > MAX_PREDICATE_DEPTH {
        return Err(RedDBError::InvalidOperation(format!(
            "join filter nesting exceeds maximum depth {MAX_PREDICATE_DEPTH}"
        )));
    }
    let next = depth.saturating_add(1);
    match filter {
        Filter::Compare { field, op, value } => Ok(JoinPredicate::Compare {
            lhs: JoinValueExpr::Column {
                field: field_ref_to_join_field(field)?,
            },
            op: *op,
            rhs: JoinValueExpr::Literal {
                value: WireJoinValue::from_value(value),
            },
        }),
        Filter::CompareFields { left, op, right } => Ok(JoinPredicate::Compare {
            lhs: JoinValueExpr::Column {
                field: field_ref_to_join_field(left)?,
            },
            op: *op,
            rhs: JoinValueExpr::Column {
                field: field_ref_to_join_field(right)?,
            },
        }),
        Filter::CompareExpr { lhs, op, rhs } => lower_compare_expr_filter(lhs, *op, rhs, next),
        Filter::And(l, r) => Ok(JoinPredicate::And {
            left: Box::new(lower_filter(l, next)?),
            right: Box::new(lower_filter(r, next)?),
        }),
        Filter::Or(l, r) => Ok(JoinPredicate::Or {
            left: Box::new(lower_filter(l, next)?),
            right: Box::new(lower_filter(r, next)?),
        }),
        Filter::Not(inner) => Ok(JoinPredicate::Not {
            inner: Box::new(lower_filter(inner, next)?),
        }),
        Filter::IsNull(field) => Ok(JoinPredicate::IsNull {
            expr: JoinValueExpr::Column {
                field: field_ref_to_join_field(field)?,
            },
        }),
        Filter::IsNotNull(field) => Ok(JoinPredicate::IsNotNull {
            expr: JoinValueExpr::Column {
                field: field_ref_to_join_field(field)?,
            },
        }),
        Filter::In { field, values } => Ok(JoinPredicate::InList {
            expr: JoinValueExpr::Column {
                field: field_ref_to_join_field(field)?,
            },
            values: values.iter().map(WireJoinValue::from_value).collect(),
            negated: false,
        }),
        Filter::Between { field, low, high } => Ok(JoinPredicate::Between {
            expr: JoinValueExpr::Column {
                field: field_ref_to_join_field(field)?,
            },
            low: WireJoinValue::from_value(low),
            high: WireJoinValue::from_value(high),
            negated: false,
        }),
        Filter::Like { field, pattern } => Ok(JoinPredicate::Like {
            expr: JoinValueExpr::Column {
                field: field_ref_to_join_field(field)?,
            },
            pattern: pattern.clone(),
        }),
        Filter::StartsWith { field, prefix } => Ok(JoinPredicate::StartsWith {
            expr: JoinValueExpr::Column {
                field: field_ref_to_join_field(field)?,
            },
            prefix: prefix.clone(),
        }),
        Filter::EndsWith { field, suffix } => Ok(JoinPredicate::EndsWith {
            expr: JoinValueExpr::Column {
                field: field_ref_to_join_field(field)?,
            },
            suffix: suffix.clone(),
        }),
        Filter::Contains { field, substring } => Ok(JoinPredicate::Contains {
            expr: JoinValueExpr::Column {
                field: field_ref_to_join_field(field)?,
            },
            substring: substring.clone(),
        }),
    }
}

fn lower_compare_expr_filter(
    lhs: &Expr,
    op: CompareOp,
    rhs: &Expr,
    depth: usize,
) -> RedDBResult<JoinPredicate> {
    if op == CompareOp::Eq {
        if let Expr::Literal {
            value: Value::Boolean(expected),
            ..
        } = rhs
        {
            if is_boolean_expr(lhs) {
                let inner = lower_expr_to_predicate(lhs, depth, None)?;
                return Ok(if *expected {
                    inner
                } else {
                    JoinPredicate::Not {
                        inner: Box::new(inner),
                    }
                });
            }
        }
    }
    Ok(JoinPredicate::Compare {
        lhs: lower_value_expr(lhs, depth, None)?,
        op,
        rhs: lower_value_expr(rhs, depth, None)?,
    })
}

fn is_boolean_expr(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::IsNull { .. }
            | Expr::InList { .. }
            | Expr::Between { .. }
            | Expr::UnaryOp {
                op: UnaryOp::Not,
                ..
            }
            | Expr::BinaryOp {
                op: BinOp::And
                    | BinOp::Or
                    | BinOp::Eq
                    | BinOp::Ne
                    | BinOp::Lt
                    | BinOp::Le
                    | BinOp::Gt
                    | BinOp::Ge,
                ..
            }
    )
}

fn lower_expr_to_predicate(
    expr: &Expr,
    depth: usize,
    mut agg_registry: Option<&mut Vec<JoinAggItem>>,
) -> RedDBResult<JoinPredicate> {
    if depth > MAX_PREDICATE_DEPTH {
        return Err(RedDBError::InvalidOperation(format!(
            "join predicate expression exceeds maximum depth {MAX_PREDICATE_DEPTH}"
        )));
    }
    let next = depth.saturating_add(1);
    match expr {
        Expr::BinaryOp { op, lhs, rhs, .. } => match op {
            BinOp::And => Ok(JoinPredicate::And {
                left: Box::new(lower_expr_to_predicate(
                    lhs,
                    next,
                    agg_registry.as_deref_mut(),
                )?),
                right: Box::new(lower_expr_to_predicate(rhs, next, agg_registry)?),
            }),
            BinOp::Or => Ok(JoinPredicate::Or {
                left: Box::new(lower_expr_to_predicate(
                    lhs,
                    next,
                    agg_registry.as_deref_mut(),
                )?),
                right: Box::new(lower_expr_to_predicate(rhs, next, agg_registry)?),
            }),
            BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
                let cmp_op = match op {
                    BinOp::Eq => CompareOp::Eq,
                    BinOp::Ne => CompareOp::Ne,
                    BinOp::Lt => CompareOp::Lt,
                    BinOp::Le => CompareOp::Le,
                    BinOp::Gt => CompareOp::Gt,
                    BinOp::Ge => CompareOp::Ge,
                    _ => unreachable!("invariant: matched comparison BinOp above"),
                };
                Ok(JoinPredicate::Compare {
                    lhs: lower_value_expr(lhs, next, agg_registry.as_deref_mut())?,
                    op: cmp_op,
                    rhs: lower_value_expr(rhs, next, agg_registry)?,
                })
            }
            _ => Err(RedDBError::InvalidOperation(format!(
                "unsupported binary operator {op:?} in distributed join predicate"
            ))),
        },
        Expr::UnaryOp {
            op: UnaryOp::Not,
            operand,
            ..
        } => Ok(JoinPredicate::Not {
            inner: Box::new(lower_expr_to_predicate(operand, next, agg_registry)?),
        }),
        Expr::IsNull {
            operand, negated, ..
        } => {
            let inner = lower_value_expr(operand, next, agg_registry)?;
            Ok(if *negated {
                JoinPredicate::IsNotNull { expr: inner }
            } else {
                JoinPredicate::IsNull { expr: inner }
            })
        }
        Expr::InList {
            target,
            values,
            negated,
            ..
        } => {
            let expr = lower_value_expr(target, next, agg_registry)?;
            let mut wire_vals = Vec::with_capacity(values.len());
            for v in values {
                let Expr::Literal { value, .. } = v else {
                    return Err(RedDBError::InvalidOperation(
                        "distributed join IN list requires literal values".into(),
                    ));
                };
                wire_vals.push(WireJoinValue::from_value(value));
            }
            Ok(JoinPredicate::InList {
                expr,
                values: wire_vals,
                negated: *negated,
            })
        }
        Expr::Between {
            target,
            low,
            high,
            negated,
            ..
        } => {
            let expr = lower_value_expr(target, next, agg_registry)?;
            let (Expr::Literal { value: low_v, .. }, Expr::Literal { value: high_v, .. }) =
                (low.as_ref(), high.as_ref())
            else {
                return Err(RedDBError::InvalidOperation(
                    "distributed join BETWEEN requires literal bounds".into(),
                ));
            };
            Ok(JoinPredicate::Between {
                expr,
                low: WireJoinValue::from_value(low_v),
                high: WireJoinValue::from_value(high_v),
                negated: *negated,
            })
        }
        Expr::Column { field, .. } => Ok(JoinPredicate::Compare {
            lhs: JoinValueExpr::Column {
                field: field_ref_to_join_field(field)?,
            },
            op: CompareOp::Eq,
            rhs: JoinValueExpr::Literal {
                value: WireJoinValue::Bool(true),
            },
        }),
        Expr::Literal {
            value: Value::Boolean(flag),
            ..
        } => Ok(JoinPredicate::Compare {
            lhs: JoinValueExpr::Literal {
                value: WireJoinValue::Bool(*flag),
            },
            op: CompareOp::Eq,
            rhs: JoinValueExpr::Literal {
                value: WireJoinValue::Bool(true),
            },
        }),
        other => Err(RedDBError::InvalidOperation(format!(
            "unsupported expression in distributed join predicate: {other:?}"
        ))),
    }
}

fn lower_value_expr(
    expr: &Expr,
    depth: usize,
    mut agg_registry: Option<&mut Vec<JoinAggItem>>,
) -> RedDBResult<JoinValueExpr> {
    if depth > MAX_PREDICATE_DEPTH {
        return Err(RedDBError::InvalidOperation(format!(
            "join value expression exceeds maximum depth {MAX_PREDICATE_DEPTH}"
        )));
    }
    let next = depth.saturating_add(1);
    match expr {
        Expr::Literal { value, .. } => Ok(JoinValueExpr::Literal {
            value: WireJoinValue::from_value(value),
        }),
        Expr::Column { field, .. } => Ok(JoinValueExpr::Column {
            field: field_ref_to_join_field(field)?,
        }),
        Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand,
            ..
        } => Ok(JoinValueExpr::Neg {
            operand: Box::new(lower_value_expr(operand, next, agg_registry)?),
        }),
        Expr::BinaryOp { op, lhs, rhs, .. } => {
            let arith = match op {
                BinOp::Add => JoinArithOp::Add,
                BinOp::Sub => JoinArithOp::Sub,
                BinOp::Mul => JoinArithOp::Mul,
                BinOp::Div => JoinArithOp::Div,
                BinOp::Mod => JoinArithOp::Mod,
                _ => {
                    return Err(RedDBError::InvalidOperation(format!(
                        "unsupported operator {op:?} in distributed join scalar expression"
                    )));
                }
            };
            Ok(JoinValueExpr::BinaryArith {
                op: arith,
                lhs: Box::new(lower_value_expr(lhs, next, agg_registry.as_deref_mut())?),
                rhs: Box::new(lower_value_expr(rhs, next, agg_registry)?),
            })
        }
        Expr::FunctionCall { name, args, .. } => {
            if let Some(reg) = agg_registry {
                let item = parse_agg_from_fn_call(name, args, None)?;
                let index = register_agg_item(reg, item);
                return Ok(JoinValueExpr::AggSlot { index });
            }
            Err(RedDBError::InvalidOperation(format!(
                "unsupported scalar function '{name}' in distributed join expression"
            )))
        }
        other => Err(RedDBError::InvalidOperation(format!(
            "unsupported scalar expression in distributed join: {other:?}"
        ))),
    }
}

fn is_supported_agg_name(name: &str) -> bool {
    let base = name.split_once(':').map_or(name, |(b, _)| b);
    matches!(
        base.to_ascii_uppercase().as_str(),
        "COUNT" | "SUM" | "AVG" | "MIN" | "MAX"
    )
}

fn parse_agg_from_fn_call(
    name: &str,
    args: &[Expr],
    alias: Option<&str>,
) -> RedDBResult<JoinAggItem> {
    let upper = name.to_ascii_uppercase();
    let label = alias.map(ToOwned::to_owned).unwrap_or_else(|| {
        if upper == "COUNT" && is_star_args(args) {
            "COUNT(*)".to_owned()
        } else {
            let rendered = args
                .iter()
                .map(render_expr_label)
                .collect::<Vec<_>>()
                .join(", ");
            format!("{upper}({rendered})")
        }
    });
    match upper.as_str() {
        "COUNT" if is_star_args(args) => Ok(JoinAggItem {
            func: JoinAggFunc::CountStar,
            input: None,
            output_name: label,
        }),
        "COUNT" => {
            let [arg] = args else {
                return Err(RedDBError::Query("COUNT expects a single argument".into()));
            };
            Ok(JoinAggItem {
                func: JoinAggFunc::CountCol,
                input: Some(lower_value_expr(arg, 1, None)?),
                output_name: label,
            })
        }
        "SUM" | "AVG" | "MIN" | "MAX" => {
            let [arg] = args else {
                return Err(RedDBError::Query(format!(
                    "{upper} expects a single argument"
                )));
            };
            let func = match upper.as_str() {
                "SUM" => JoinAggFunc::Sum,
                "AVG" => JoinAggFunc::Avg,
                "MIN" => JoinAggFunc::Min,
                "MAX" => JoinAggFunc::Max,
                _ => unreachable!("invariant: matched aggregate function above"),
            };
            Ok(JoinAggItem {
                func,
                input: Some(lower_value_expr(arg, 1, None)?),
                output_name: label,
            })
        }
        _ => Err(RedDBError::InvalidOperation(format!(
            "unsupported aggregate function '{name}' in distributed join"
        ))),
    }
}

fn is_star_args(args: &[Expr]) -> bool {
    args.is_empty()
        || matches!(
            args,
            [Expr::Column {
                field: FieldRef::TableColumn { column, .. },
                ..
            }] if column == "*"
        )
}

fn parse_agg_from_projection(proj: &Projection) -> RedDBResult<Option<JoinAggItem>> {
    let Projection::Function(raw_name, args) = proj else {
        return Ok(None);
    };
    let (base, alias) = raw_name
        .split_once(':')
        .map_or((raw_name.as_str(), None), |(b, a)| (b, Some(a)));
    if !is_supported_agg_name(base) {
        return Ok(None);
    }
    let upper = base.to_ascii_uppercase();
    let label = alias
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| projection_name(proj));
    match (upper.as_str(), args.as_slice()) {
        ("COUNT", []) | ("COUNT", [Projection::All]) => Ok(Some(JoinAggItem {
            func: JoinAggFunc::CountStar,
            input: None,
            output_name: label,
        })),
        ("COUNT" | "SUM" | "AVG" | "MIN" | "MAX", [arg]) => {
            let (expr, _) = projection_to_expr(arg).ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "unsupported argument in distributed join aggregate {upper}"
                ))
            })?;
            let func = match upper.as_str() {
                "COUNT" => JoinAggFunc::CountCol,
                "SUM" => JoinAggFunc::Sum,
                "AVG" => JoinAggFunc::Avg,
                "MIN" => JoinAggFunc::Min,
                "MAX" => JoinAggFunc::Max,
                _ => unreachable!("invariant: matched aggregate function above"),
            };
            Ok(Some(JoinAggItem {
                func,
                input: Some(lower_value_expr(&expr, 1, None)?),
                output_name: label,
            }))
        }
        _ => Err(RedDBError::InvalidOperation(format!(
            "unsupported distributed join aggregate signature for '{base}'"
        ))),
    }
}

fn register_agg_item(registry: &mut Vec<JoinAggItem>, item: JoinAggItem) -> usize {
    if let Some(pos) = registry
        .iter()
        .position(|existing| existing.func == item.func && existing.input == item.input)
    {
        return pos;
    }
    let idx = registry.len();
    registry.push(item);
    idx
}

fn plan_projections_and_agg(
    query: &JoinQuery,
) -> RedDBResult<(Option<Vec<JoinProjectionCol>>, Option<JoinAggPlan>)> {
    let has_agg =
        !query.group_by.is_empty() || query.having.is_some() || query_contains_aggregates(query);
    if has_agg {
        let agg = build_join_agg_plan(query)?;
        return Ok((None, Some(agg)));
    }
    let projections = build_plain_projections(query)?;
    Ok((projections, None))
}

fn query_contains_aggregates(query: &JoinQuery) -> bool {
    if !query.return_items.is_empty() {
        return query.return_items.iter().any(|item| match item {
            SelectItem::Expr {
                expr: Expr::FunctionCall { name, .. },
                ..
            } => is_supported_agg_name(name),
            _ => false,
        });
    }
    query.return_.iter().any(|proj| match proj {
        Projection::Function(name, _) => is_supported_agg_name(name),
        _ => false,
    })
}

fn build_plain_projections(query: &JoinQuery) -> RedDBResult<Option<Vec<JoinProjectionCol>>> {
    if !query.return_items.is_empty() {
        if query
            .return_items
            .iter()
            .any(|item| matches!(item, SelectItem::Wildcard))
        {
            return Ok(None);
        }
        let mut cols = Vec::with_capacity(query.return_items.len());
        for item in &query.return_items {
            if let SelectItem::Expr { expr, alias } = item {
                if matches!(
                    expr,
                    Expr::Column {
                        field: FieldRef::TableColumn { column, .. },
                        ..
                    } if column == "*"
                ) {
                    return Ok(None);
                }
                let lowered = lower_value_expr(expr, 1, None)?;
                let output_name = alias.clone().unwrap_or_else(|| render_expr_label(expr));
                cols.push(JoinProjectionCol {
                    expr: lowered,
                    output_name,
                });
            }
        }
        return Ok(Some(cols));
    }

    let effective = effective_join_projections(query);
    if effective.is_empty() || effective.iter().any(|p| matches!(p, Projection::All)) {
        return Ok(None);
    }
    let mut cols = Vec::with_capacity(effective.len());
    for proj in &effective {
        let output_name = projection_name(proj);
        let lowered = match proj {
            Projection::Column(c) => JoinValueExpr::Column {
                field: JoinFieldRef::unqualified(c),
            },
            Projection::Alias(c, _) => JoinValueExpr::Column {
                field: JoinFieldRef::unqualified(c),
            },
            Projection::Field(f, _) => JoinValueExpr::Column {
                field: field_ref_to_join_field(f)?,
            },
            other => {
                let (expr, _) = projection_to_expr(other).ok_or_else(|| {
                    RedDBError::InvalidOperation(format!(
                        "unsupported projection in distributed join: {other:?}"
                    ))
                })?;
                lower_value_expr(&expr, 1, None)?
            }
        };
        cols.push(JoinProjectionCol {
            expr: lowered,
            output_name,
        });
    }
    Ok(Some(cols))
}

fn build_join_agg_plan(query: &JoinQuery) -> RedDBResult<JoinAggPlan> {
    let mut group_by = Vec::with_capacity(query.group_by.len());
    for field in &query.group_by {
        group_by.push(field_ref_to_join_field(field)?);
    }
    let mut aggregates: Vec<JoinAggItem> = Vec::new();
    let mut outputs: Vec<JoinAggOutputCol> = Vec::new();

    if !query.return_items.is_empty() {
        for item in &query.return_items {
            match item {
                SelectItem::Wildcard => {
                    return Err(RedDBError::Query(
                        "SELECT * cannot be combined with GROUP BY or aggregates in distributed join"
                            .into(),
                    ));
                }
                SelectItem::Expr { expr, alias } => match expr {
                    Expr::FunctionCall { name, args, .. } if is_supported_agg_name(name) => {
                        let agg_item = parse_agg_from_fn_call(name, args, alias.as_deref())?;
                        let output_name = agg_item.output_name.clone();
                        let agg_index = register_agg_item(&mut aggregates, agg_item);
                        outputs.push(JoinAggOutputCol::Aggregate {
                            agg_index,
                            output_name,
                        });
                    }
                    Expr::Column { field, .. } => {
                        let jf = field_ref_to_join_field(field)?;
                        let group_index = find_group_key_index(&group_by, &jf)?;
                        let output_name = alias.clone().unwrap_or_else(|| field_ref_name(field));
                        outputs.push(JoinAggOutputCol::GroupKey {
                            group_index,
                            output_name,
                        });
                    }
                    other => {
                        return Err(RedDBError::InvalidOperation(format!(
                            "unsupported grouped SELECT expression in distributed join: {other:?}"
                        )));
                    }
                },
            }
        }
    } else {
        let effective = effective_join_projections(query);
        for proj in &effective {
            if let Some(agg_item) = parse_agg_from_projection(proj)? {
                let output_name = agg_item.output_name.clone();
                let agg_index = register_agg_item(&mut aggregates, agg_item);
                outputs.push(JoinAggOutputCol::Aggregate {
                    agg_index,
                    output_name,
                });
            } else {
                let (jf, output_name) = match proj {
                    Projection::Field(f, alias) => (
                        field_ref_to_join_field(f)?,
                        alias.clone().unwrap_or_else(|| field_ref_name(f)),
                    ),
                    Projection::Column(c) => (JoinFieldRef::unqualified(c), c.clone()),
                    Projection::Alias(c, a) => (JoinFieldRef::unqualified(c), a.clone()),
                    other => {
                        return Err(RedDBError::InvalidOperation(format!(
                            "unsupported grouped projection in distributed join: {other:?}"
                        )));
                    }
                };
                let group_index = find_group_key_index(&group_by, &jf)?;
                outputs.push(JoinAggOutputCol::GroupKey {
                    group_index,
                    output_name,
                });
            }
        }
    }

    let having = match &query.having {
        Some(having_expr) => {
            let pred = lower_expr_to_predicate(having_expr, 1, Some(&mut aggregates))?;
            validate_having_group_columns(&pred, &group_by)?;
            Some(pred)
        }
        None => None,
    };

    Ok(JoinAggPlan {
        group_by,
        aggregates,
        outputs,
        having,
    })
}

fn find_group_key_index(group_by: &[JoinFieldRef], target: &JoinFieldRef) -> RedDBResult<usize> {
    if let Some(idx) = group_by.iter().position(|g| g == target) {
        return Ok(idx);
    }
    if let Some(idx) = group_by
        .iter()
        .position(|g| g.column == target.column && (g.table.is_empty() || target.table.is_empty()))
    {
        return Ok(idx);
    }
    Err(RedDBError::Query(format!(
        "column '{}' must appear in GROUP BY or be used in an aggregate function",
        target.display_name()
    )))
}

fn validate_having_group_columns(
    pred: &JoinPredicate,
    group_by: &[JoinFieldRef],
) -> RedDBResult<()> {
    let mut missing: Option<JoinFieldRef> = None;
    visit_predicate_fields(pred, &mut |field| {
        if missing.is_none() && find_group_key_index(group_by, field).is_err() {
            missing = Some(field.clone());
        }
    });
    if let Some(field) = missing {
        return Err(RedDBError::Query(format!(
            "HAVING column '{}' must appear in GROUP BY",
            field.display_name()
        )));
    }
    Ok(())
}

fn plan_top_n(
    query: &JoinQuery,
    projections: Option<&[JoinProjectionCol]>,
    mut agg: Option<&mut JoinAggPlan>,
) -> RedDBResult<Option<JoinTopNPlan>> {
    if query.order_by.is_empty() && query.limit.is_none() && query.offset.is_none() {
        return Ok(None);
    }
    let mut order_items = Vec::with_capacity(query.order_by.len());
    for clause in &query.order_by {
        let expr = if let Some(agg_plan) = agg.as_deref_mut() {
            resolve_grouped_order_expr(clause, agg_plan)?
        } else {
            resolve_plain_order_expr(clause, projections)?
        };
        order_items.push(JoinOrderItem {
            expr,
            ascending: clause.ascending,
            nulls_first: clause.nulls_first,
        });
    }
    Ok(Some(JoinTopNPlan {
        order_by: order_items,
        offset: query.offset.unwrap_or(0),
        limit: query.limit,
    }))
}

fn resolve_plain_order_expr(
    clause: &OrderByClause,
    projections: Option<&[JoinProjectionCol]>,
) -> RedDBResult<JoinValueExpr> {
    if let Some(expr) = &clause.expr {
        if let Expr::Literal {
            value: Value::Integer(pos),
            ..
        } = expr
        {
            return resolve_ordinal_projection(*pos, projections);
        }
        if let Expr::Column { field, .. } = expr {
            let jf = field_ref_to_join_field(field)?;
            if jf.table.is_empty() {
                if let Some(proj) =
                    projections.and_then(|cols| cols.iter().find(|c| c.output_name == jf.column))
                {
                    return Ok(proj.expr.clone());
                }
            }
        }
        return lower_value_expr(expr, 1, None);
    }
    let jf = field_ref_to_join_field(&clause.field)?;
    if jf.table.is_empty() {
        if let Some(proj) =
            projections.and_then(|cols| cols.iter().find(|c| c.output_name == jf.column))
        {
            return Ok(proj.expr.clone());
        }
    }
    Ok(JoinValueExpr::Column { field: jf })
}

fn resolve_ordinal_projection(
    pos: i64,
    projections: Option<&[JoinProjectionCol]>,
) -> RedDBResult<JoinValueExpr> {
    let cols = projections.ok_or_else(|| {
        RedDBError::Query(format!(
            "ORDER BY ordinal {pos} requires explicit SELECT projection list"
        ))
    })?;
    let idx = usize::try_from(pos)
        .ok()
        .and_then(|p| p.checked_sub(1))
        .filter(|&i| i < cols.len())
        .ok_or_else(|| {
            RedDBError::Query(format!("ORDER BY position {pos} is out of SELECT range"))
        })?;
    Ok(cols[idx].expr.clone())
}

fn resolve_grouped_order_expr(
    clause: &OrderByClause,
    agg: &mut JoinAggPlan,
) -> RedDBResult<JoinValueExpr> {
    if let Some(expr) = &clause.expr {
        if let Expr::Literal {
            value: Value::Integer(pos),
            ..
        } = expr
        {
            let idx = usize::try_from(*pos)
                .ok()
                .and_then(|p| p.checked_sub(1))
                .filter(|&i| i < agg.outputs.len())
                .ok_or_else(|| {
                    RedDBError::Query(format!("ORDER BY position {pos} is out of SELECT range"))
                })?;
            return Ok(agg_output_to_value_expr(&agg.outputs[idx], &agg.group_by));
        }
        if let Expr::Column { field, .. } = expr {
            let jf = field_ref_to_join_field(field)?;
            return resolve_grouped_order_field(&jf, agg);
        }
        return lower_value_expr(expr, 1, Some(&mut agg.aggregates));
    }
    let jf = field_ref_to_join_field(&clause.field)?;
    resolve_grouped_order_field(&jf, agg)
}

fn resolve_grouped_order_field(jf: &JoinFieldRef, agg: &JoinAggPlan) -> RedDBResult<JoinValueExpr> {
    if jf.table.is_empty() {
        if let Some(out) = agg.outputs.iter().find(|o| match o {
            JoinAggOutputCol::GroupKey { output_name, .. }
            | JoinAggOutputCol::Aggregate { output_name, .. } => output_name == &jf.column,
        }) {
            return Ok(agg_output_to_value_expr(out, &agg.group_by));
        }
    }
    let group_idx = find_group_key_index(&agg.group_by, jf)?;
    Ok(JoinValueExpr::Column {
        field: agg.group_by[group_idx].clone(),
    })
}

fn agg_output_to_value_expr(output: &JoinAggOutputCol, group_by: &[JoinFieldRef]) -> JoinValueExpr {
    match output {
        JoinAggOutputCol::GroupKey { group_index, .. } => JoinValueExpr::Column {
            field: group_by[*group_index].clone(),
        },
        JoinAggOutputCol::Aggregate { agg_index, .. } => {
            JoinValueExpr::AggSlot { index: *agg_index }
        }
    }
}

fn compute_pruned_columns(
    ctx: &SideContext<'_>,
    equi_keys: &[JoinKeyPair],
    using_columns: &[String],
    left_filter: Option<&JoinPredicate>,
    right_filter: Option<&JoinPredicate>,
    residual_filter: Option<&JoinPredicate>,
    projections: Option<&[JoinProjectionCol]>,
    agg: Option<&JoinAggPlan>,
    top_n: Option<&JoinTopNPlan>,
) -> (Option<Vec<String>>, Option<Vec<String>>) {
    if projections.is_none() && agg.is_none() {
        return (None, None);
    }
    let mut left_cols = BTreeSet::new();
    let mut right_cols = BTreeSet::new();
    let mut ambiguous = false;

    for pair in equi_keys {
        left_cols.insert(pair.left_column.clone());
        right_cols.insert(pair.right_column.clone());
    }
    for col in using_columns {
        left_cols.insert(col.clone());
        right_cols.insert(col.clone());
    }
    if let Some(lf) = left_filter {
        visit_predicate_fields(lf, &mut |f| {
            left_cols.insert(f.column.clone());
        });
    }
    if let Some(rf) = right_filter {
        visit_predicate_fields(rf, &mut |f| {
            right_cols.insert(f.column.clone());
        });
    }

    let mut record_qualified = |f: &JoinFieldRef| {
        if f.table.is_empty() && using_columns.contains(&f.column) {
            left_cols.insert(f.column.clone());
            right_cols.insert(f.column.clone());
            return;
        }
        match ctx.resolve_table_qualifier(&f.table) {
            Some(JoinSide::LeftInput) => {
                left_cols.insert(f.column.clone());
            }
            Some(JoinSide::RightInput) => {
                right_cols.insert(f.column.clone());
            }
            None => ambiguous = true,
        }
    };

    if let Some(res) = residual_filter {
        visit_predicate_fields(res, &mut record_qualified);
    }
    if let Some(projs) = projections {
        for p in projs {
            visit_value_expr_fields(&p.expr, &mut record_qualified);
        }
    }
    if let Some(agg_plan) = agg {
        for g in &agg_plan.group_by {
            record_qualified(g);
        }
        for item in &agg_plan.aggregates {
            if let Some(input) = &item.input {
                visit_value_expr_fields(input, &mut record_qualified);
            }
        }
        if let Some(having) = &agg_plan.having {
            visit_predicate_fields(having, &mut record_qualified);
        }
    }
    if let Some(tn) = top_n {
        for order in &tn.order_by {
            visit_value_expr_fields(&order.expr, &mut record_qualified);
        }
    }

    if ambiguous {
        return (None, None);
    }
    (
        Some(left_cols.into_iter().collect()),
        Some(right_cols.into_iter().collect()),
    )
}

fn choose_join_strategy(
    left_table: &str,
    right_table: &str,
    join_type: JoinType,
    equi_keys: &[JoinKeyPair],
    left_ranges: &[JoinRangeTarget],
    right_ranges: &[JoinRangeTarget],
    config: DistributedJoinConfig,
) -> JoinStrategy {
    if join_type != JoinType::Cross {
        if let Some(colocated) = try_plan_colocated(
            left_table,
            right_table,
            equi_keys,
            left_ranges,
            right_ranges,
        ) {
            return colocated;
        }
    }
    if let Some(broadcast) = try_plan_broadcast(join_type, left_ranges, right_ranges, config) {
        return broadcast;
    }
    JoinStrategy::HashShuffle {
        num_partitions: config.default_shuffle_partitions,
    }
}

fn try_plan_colocated(
    left_table: &str,
    right_table: &str,
    equi_keys: &[JoinKeyPair],
    left_ranges: &[JoinRangeTarget],
    right_ranges: &[JoinRangeTarget],
) -> Option<JoinStrategy> {
    if left_ranges.is_empty() || left_ranges.len() != right_ranges.len() {
        return None;
    }
    let (left_shard_col, left_mode) = uniform_shard_metadata(left_ranges)?;
    let (right_shard_col, right_mode) = uniform_shard_metadata(right_ranges)?;
    if left_mode != right_mode {
        return None;
    }
    let matching_key = equi_keys
        .iter()
        .find(|k| k.left_column == left_shard_col && k.right_column == right_shard_col)?;

    let left_sorted = sort_and_verify_full_keyspace_tiling(left_ranges, left_mode)?;
    let right_sorted = sort_and_verify_full_keyspace_tiling(right_ranges, right_mode)?;

    let mut pairs = Vec::with_capacity(left_sorted.len());
    for (l, r) in left_sorted.into_iter().zip(right_sorted.into_iter()) {
        if l.owner_id != r.owner_id
            || l.owner_id.trim().is_empty()
            || l.ownership_epoch == 0
            || r.ownership_epoch == 0
            || l.lower_bound != r.lower_bound
            || l.upper_bound != r.upper_bound
            || l.slot_start != r.slot_start
            || l.slot_end != r.slot_end
            || l.logical_partition_id != r.logical_partition_id
        {
            return None;
        }
        pairs.push(ColocatedRangePair {
            left_range_id: l.range_id,
            right_range_id: r.range_id,
            owner_id: l.owner_id.clone(),
            owner_grpc_addr: l.owner_grpc_addr.clone(),
            left_ownership_epoch: l.ownership_epoch,
            right_ownership_epoch: r.ownership_epoch,
            slot_start: l.slot_start,
            slot_end: l.slot_end,
            lower_bound: l.lower_bound.clone(),
            upper_bound: l.upper_bound.clone(),
        });
    }

    Some(JoinStrategy::Colocated {
        left_table: left_table.to_owned(),
        right_table: right_table.to_owned(),
        join_key_left: matching_key.left_column.clone(),
        join_key_right: matching_key.right_column.clone(),
        pairs,
    })
}

fn uniform_shard_metadata(ranges: &[JoinRangeTarget]) -> Option<(&str, ShardKeyMode)> {
    let first = ranges.first()?;
    let shard_col = first.shard_column.as_deref()?.trim();
    if shard_col.is_empty() {
        return None;
    }
    let mode = first.shard_key_mode;
    for r in &ranges[1..] {
        if r.shard_column.as_deref().map(str::trim) != Some(shard_col) || r.shard_key_mode != mode {
            return None;
        }
    }
    Some((shard_col, mode))
}

fn sort_and_verify_full_keyspace_tiling(
    ranges: &[JoinRangeTarget],
    mode: ShardKeyMode,
) -> Option<Vec<&JoinRangeTarget>> {
    if ranges.is_empty() {
        return None;
    }
    let mut sorted: Vec<&JoinRangeTarget> = ranges.iter().collect();
    sorted.sort_by(|a, b| {
        a.lower_bound
            .cmp(&b.lower_bound)
            .then_with(|| a.upper_bound.cmp(&b.upper_bound))
            .then_with(|| a.slot_start.cmp(&b.slot_start))
            .then_with(|| a.slot_end.cmp(&b.slot_end))
            .then_with(|| a.range_id.cmp(&b.range_id))
    });

    if sorted[0].lower_bound != RangeBound::Min {
        return None;
    }
    if sorted[sorted.len() - 1].upper_bound != RangeBound::Max {
        return None;
    }
    for r in &sorted {
        if r.lower_bound >= r.upper_bound {
            return None;
        }
    }
    for pair in sorted.windows(2) {
        if pair[0].upper_bound != pair[1].lower_bound {
            return None;
        }
    }

    if mode == ShardKeyMode::Hash {
        if sorted[0].slot_start != 0
            || sorted[sorted.len() - 1].slot_end != PRODUCTION_HASH_SLOT_COUNT
        {
            return None;
        }
        for r in &sorted {
            if r.slot_start >= r.slot_end || r.slot_end > PRODUCTION_HASH_SLOT_COUNT {
                return None;
            }
        }
        for pair in sorted.windows(2) {
            if pair[0].slot_end != pair[1].slot_start {
                return None;
            }
        }
    }
    Some(sorted)
}

fn try_plan_broadcast(
    join_type: JoinType,
    left_ranges: &[JoinRangeTarget],
    right_ranges: &[JoinRangeTarget],
    config: DistributedJoinConfig,
) -> Option<JoinStrategy> {
    let (left_allowed, right_allowed) = match join_type {
        JoinType::Inner | JoinType::Cross => (true, true),
        JoinType::LeftOuter => (false, true),
        JoinType::RightOuter => (true, false),
        JoinType::FullOuter => return None,
    };

    let left_cost = if left_allowed {
        broadcast_candidate_cost(join_type, left_ranges, config)
    } else {
        None
    };
    let right_cost = if right_allowed {
        broadcast_candidate_cost(join_type, right_ranges, config)
    } else {
        None
    };

    let build_side = match (left_cost, right_cost) {
        (Some(lc), Some(rc)) => {
            if lc < rc {
                JoinSide::LeftInput
            } else {
                JoinSide::RightInput
            }
        }
        (Some(_), None) => JoinSide::LeftInput,
        (None, Some(_)) => JoinSide::RightInput,
        (None, None) => return None,
    };

    Some(JoinStrategy::Broadcast {
        build_side,
        max_rows: config.max_broadcast_rows,
        max_bytes: config.max_broadcast_bytes,
    })
}

fn broadcast_candidate_cost(
    join_type: JoinType,
    ranges: &[JoinRangeTarget],
    config: DistributedJoinConfig,
) -> Option<(u64, usize)> {
    let max_rows_u64 = u64::try_from(config.max_broadcast_rows).unwrap_or(u64::MAX);
    let max_bytes_u64 = u64::try_from(config.max_broadcast_bytes).unwrap_or(u64::MAX);

    let est_rows = sum_optional_u64(ranges.iter().map(|r| r.estimated_rows));
    let est_bytes = sum_optional_u64(ranges.iter().map(|r| r.estimated_bytes));

    if est_rows.is_some_and(|rows| rows > max_rows_u64) && join_type != JoinType::Cross {
        return None;
    }
    if est_bytes.is_some_and(|bytes| bytes > max_bytes_u64) && join_type != JoinType::Cross {
        return None;
    }

    let eligible = join_type == JoinType::Cross
        || ranges.len() <= 1
        || est_rows.is_some_and(|rows| rows <= max_rows_u64);
    if !eligible {
        return None;
    }
    Some((est_rows.unwrap_or(u64::MAX), ranges.len()))
}

fn sum_optional_u64(iter: impl Iterator<Item = Option<u64>>) -> Option<u64> {
    let mut sum = 0u64;
    let mut saw_any = false;
    for item in iter {
        let v = item?;
        saw_any = true;
        sum = sum.saturating_add(v);
    }
    saw_any.then_some(sum)
}

/// Deterministically route a join-key tuple into a hash-shuffle partition in `0..num_partitions`
/// using `blake3` over canonical value key encoding.
///
/// Returns `None` if any join-key element is `Value::Null` (or NaN), signaling the caller to
/// either drop the row (`Inner`) or route it to partition `0` for outer-join preservation.
pub fn shuffle_partition_for_keys(keys: &[Value], num_partitions: usize) -> Option<usize> {
    assert!(
        (1..=MAX_SHUFFLE_PARTITIONS).contains(&num_partitions),
        "invariant: num_partitions must be in 1..=MAX_SHUFFLE_PARTITIONS"
    );
    let mut encoded = Vec::with_capacity(keys.len().saturating_mul(24));
    if !encode_non_null_join_key_tuple(keys, &mut encoded) {
        return None;
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(SHUFFLE_HASH_DOMAIN);
    hasher.update(&encoded);
    let digest = hasher.finalize();
    let hash_bytes = digest.as_bytes();
    let word = u64::from_le_bytes([
        hash_bytes[0],
        hash_bytes[1],
        hash_bytes[2],
        hash_bytes[3],
        hash_bytes[4],
        hash_bytes[5],
        hash_bytes[6],
        hash_bytes[7],
    ]);
    let parts_u64 = u64::try_from(num_partitions).expect("invariant: num_partitions fits in u64");
    let partition =
        usize::try_from(word % parts_u64).expect("invariant: partition remainder fits in usize");
    assert!(
        partition < num_partitions,
        "invariant: shuffle partition must be < num_partitions"
    );
    Some(partition)
}

fn encode_non_null_join_key_tuple(keys: &[Value], out: &mut Vec<u8>) -> bool {
    out.clear();
    for value in keys {
        if value.is_null() || matches!(value, Value::Float(f) if f.is_nan()) {
            return false;
        }
        canonical_value_key_bytes(value, out);
    }
    true
}

fn encode_group_key_tuple(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len().saturating_mul(20));
    for value in values {
        canonical_value_key_bytes(value, &mut out);
    }
    out
}

fn canonical_value_key_bytes(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.push(0x00),
        Value::Boolean(flag) => {
            out.push(0x01);
            out.push(u8::from(*flag));
        }
        Value::Integer(num) | Value::BigInt(num) => {
            out.push(0x10);
            out.extend_from_slice(&i128::from(*num).to_be_bytes());
        }
        Value::UnsignedInteger(num) => {
            out.push(0x10);
            out.extend_from_slice(&i128::from(*num).to_be_bytes());
        }
        Value::Float(num) if num.is_finite() => {
            let norm = if *num == 0.0 { 0.0 } else { *num };
            if norm.fract() == 0.0 {
                if let Some(int_val) = f64_to_i64(norm) {
                    if (int_val as f64) == norm {
                        out.push(0x10);
                        out.extend_from_slice(&i128::from(int_val).to_be_bytes());
                        return;
                    }
                }
            }
            out.push(0x11);
            out.extend_from_slice(&norm.to_bits().to_be_bytes());
        }
        Value::Text(text) => {
            out.push(0x20);
            push_len_prefixed_bytes(out, text.as_bytes());
        }
        other => {
            if let Some(ck) = value_to_canonical_key(other) {
                encode_canonical_key_payload(&ck, out);
            } else {
                out.push(0xFE);
                let raw = other.to_bytes();
                push_len_prefixed_bytes(out, &raw);
            }
        }
    }
}

fn encode_canonical_key_payload(key: &CanonicalKey, out: &mut Vec<u8>) {
    out.push(0x30);
    let family_name = format!("{:?}", key.family());
    push_len_prefixed_bytes(out, family_name.as_bytes());
    match key {
        CanonicalKey::Null => out.push(0x00),
        CanonicalKey::Boolean(flag) => out.push(u8::from(*flag)),
        CanonicalKey::Signed(_, v) => out.extend_from_slice(&v.to_be_bytes()),
        CanonicalKey::Unsigned(_, v) => out.extend_from_slice(&v.to_be_bytes()),
        CanonicalKey::Float(bits) => out.extend_from_slice(&bits.to_be_bytes()),
        CanonicalKey::Text(_, s) => push_len_prefixed_bytes(out, s.as_bytes()),
        CanonicalKey::Bytes(_, bytes) => push_len_prefixed_bytes(out, bytes),
        CanonicalKey::PairTextU64(_, pair) => {
            push_len_prefixed_bytes(out, pair.0.as_bytes());
            out.extend_from_slice(&pair.1.to_be_bytes());
        }
        CanonicalKey::PairTextText(_, pair) => {
            push_len_prefixed_bytes(out, pair.0.as_bytes());
            push_len_prefixed_bytes(out, pair.1.as_bytes());
        }
        CanonicalKey::PairU32U8(_, a, b) => {
            out.extend_from_slice(&a.to_be_bytes());
            out.push(*b);
        }
        CanonicalKey::PairU32U32(_, a, b) => {
            out.extend_from_slice(&a.to_be_bytes());
            out.extend_from_slice(&b.to_be_bytes());
        }
        CanonicalKey::PairI32I32(_, a, b) => {
            out.extend_from_slice(&a.to_be_bytes());
            out.extend_from_slice(&b.to_be_bytes());
        }
    }
}

fn push_len_prefixed_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

trait EvalRowView {
    fn resolve_field(&self, field: &JoinFieldRef) -> RedDBResult<Value>;

    fn resolve_agg_slot(&self, index: usize) -> RedDBResult<Value> {
        Err(RedDBError::InvalidOperation(format!(
            "aggregate slot {index} is not available in this evaluation context"
        )))
    }
}

struct SingleTableRow<'a> {
    columns: &'a [String],
    values: &'a [Value],
}

impl EvalRowView for SingleTableRow<'_> {
    fn resolve_field(&self, field: &JoinFieldRef) -> RedDBResult<Value> {
        if let Some(idx) = self.columns.iter().position(|c| c == &field.column) {
            return Ok(self.values.get(idx).cloned().unwrap_or(Value::Null));
        }
        Ok(Value::Null)
    }
}

struct JoinedRow<'a> {
    left_table: &'a str,
    left_alias: &'a str,
    left_cols: &'a [String],
    left_vals: Option<&'a [Value]>,
    right_table: &'a str,
    right_alias: &'a str,
    right_cols: &'a [String],
    right_vals: Option<&'a [Value]>,
    using_columns: &'a [String],
}

impl EvalRowView for JoinedRow<'_> {
    fn resolve_field(&self, field: &JoinFieldRef) -> RedDBResult<Value> {
        let ctx = SideContext {
            left_table: self.left_table,
            left_alias: self.left_alias,
            right_table: self.right_table,
            right_alias: self.right_alias,
        };
        if !field.table.is_empty() {
            return match ctx.resolve_table_qualifier(&field.table) {
                Some(JoinSide::LeftInput) => Ok(lookup_side_column(
                    self.left_cols,
                    self.left_vals,
                    &field.column,
                )),
                Some(JoinSide::RightInput) => Ok(lookup_side_column(
                    self.right_cols,
                    self.right_vals,
                    &field.column,
                )),
                None => Err(RedDBError::Query(format!(
                    "unknown table qualifier '{}' in column '{}'",
                    field.table,
                    field.display_name()
                ))),
            };
        }
        let in_left = self.left_cols.iter().position(|c| c == &field.column);
        let in_right = self.right_cols.iter().position(|c| c == &field.column);
        match (in_left, in_right) {
            (Some(li), None) => Ok(self
                .left_vals
                .and_then(|v| v.get(li))
                .cloned()
                .unwrap_or(Value::Null)),
            (None, Some(ri)) => Ok(self
                .right_vals
                .and_then(|v| v.get(ri))
                .cloned()
                .unwrap_or(Value::Null)),
            (Some(li), Some(ri)) => {
                if self.using_columns.contains(&field.column) {
                    let lv = self
                        .left_vals
                        .and_then(|v| v.get(li))
                        .cloned()
                        .unwrap_or(Value::Null);
                    if !lv.is_null() {
                        return Ok(lv);
                    }
                    return Ok(self
                        .right_vals
                        .and_then(|v| v.get(ri))
                        .cloned()
                        .unwrap_or(Value::Null));
                }
                Err(RedDBError::Query(format!(
                    "ambiguous unqualified column '{}'",
                    field.column
                )))
            }
            (None, None) => Ok(Value::Null),
        }
    }
}

fn lookup_side_column(cols: &[String], vals: Option<&[Value]>, column: &str) -> Value {
    let Some(row) = vals else {
        return Value::Null;
    };
    let Some(idx) = cols.iter().position(|c| c == column) else {
        return Value::Null;
    };
    row.get(idx).cloned().unwrap_or(Value::Null)
}

struct GroupAggRow<'a> {
    group_by: &'a [JoinFieldRef],
    group_values: &'a [Value],
    agg_values: &'a [Value],
}

impl EvalRowView for GroupAggRow<'_> {
    fn resolve_field(&self, field: &JoinFieldRef) -> RedDBResult<Value> {
        let idx = find_group_key_index(self.group_by, field)?;
        Ok(self.group_values.get(idx).cloned().unwrap_or(Value::Null))
    }

    fn resolve_agg_slot(&self, index: usize) -> RedDBResult<Value> {
        self.agg_values.get(index).cloned().ok_or_else(|| {
            RedDBError::InvalidOperation(format!("aggregate slot index {index} out of bounds"))
        })
    }
}

fn eval_value_expr(expr: &JoinValueExpr, row: &dyn EvalRowView) -> RedDBResult<Value> {
    match expr {
        JoinValueExpr::Literal { value } => value.to_value(),
        JoinValueExpr::Column { field } => row.resolve_field(field),
        JoinValueExpr::AggSlot { index } => row.resolve_agg_slot(*index),
        JoinValueExpr::Neg { operand } => {
            let val = eval_value_expr(operand, row)?;
            eval_unary_neg(&val)
        }
        JoinValueExpr::BinaryArith { op, lhs, rhs } => {
            let lv = eval_value_expr(lhs, row)?;
            let rv = eval_value_expr(rhs, row)?;
            eval_binary_arith(*op, &lv, &rv)
        }
    }
}

fn eval_unary_neg(value: &Value) -> RedDBResult<Value> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Integer(v) | Value::BigInt(v) => v
            .checked_neg()
            .map(Value::Integer)
            .ok_or_else(|| RedDBError::Query("integer negation overflow".into())),
        Value::Float(v) => Ok(Value::Float(-*v)),
        other => Err(RedDBError::Query(format!(
            "cannot negate value of type {:?}",
            other.data_type()
        ))),
    }
}

fn eval_binary_arith(op: JoinArithOp, lhs: &Value, rhs: &Value) -> RedDBResult<Value> {
    if lhs.is_null() || rhs.is_null() {
        return Ok(Value::Null);
    }
    if let (Some(li), Some(ri)) = (as_exact_i64(lhs), as_exact_i64(rhs)) {
        if op != JoinArithOp::Div {
            let res = match op {
                JoinArithOp::Add => li.checked_add(ri),
                JoinArithOp::Sub => li.checked_sub(ri),
                JoinArithOp::Mul => li.checked_mul(ri),
                JoinArithOp::Mod => {
                    if ri == 0 {
                        return Err(RedDBError::Query("modulo by zero".into()));
                    }
                    li.checked_rem(ri)
                }
                JoinArithOp::Div => unreachable!("invariant: excluded Div above"),
            };
            if let Some(v) = res {
                return Ok(Value::Integer(v));
            }
        }
    }
    let lf = value_to_finite_f64(lhs, "arithmetic")?;
    let rf = value_to_finite_f64(rhs, "arithmetic")?;
    let out = match op {
        JoinArithOp::Add => lf + rf,
        JoinArithOp::Sub => lf - rf,
        JoinArithOp::Mul => lf * rf,
        JoinArithOp::Div => {
            if rf == 0.0 {
                return Err(RedDBError::Query("division by zero".into()));
            }
            lf / rf
        }
        JoinArithOp::Mod => {
            if rf == 0.0 {
                return Err(RedDBError::Query("modulo by zero".into()));
            }
            lf % rf
        }
    };
    if !out.is_finite() {
        return Err(RedDBError::Query(
            "arithmetic produced non-finite floating-point result".into(),
        ));
    }
    Ok(Value::Float(out))
}

fn as_exact_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(v) | Value::BigInt(v) => Some(*v),
        Value::UnsignedInteger(v) => i64::try_from(*v).ok(),
        _ => None,
    }
}

fn eval_predicate_truthy(pred: &JoinPredicate, row: &dyn EvalRowView) -> RedDBResult<bool> {
    Ok(eval_predicate_3vl(pred, row)? == Some(true))
}

fn eval_predicate_3vl(pred: &JoinPredicate, row: &dyn EvalRowView) -> RedDBResult<Option<bool>> {
    match pred {
        JoinPredicate::Compare { lhs, op, rhs } => {
            let lv = eval_value_expr(lhs, row)?;
            let rv = eval_value_expr(rhs, row)?;
            Ok(compare_values_sql(&lv, &rv).map(|ord| apply_compare_op(*op, ord)))
        }
        JoinPredicate::And { left, right } => {
            let lv = eval_predicate_3vl(left, row)?;
            if lv == Some(false) {
                return Ok(Some(false));
            }
            let rv = eval_predicate_3vl(right, row)?;
            match (lv, rv) {
                (Some(false), _) | (_, Some(false)) => Ok(Some(false)),
                (Some(true), Some(true)) => Ok(Some(true)),
                _ => Ok(None),
            }
        }
        JoinPredicate::Or { left, right } => {
            let lv = eval_predicate_3vl(left, row)?;
            if lv == Some(true) {
                return Ok(Some(true));
            }
            let rv = eval_predicate_3vl(right, row)?;
            match (lv, rv) {
                (Some(true), _) | (_, Some(true)) => Ok(Some(true)),
                (Some(false), Some(false)) => Ok(Some(false)),
                _ => Ok(None),
            }
        }
        JoinPredicate::Not { inner } => Ok(eval_predicate_3vl(inner, row)?.map(|flag| !flag)),
        JoinPredicate::IsNull { expr } => Ok(Some(eval_value_expr(expr, row)?.is_null())),
        JoinPredicate::IsNotNull { expr } => Ok(Some(!eval_value_expr(expr, row)?.is_null())),
        JoinPredicate::InList {
            expr,
            values,
            negated,
        } => {
            let target = eval_value_expr(expr, row)?;
            if target.is_null() {
                return Ok(None);
            }
            let mut saw_null = false;
            for item in values {
                let candidate = item.to_value()?;
                match compare_values_sql(&target, &candidate) {
                    Some(Ordering::Equal) => return Ok(Some(!*negated)),
                    Some(_) => {}
                    None => saw_null = true,
                }
            }
            if saw_null {
                Ok(None)
            } else {
                Ok(Some(*negated))
            }
        }
        JoinPredicate::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let target = eval_value_expr(expr, row)?;
            let low_v = low.to_value()?;
            let high_v = high.to_value()?;
            let ge_low = compare_values_sql(&target, &low_v).map(|o| o != Ordering::Less);
            let le_high = compare_values_sql(&target, &high_v).map(|o| o != Ordering::Greater);
            let inside = match (ge_low, le_high) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            };
            Ok(inside.map(|flag| if *negated { !flag } else { flag }))
        }
        JoinPredicate::Like { expr, pattern } => {
            let val = eval_value_expr(expr, row)?;
            if val.is_null() {
                return Ok(None);
            }
            let text = val.plain_text();
            Ok(Some(sql_like_match(&text, pattern)))
        }
        JoinPredicate::StartsWith { expr, prefix } => {
            let val = eval_value_expr(expr, row)?;
            if val.is_null() {
                return Ok(None);
            }
            Ok(Some(val.plain_text().starts_with(prefix.as_str())))
        }
        JoinPredicate::EndsWith { expr, suffix } => {
            let val = eval_value_expr(expr, row)?;
            if val.is_null() {
                return Ok(None);
            }
            Ok(Some(val.plain_text().ends_with(suffix.as_str())))
        }
        JoinPredicate::Contains { expr, substring } => {
            let val = eval_value_expr(expr, row)?;
            if val.is_null() {
                return Ok(None);
            }
            Ok(Some(val.plain_text().contains(substring.as_str())))
        }
    }
}

fn apply_compare_op(op: CompareOp, ord: Ordering) -> bool {
    match op {
        CompareOp::Eq => ord == Ordering::Equal,
        CompareOp::Ne => ord != Ordering::Equal,
        CompareOp::Lt => ord == Ordering::Less,
        CompareOp::Le => ord != Ordering::Greater,
        CompareOp::Gt => ord == Ordering::Greater,
        CompareOp::Ge => ord != Ordering::Less,
    }
}

fn compare_values_sql(lhs: &Value, rhs: &Value) -> Option<Ordering> {
    if lhs.is_null() || rhs.is_null() {
        return None;
    }
    if matches!(lhs, Value::Float(f) if f.is_nan()) || matches!(rhs, Value::Float(f) if f.is_nan())
    {
        return None;
    }
    let norm_lhs = match lhs {
        Value::BigInt(v) => Value::Integer(*v),
        other => other.clone(),
    };
    let norm_rhs = match rhs {
        Value::BigInt(v) => Value::Integer(*v),
        other => other.clone(),
    };
    partial_compare_values(&norm_lhs, &norm_rhs)
        .or_else(|| compare_by_type(&norm_lhs, &norm_rhs).flatten())
}

fn compare_values_total_sql(lhs: &Value, rhs: &Value) -> Ordering {
    compare_values_sql(lhs, rhs).unwrap_or_else(|| total_compare_values(lhs, rhs))
}

fn compare_values_order(lhs: &Value, rhs: &Value, ascending: bool, nulls_first: bool) -> Ordering {
    match (lhs.is_null(), rhs.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = compare_values_total_sql(lhs, rhs);
            if ascending {
                ord
            } else {
                ord.reverse()
            }
        }
    }
}

fn sql_like_match(text: &str, pattern: &str) -> bool {
    let t: Vec<char> = text.chars().collect();
    let mut p: Vec<(bool, char)> = Vec::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            if let Some(escaped) = chars.next() {
                p.push((true, escaped));
            } else {
                p.push((true, '\\'));
            }
        } else {
            p.push((false, ch));
        }
    }
    let (mut ti, mut pi) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;
    while ti < t.len() {
        if pi < p.len() {
            let (escaped, pc) = p[pi];
            if !escaped && pc == '%' {
                star_pi = Some(pi);
                star_ti = ti;
                pi += 1;
                continue;
            }
            if (!escaped && pc == '_') || pc == t[ti] {
                ti += 1;
                pi += 1;
                continue;
            }
        }
        if let Some(sp) = star_pi {
            star_ti += 1;
            ti = star_ti;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    while pi < p.len() && !p[pi].0 && p[pi].1 == '%' {
        pi += 1;
    }
    pi == p.len()
}

/// Worker-side entry point executing any decoded [`DistributedJoinFragmentRequest`] against a
/// [`LocalRangeScanner`]. Ready for 1-call wiring into `LiveClusterCoordinator`.
pub fn handle_local_join_fragment<S: LocalRangeScanner + ?Sized>(
    scanner: &S,
    request: DistributedJoinFragmentRequest,
) -> RedDBResult<DistributedJoinFragmentReply> {
    validate_fragment_request(&request)?;
    match request {
        DistributedJoinFragmentRequest::ScanRangeSlice {
            table,
            range_id,
            ownership_epoch,
            pushed_filter,
            required_columns,
            shuffle_partitions,
            shuffle_key_columns,
            shuffle_preserve_nulls,
            soft_row_limit,
            soft_byte_limit,
            max_rows,
        } => execute_local_scan_slice(
            scanner,
            &table,
            range_id,
            ownership_epoch,
            pushed_filter.as_ref(),
            required_columns.as_deref(),
            shuffle_partitions,
            &shuffle_key_columns,
            shuffle_preserve_nulls,
            soft_row_limit,
            soft_byte_limit,
            max_rows,
        ),
        DistributedJoinFragmentRequest::ExecuteBroadcastProbe {
            probe_side,
            probe_table,
            probe_range_id,
            probe_ownership_epoch,
            probe_filter,
            probe_required_columns,
            build_batch,
            slice,
        } => {
            let probe_raw = scanner.scan_local_range(
                &probe_table,
                probe_range_id,
                probe_ownership_epoch,
                probe_required_columns.as_deref(),
            )?;
            let probe_filtered = filter_and_prune_batch(
                probe_raw,
                probe_filter.as_ref(),
                probe_required_columns.as_deref(),
                slice.max_output_rows,
            )?;
            let (left_batch, right_batch) = match probe_side {
                JoinSide::LeftInput => (probe_filtered, build_batch),
                JoinSide::RightInput => (build_batch, probe_filtered),
            };
            execute_local_join_core(&left_batch, &right_batch, &slice)
        }
        DistributedJoinFragmentRequest::ExecuteColocatedSlice {
            left_range_id,
            left_ownership_epoch,
            left_filter,
            left_required_columns,
            right_range_id,
            right_ownership_epoch,
            right_filter,
            right_required_columns,
            slice,
        } => {
            let left_raw = scanner.scan_local_range(
                &slice.left_table,
                left_range_id,
                left_ownership_epoch,
                left_required_columns.as_deref(),
            )?;
            let right_raw = scanner.scan_local_range(
                &slice.right_table,
                right_range_id,
                right_ownership_epoch,
                right_required_columns.as_deref(),
            )?;
            let left_filtered = filter_and_prune_batch(
                left_raw,
                left_filter.as_ref(),
                left_required_columns.as_deref(),
                slice.max_output_rows,
            )?;
            let right_filtered = filter_and_prune_batch(
                right_raw,
                right_filter.as_ref(),
                right_required_columns.as_deref(),
                slice.max_output_rows,
            )?;
            execute_local_join_core(&left_filtered, &right_filtered, &slice)
        }
        DistributedJoinFragmentRequest::ExecuteShufflePartition {
            left_batch,
            right_batch,
            slice,
            ..
        } => execute_local_join_core(&left_batch, &right_batch, &slice),
    }
}

fn execute_local_scan_slice<S: LocalRangeScanner + ?Sized>(
    scanner: &S,
    table: &str,
    range_id: u64,
    ownership_epoch: u64,
    pushed_filter: Option<&JoinPredicate>,
    required_columns: Option<&[String]>,
    shuffle_partitions: Option<usize>,
    shuffle_key_columns: &[String],
    shuffle_preserve_nulls: bool,
    soft_row_limit: Option<usize>,
    soft_byte_limit: Option<usize>,
    max_rows: usize,
) -> RedDBResult<DistributedJoinFragmentReply> {
    let raw_batch = scanner.scan_local_range(table, range_id, ownership_epoch, required_columns)?;
    raw_batch.validate(MAX_JOIN_MATERIALIZED_ROWS)?;

    let (out_columns, col_indices) = compute_prune_projection(&raw_batch.columns, required_columns);
    let mut kept_rows: Vec<WireRow> = Vec::new();
    let mut est_bytes = out_columns.iter().fold(24usize, |acc, c| {
        acc.saturating_add(c.len()).saturating_add(8)
    });

    for wire_row in &raw_batch.rows {
        let vals = wire_row.to_values()?;
        if let Some(pred) = pushed_filter {
            let view = SingleTableRow {
                columns: &raw_batch.columns,
                values: &vals,
            };
            if !eval_predicate_truthy(pred, &view)? {
                continue;
            }
        }
        let projected_wire = project_wire_row(&wire_row.values, &col_indices);
        est_bytes = est_bytes.saturating_add(projected_wire.estimated_bytes());
        kept_rows.push(projected_wire);

        if soft_row_limit.is_some_and(|lim| kept_rows.len() > lim)
            || soft_byte_limit.is_some_and(|lim| est_bytes > lim)
        {
            return Ok(DistributedJoinFragmentReply::Rows {
                batch: WireRowBatch::new(out_columns, Vec::new()),
                budget_exceeded: true,
            });
        }
        if kept_rows.len() > max_rows {
            return Err(RedDBError::MaterializationLimitExceeded {
                executor: "distributed_join",
                limit: max_rows,
                current: kept_rows.len(),
            });
        }
    }

    if let Some(num_partitions) = shuffle_partitions {
        return partition_scanned_rows(
            out_columns,
            kept_rows,
            num_partitions,
            shuffle_key_columns,
            shuffle_preserve_nulls,
        );
    }

    Ok(DistributedJoinFragmentReply::Rows {
        batch: WireRowBatch::new(out_columns, kept_rows),
        budget_exceeded: false,
    })
}

fn partition_scanned_rows(
    columns: Vec<String>,
    rows: Vec<WireRow>,
    num_partitions: usize,
    shuffle_key_columns: &[String],
    preserve_nulls: bool,
) -> RedDBResult<DistributedJoinFragmentReply> {
    let key_indices: Vec<Option<usize>> = shuffle_key_columns
        .iter()
        .map(|key| columns.iter().position(|c| c == key))
        .collect();
    let mut buckets: BTreeMap<usize, WireRowBatch> = BTreeMap::new();
    let mut total_rows = 0usize;
    let mut key_vals = Vec::with_capacity(key_indices.len());

    for row in rows {
        key_vals.clear();
        for idx_opt in &key_indices {
            let val = match idx_opt {
                Some(idx) => row
                    .values
                    .get(*idx)
                    .map(WireJoinValue::to_value)
                    .transpose()?
                    .unwrap_or(Value::Null),
                None => Value::Null,
            };
            key_vals.push(val);
        }
        let partition = match shuffle_partition_for_keys(&key_vals, num_partitions) {
            Some(p) => p,
            None if preserve_nulls => 0,
            None => continue,
        };
        let entry = buckets
            .entry(partition)
            .or_insert_with(|| WireRowBatch::new(columns.clone(), Vec::new()));
        entry.rows.push(row);
        total_rows = total_rows.saturating_add(1);
    }

    Ok(DistributedJoinFragmentReply::ShuffledBuckets {
        num_partitions,
        columns,
        buckets,
        total_rows,
    })
}

fn filter_and_prune_batch(
    raw: WireRowBatch,
    filter: Option<&JoinPredicate>,
    required_columns: Option<&[String]>,
    max_rows: usize,
) -> RedDBResult<WireRowBatch> {
    raw.validate(MAX_JOIN_MATERIALIZED_ROWS)?;
    let (out_columns, col_indices) = compute_prune_projection(&raw.columns, required_columns);
    let mut out_rows = Vec::with_capacity(raw.rows.len());
    for wire_row in &raw.rows {
        if let Some(pred) = filter {
            let vals = wire_row.to_values()?;
            let view = SingleTableRow {
                columns: &raw.columns,
                values: &vals,
            };
            if !eval_predicate_truthy(pred, &view)? {
                continue;
            }
        }
        out_rows.push(project_wire_row(&wire_row.values, &col_indices));
        if out_rows.len() > max_rows {
            return Err(RedDBError::MaterializationLimitExceeded {
                executor: "distributed_join",
                limit: max_rows,
                current: out_rows.len(),
            });
        }
    }
    Ok(WireRowBatch::new(out_columns, out_rows))
}

fn compute_prune_projection(
    available: &[String],
    required: Option<&[String]>,
) -> (Vec<String>, Vec<usize>) {
    let Some(req) = required else {
        let indices: Vec<usize> = (0..available.len()).collect();
        return (available.to_vec(), indices);
    };
    let mut cols = Vec::with_capacity(req.len());
    let mut indices = Vec::with_capacity(req.len());
    for (idx, col) in available.iter().enumerate() {
        if req.iter().any(|r| r == col) {
            cols.push(col.clone());
            indices.push(idx);
        }
    }
    (cols, indices)
}

fn project_wire_row(values: &[WireJoinValue], indices: &[usize]) -> WireRow {
    let projected = indices
        .iter()
        .map(|&idx| values.get(idx).cloned().unwrap_or(WireJoinValue::Null))
        .collect();
    WireRow { values: projected }
}

enum JoinSink<'a> {
    Rows {
        slice: &'a JoinSliceSpec,
        visible_columns: Vec<String>,
        sort_items: &'a [JoinOrderItem],
        rows: Vec<(Vec<Value>, Vec<Value>)>,
    },
    PartialAgg {
        agg: &'a JoinAggPlan,
        groups: BTreeMap<Vec<u8>, (Vec<Value>, Vec<PartialAggState>)>,
        max_groups: usize,
    },
}

impl JoinSink<'_> {
    fn accept(&mut self, joined: &JoinedRow<'_>) -> RedDBResult<()> {
        match self {
            Self::Rows {
                slice,
                sort_items,
                rows,
                ..
            } => {
                if rows.len() >= slice.max_output_rows {
                    return Err(RedDBError::MaterializationLimitExceeded {
                        executor: "distributed_join",
                        limit: slice.max_output_rows,
                        current: rows.len().saturating_add(1),
                    });
                }
                let visible = project_joined_row(joined, slice)?;
                let mut sort_keys = Vec::with_capacity(sort_items.len());
                for item in *sort_items {
                    sort_keys.push(eval_value_expr(&item.expr, joined)?);
                }
                rows.push((visible, sort_keys));
                Ok(())
            }
            Self::PartialAgg {
                agg,
                groups,
                max_groups,
            } => {
                let mut group_vals = Vec::with_capacity(agg.group_by.len());
                for gf in &agg.group_by {
                    group_vals.push(joined.resolve_field(gf)?);
                }
                let key = encode_group_key_tuple(&group_vals);
                let is_new = !groups.contains_key(&key);
                if is_new && groups.len() >= *max_groups {
                    return Err(RedDBError::MaterializationLimitExceeded {
                        executor: "distributed_join",
                        limit: *max_groups,
                        current: groups.len().saturating_add(1),
                    });
                }
                let (_, states) = groups.entry(key).or_insert_with(|| {
                    let initial = agg
                        .aggregates
                        .iter()
                        .map(|item| PartialAggState::initial(item.func))
                        .collect();
                    (group_vals, initial)
                });
                for (item, state) in agg.aggregates.iter().zip(states.iter_mut()) {
                    let input_val = match &item.input {
                        Some(expr) => eval_value_expr(expr, joined)?,
                        None => Value::Null,
                    };
                    state.observe(item.func, &input_val)?;
                }
                Ok(())
            }
        }
    }
}

fn execute_local_join_core(
    left_batch: &WireRowBatch,
    right_batch: &WireRowBatch,
    slice: &JoinSliceSpec,
) -> RedDBResult<DistributedJoinFragmentReply> {
    let left_rows = left_batch.to_value_rows()?;
    let right_rows = right_batch.to_value_rows()?;

    let sort_items: &[JoinOrderItem] = match (&slice.agg, &slice.top_n) {
        (None, Some(tn)) => tn.order_by.as_slice(),
        _ => &[],
    };
    let mut sink = match &slice.agg {
        Some(agg) => JoinSink::PartialAgg {
            agg,
            groups: BTreeMap::new(),
            max_groups: slice.max_output_rows,
        },
        None => JoinSink::Rows {
            slice,
            visible_columns: compute_joined_visible_columns(
                &left_batch.columns,
                &right_batch.columns,
                slice,
            ),
            sort_items,
            rows: Vec::new(),
        },
    };

    if slice.join_type == JoinType::Cross {
        run_local_cross_join(
            &left_batch.columns,
            &left_rows,
            &right_batch.columns,
            &right_rows,
            slice,
            &mut sink,
        )?;
    } else {
        run_local_hash_equi_join(
            &left_batch.columns,
            &left_rows,
            &right_batch.columns,
            &right_rows,
            slice,
            &mut sink,
        )?;
    }

    finalize_local_join_sink(sink, slice)
}

fn run_local_cross_join(
    left_cols: &[String],
    left_rows: &[Vec<Value>],
    right_cols: &[String],
    right_rows: &[Vec<Value>],
    slice: &JoinSliceSpec,
    sink: &mut JoinSink<'_>,
) -> RedDBResult<()> {
    for l_row in left_rows {
        for r_row in right_rows {
            let joined = JoinedRow {
                left_table: &slice.left_table,
                left_alias: &slice.left_alias,
                left_cols,
                left_vals: Some(l_row.as_slice()),
                right_table: &slice.right_table,
                right_alias: &slice.right_alias,
                right_cols,
                right_vals: Some(r_row.as_slice()),
                using_columns: &slice.using_columns,
            };
            if accept_residual_filter(slice.residual_filter.as_ref(), &joined)? {
                sink.accept(&joined)?;
            }
        }
    }
    Ok(())
}

fn run_local_hash_equi_join(
    left_cols: &[String],
    left_rows: &[Vec<Value>],
    right_cols: &[String],
    right_rows: &[Vec<Value>],
    slice: &JoinSliceSpec,
    sink: &mut JoinSink<'_>,
) -> RedDBResult<()> {
    let left_key_idx: Vec<Option<usize>> = slice
        .equi_keys
        .iter()
        .map(|k| left_cols.iter().position(|c| c == &k.left_column))
        .collect();
    let right_key_idx: Vec<Option<usize>> = slice
        .equi_keys
        .iter()
        .map(|k| right_cols.iter().position(|c| c == &k.right_column))
        .collect();

    let track_right_matches = matches!(slice.join_type, JoinType::RightOuter | JoinType::FullOuter);
    let emit_unmatched_left = matches!(slice.join_type, JoinType::LeftOuter | JoinType::FullOuter);

    let mut right_index: HashMap<Vec<u8>, Vec<usize>> = HashMap::with_capacity(right_rows.len());
    let mut key_buf = Vec::new();
    let mut key_vals = Vec::with_capacity(slice.equi_keys.len());

    for (r_idx, r_row) in right_rows.iter().enumerate() {
        extract_row_key_values(r_row, &right_key_idx, &mut key_vals);
        if encode_non_null_join_key_tuple(&key_vals, &mut key_buf) {
            right_index.entry(key_buf.clone()).or_default().push(r_idx);
        }
    }

    let mut right_matched = if track_right_matches {
        vec![false; right_rows.len()]
    } else {
        Vec::new()
    };

    for l_row in left_rows {
        extract_row_key_values(l_row, &left_key_idx, &mut key_vals);
        let mut matched_any = false;
        if encode_non_null_join_key_tuple(&key_vals, &mut key_buf) {
            if let Some(matches) = right_index.get(&key_buf) {
                for &r_idx in matches {
                    matched_any = true;
                    if track_right_matches {
                        right_matched[r_idx] = true;
                    }
                    let joined = JoinedRow {
                        left_table: &slice.left_table,
                        left_alias: &slice.left_alias,
                        left_cols,
                        left_vals: Some(l_row.as_slice()),
                        right_table: &slice.right_table,
                        right_alias: &slice.right_alias,
                        right_cols,
                        right_vals: Some(right_rows[r_idx].as_slice()),
                        using_columns: &slice.using_columns,
                    };
                    if accept_residual_filter(slice.residual_filter.as_ref(), &joined)? {
                        sink.accept(&joined)?;
                    }
                }
            }
        }
        if !matched_any && emit_unmatched_left {
            let joined = JoinedRow {
                left_table: &slice.left_table,
                left_alias: &slice.left_alias,
                left_cols,
                left_vals: Some(l_row.as_slice()),
                right_table: &slice.right_table,
                right_alias: &slice.right_alias,
                right_cols,
                right_vals: None,
                using_columns: &slice.using_columns,
            };
            if accept_residual_filter(slice.residual_filter.as_ref(), &joined)? {
                sink.accept(&joined)?;
            }
        }
    }

    if track_right_matches {
        for (r_idx, r_row) in right_rows.iter().enumerate() {
            if !right_matched[r_idx] {
                let joined = JoinedRow {
                    left_table: &slice.left_table,
                    left_alias: &slice.left_alias,
                    left_cols,
                    left_vals: None,
                    right_table: &slice.right_table,
                    right_alias: &slice.right_alias,
                    right_cols,
                    right_vals: Some(r_row.as_slice()),
                    using_columns: &slice.using_columns,
                };
                if accept_residual_filter(slice.residual_filter.as_ref(), &joined)? {
                    sink.accept(&joined)?;
                }
            }
        }
    }
    Ok(())
}

fn extract_row_key_values(row: &[Value], indices: &[Option<usize>], out: &mut Vec<Value>) {
    out.clear();
    for idx_opt in indices {
        let val = match idx_opt {
            Some(idx) => row.get(*idx).cloned().unwrap_or(Value::Null),
            None => Value::Null,
        };
        out.push(val);
    }
}

fn accept_residual_filter(
    filter: Option<&JoinPredicate>,
    joined: &JoinedRow<'_>,
) -> RedDBResult<bool> {
    match filter {
        Some(pred) => eval_predicate_truthy(pred, joined),
        None => Ok(true),
    }
}

fn compute_joined_visible_columns(
    left_cols: &[String],
    right_cols: &[String],
    slice: &JoinSliceSpec,
) -> Vec<String> {
    if let Some(projs) = &slice.projections {
        return projs.iter().map(|p| p.output_name.clone()).collect();
    }
    let mut cols = Vec::with_capacity(left_cols.len().saturating_add(right_cols.len()));
    if !slice.using_columns.is_empty() {
        for col in &slice.using_columns {
            cols.push(col.clone());
        }
        for c in left_cols {
            if !slice.using_columns.contains(c) {
                cols.push(format!("{}.{c}", slice.left_alias));
            }
        }
        for c in right_cols {
            if !slice.using_columns.contains(c) {
                cols.push(format!("{}.{c}", slice.right_alias));
            }
        }
        return cols;
    }
    for c in left_cols {
        cols.push(format!("{}.{c}", slice.left_alias));
    }
    for c in right_cols {
        cols.push(format!("{}.{c}", slice.right_alias));
    }
    cols
}

fn project_joined_row(joined: &JoinedRow<'_>, slice: &JoinSliceSpec) -> RedDBResult<Vec<Value>> {
    if let Some(projs) = &slice.projections {
        let mut out = Vec::with_capacity(projs.len());
        for proj in projs {
            out.push(eval_value_expr(&proj.expr, joined)?);
        }
        return Ok(out);
    }
    let mut out = Vec::with_capacity(
        joined
            .left_cols
            .len()
            .saturating_add(joined.right_cols.len()),
    );
    if !slice.using_columns.is_empty() {
        for col in &slice.using_columns {
            out.push(joined.resolve_field(&JoinFieldRef::unqualified(col))?);
        }
        for (idx, c) in joined.left_cols.iter().enumerate() {
            if !slice.using_columns.contains(c) {
                out.push(
                    joined
                        .left_vals
                        .and_then(|v| v.get(idx))
                        .cloned()
                        .unwrap_or(Value::Null),
                );
            }
        }
        for (idx, c) in joined.right_cols.iter().enumerate() {
            if !slice.using_columns.contains(c) {
                out.push(
                    joined
                        .right_vals
                        .and_then(|v| v.get(idx))
                        .cloned()
                        .unwrap_or(Value::Null),
                );
            }
        }
        return Ok(out);
    }
    append_side_values(&mut out, joined.left_cols.len(), joined.left_vals);
    append_side_values(&mut out, joined.right_cols.len(), joined.right_vals);
    Ok(out)
}

fn append_side_values(out: &mut Vec<Value>, col_count: usize, vals: Option<&[Value]>) {
    match vals {
        Some(slice) => {
            let take = slice.len().min(col_count);
            out.extend_from_slice(&slice[..take]);
            if take < col_count {
                out.resize(out.len().saturating_add(col_count - take), Value::Null);
            }
        }
        None => {
            out.resize(out.len().saturating_add(col_count), Value::Null);
        }
    }
}

fn finalize_local_join_sink(
    sink: JoinSink<'_>,
    slice: &JoinSliceSpec,
) -> RedDBResult<DistributedJoinFragmentReply> {
    match sink {
        JoinSink::PartialAgg { groups, .. } => {
            let out_groups = groups
                .into_values()
                .map(|(vals, states)| PartialAggGroup {
                    group_values: vals.iter().map(WireJoinValue::from_value).collect(),
                    states,
                })
                .collect();
            Ok(DistributedJoinFragmentReply::PartialAgg {
                batch: PartialAggBatch { groups: out_groups },
            })
        }
        JoinSink::Rows {
            visible_columns,
            sort_items,
            mut rows,
            ..
        } => {
            if !sort_items.is_empty() {
                rows.sort_by(|a, b| compare_row_with_sort_keys(a, b, sort_items));
            }
            if let Some(cap) = slice
                .top_n
                .as_ref()
                .and_then(|tn| tn.worker_row_cap(slice.max_output_rows))
            {
                rows.truncate(cap);
            }
            let mut columns = visible_columns;
            for idx in 0..sort_items.len() {
                columns.push(format!("{HIDDEN_SORT_COL_PREFIX}{idx}"));
            }
            let mut wire_rows = Vec::with_capacity(rows.len());
            for (visible, sort_keys) in rows {
                let mut combined =
                    Vec::with_capacity(visible.len().saturating_add(sort_keys.len()));
                for v in &visible {
                    combined.push(WireJoinValue::from_value(v));
                }
                for sk in &sort_keys {
                    combined.push(WireJoinValue::from_value(sk));
                }
                wire_rows.push(WireRow { values: combined });
            }
            Ok(DistributedJoinFragmentReply::Rows {
                batch: WireRowBatch::new(columns, wire_rows),
                budget_exceeded: false,
            })
        }
    }
}

fn compare_row_with_sort_keys(
    a: &(Vec<Value>, Vec<Value>),
    b: &(Vec<Value>, Vec<Value>),
    order_by: &[JoinOrderItem],
) -> Ordering {
    for (idx, item) in order_by.iter().enumerate() {
        let lv = a.1.get(idx).unwrap_or(&Value::Null);
        let rv = b.1.get(idx).unwrap_or(&Value::Null);
        let ord = compare_values_order(lv, rv, item.ascending, item.nulls_first);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    compare_value_slices_tiebreak(&a.0, &b.0)
}

fn compare_value_slices_tiebreak(a: &[Value], b: &[Value]) -> Ordering {
    for (lv, rv) in a.iter().zip(b.iter()) {
        let ord = compare_values_order(lv, rv, true, true);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

/// Plan and execute a distributed SQL join query end-to-end across a sharded cluster.
pub async fn execute_distributed_join<H: DistributedJoinHost + ?Sized>(
    host: &H,
    query: &JoinQuery,
    config: DistributedJoinConfig,
    metrics: &DistributedJoinMetrics,
) -> RedDBResult<UnifiedResult> {
    let plan = match plan_distributed_join(host, query, config) {
        Ok(plan) => plan,
        Err(err) => {
            metrics.total.fetch_add(1, AtomicOrdering::Relaxed);
            metrics.errors_total.fetch_add(1, AtomicOrdering::Relaxed);
            return Err(err);
        }
    };
    execute_distributed_join_plan(host, &plan, config, metrics).await
}

/// Execute a pre-built [`DistributedJoinPlan`] across cluster nodes.
pub async fn execute_distributed_join_plan<H: DistributedJoinHost + ?Sized>(
    host: &H,
    plan: &DistributedJoinPlan,
    config: DistributedJoinConfig,
    metrics: &DistributedJoinMetrics,
) -> RedDBResult<UnifiedResult> {
    let config = config.normalized();
    metrics.total.fetch_add(1, AtomicOrdering::Relaxed);
    let result = execute_plan_inner(host, plan, config, metrics).await;
    if result.is_err() {
        metrics.errors_total.fetch_add(1, AtomicOrdering::Relaxed);
    }
    result
}

async fn execute_plan_inner<H: DistributedJoinHost + ?Sized>(
    host: &H,
    plan: &DistributedJoinPlan,
    config: DistributedJoinConfig,
    metrics: &DistributedJoinMetrics,
) -> RedDBResult<UnifiedResult> {
    if plan.agg.is_some() {
        metrics
            .partial_agg_pushdown_total
            .fetch_add(1, AtomicOrdering::Relaxed);
    } else if plan.top_n.as_ref().is_some_and(|tn| tn.limit.is_some()) {
        metrics
            .topn_pushdown_total
            .fetch_add(1, AtomicOrdering::Relaxed);
    }

    let replies = match &plan.strategy {
        JoinStrategy::Colocated { pairs, .. } => {
            metrics
                .colocated_total
                .fetch_add(1, AtomicOrdering::Relaxed);
            execute_colocated_join(host, plan, pairs).await?
        }
        JoinStrategy::Broadcast {
            build_side,
            max_rows,
            max_bytes,
        } => {
            execute_broadcast_or_fallback(
                host,
                plan,
                *build_side,
                *max_rows,
                *max_bytes,
                config.default_shuffle_partitions,
                metrics,
            )
            .await?
        }
        JoinStrategy::HashShuffle { num_partitions } => {
            metrics
                .hash_shuffle_total
                .fetch_add(1, AtomicOrdering::Relaxed);
            execute_hash_shuffle_join(host, plan, *num_partitions, metrics).await?
        }
    };

    finalize_coordinator_replies(plan, replies)
}

async fn execute_colocated_join<H: DistributedJoinHost + ?Sized>(
    host: &H,
    plan: &DistributedJoinPlan,
    pairs: &[ColocatedRangePair],
) -> RedDBResult<Vec<DistributedJoinFragmentReply>> {
    let slice = plan.slice_spec();
    let mut dispatches = Vec::with_capacity(pairs.len());
    for pair in pairs {
        let req = DistributedJoinFragmentRequest::ExecuteColocatedSlice {
            left_range_id: pair.left_range_id,
            left_ownership_epoch: pair.left_ownership_epoch,
            left_filter: plan.left.pushed_filter.clone(),
            left_required_columns: plan.left.required_columns.clone(),
            right_range_id: pair.right_range_id,
            right_ownership_epoch: pair.right_ownership_epoch,
            right_filter: plan.right.pushed_filter.clone(),
            right_required_columns: plan.right.required_columns.clone(),
            slice: Box::new(slice.clone()),
        };
        dispatches.push((pair.owner_id.clone(), req));
    }
    execute_fragments_bounded(host, dispatches).await
}

async fn execute_broadcast_or_fallback<H: DistributedJoinHost + ?Sized>(
    host: &H,
    plan: &DistributedJoinPlan,
    build_side: JoinSide,
    max_rows: usize,
    max_bytes: usize,
    fallback_partitions: usize,
    metrics: &DistributedJoinMetrics,
) -> RedDBResult<Vec<DistributedJoinFragmentReply>> {
    let (build_spec, probe_spec) = match build_side {
        JoinSide::LeftInput => (&plan.left, &plan.right),
        JoinSide::RightInput => (&plan.right, &plan.left),
    };
    let build_ranges = host.table_ranges(&build_spec.table);
    let probe_ranges = host.table_ranges(&probe_spec.table);
    if build_ranges.is_empty() || probe_ranges.is_empty() {
        return Err(RedDBError::NotFound(format!(
            "cluster topology missing ranges for broadcast join ({}, {})",
            plan.left.table, plan.right.table
        )));
    }

    let mut gather_dispatches = Vec::with_capacity(build_ranges.len());
    for range in &build_ranges {
        let req = DistributedJoinFragmentRequest::ScanRangeSlice {
            table: build_spec.table.clone(),
            range_id: range.range_id,
            ownership_epoch: range.ownership_epoch,
            pushed_filter: build_spec.pushed_filter.clone(),
            required_columns: build_spec.required_columns.clone(),
            shuffle_partitions: None,
            shuffle_key_columns: Vec::new(),
            shuffle_preserve_nulls: false,
            soft_row_limit: Some(max_rows),
            soft_byte_limit: Some(max_bytes),
            max_rows: plan.max_output_rows,
        };
        gather_dispatches.push((range.owner_id.clone(), req));
    }

    let gather_replies = execute_fragments_bounded(host, gather_dispatches).await?;
    let (build_batches, exceeded, total_rows) =
        collect_broadcast_build_batches(gather_replies, max_rows, max_bytes)?;

    if exceeded {
        if plan.join_type == JoinType::Cross {
            return Err(RedDBError::MaterializationLimitExceeded {
                executor: "distributed_join_cross_broadcast",
                limit: max_rows,
                current: total_rows,
            });
        }
        metrics
            .broadcast_fallback_to_shuffle_total
            .fetch_add(1, AtomicOrdering::Relaxed);
        metrics
            .hash_shuffle_total
            .fetch_add(1, AtomicOrdering::Relaxed);
        return execute_hash_shuffle_join(host, plan, fallback_partitions, metrics).await;
    }

    let build_batch = merge_wire_row_batches(build_batches, max_rows)?;
    metrics
        .broadcast_total
        .fetch_add(1, AtomicOrdering::Relaxed);

    let probe_side = build_side.opposite();
    let slice = plan.slice_spec();
    let mut probe_dispatches = Vec::with_capacity(probe_ranges.len());
    for range in &probe_ranges {
        let req = DistributedJoinFragmentRequest::ExecuteBroadcastProbe {
            probe_side,
            probe_table: probe_spec.table.clone(),
            probe_range_id: range.range_id,
            probe_ownership_epoch: range.ownership_epoch,
            probe_filter: probe_spec.pushed_filter.clone(),
            probe_required_columns: probe_spec.required_columns.clone(),
            build_batch: build_batch.clone(),
            slice: Box::new(slice.clone()),
        };
        probe_dispatches.push((range.owner_id.clone(), req));
    }
    execute_fragments_bounded(host, probe_dispatches).await
}

fn collect_broadcast_build_batches(
    replies: Vec<DistributedJoinFragmentReply>,
    max_rows: usize,
    max_bytes: usize,
) -> RedDBResult<(Vec<WireRowBatch>, bool, usize)> {
    let mut build_batches = Vec::with_capacity(replies.len());
    let mut exceeded = false;
    let mut total_rows = 0usize;
    let mut total_bytes = 0usize;

    for reply in replies {
        match reply {
            DistributedJoinFragmentReply::Rows {
                batch,
                budget_exceeded,
            } => {
                if budget_exceeded {
                    exceeded = true;
                    break;
                }
                total_rows = total_rows.saturating_add(batch.rows.len());
                total_bytes = total_bytes.saturating_add(batch.estimated_bytes());
                if total_rows > max_rows || total_bytes > max_bytes {
                    exceeded = true;
                    break;
                }
                build_batches.push(batch);
            }
            other => {
                return Err(RedDBError::InvalidOperation(format!(
                    "unexpected reply during broadcast build gather: {other:?}"
                )));
            }
        }
    }
    Ok((build_batches, exceeded, total_rows))
}

async fn execute_hash_shuffle_join<H: DistributedJoinHost + ?Sized>(
    host: &H,
    plan: &DistributedJoinPlan,
    num_partitions: usize,
    metrics: &DistributedJoinMetrics,
) -> RedDBResult<Vec<DistributedJoinFragmentReply>> {
    if plan.join_type == JoinType::Cross || plan.equi_keys.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "hash-shuffle join requires at least one equi-join key pair".into(),
        ));
    }
    let num_partitions = num_partitions.clamp(1, MAX_SHUFFLE_PARTITIONS);
    let left_ranges = host.table_ranges(&plan.left.table);
    let right_ranges = host.table_ranges(&plan.right.table);
    if left_ranges.is_empty() || right_ranges.is_empty() {
        return Err(RedDBError::NotFound(format!(
            "cluster topology missing ranges for hash-shuffle join ({}, {})",
            plan.left.table, plan.right.table
        )));
    }

    let (left_replies, right_replies) =
        dispatch_shuffle_scans(host, plan, &left_ranges, &right_ranges, num_partitions).await?;
    let (left_cols, left_buckets, left_shuffled) =
        collect_shuffled_side(left_replies, num_partitions, plan.max_output_rows)?;
    let (right_cols, right_buckets, right_shuffled) =
        collect_shuffled_side(right_replies, num_partitions, plan.max_output_rows)?;

    let total_shuffled =
        u64::try_from(left_shuffled.saturating_add(right_shuffled)).unwrap_or(u64::MAX);
    metrics
        .rows_shuffled_total
        .fetch_add(total_shuffled, AtomicOrdering::Relaxed);

    dispatch_shuffle_partitions(
        host,
        plan,
        num_partitions,
        &left_cols,
        &left_buckets,
        &right_cols,
        &right_buckets,
    )
    .await
}

async fn dispatch_shuffle_scans<H: DistributedJoinHost + ?Sized>(
    host: &H,
    plan: &DistributedJoinPlan,
    left_ranges: &[JoinRangeTarget],
    right_ranges: &[JoinRangeTarget],
    num_partitions: usize,
) -> RedDBResult<(
    Vec<DistributedJoinFragmentReply>,
    Vec<DistributedJoinFragmentReply>,
)> {
    let left_key_cols: Vec<String> = plan
        .equi_keys
        .iter()
        .map(|k| k.left_column.clone())
        .collect();
    let right_key_cols: Vec<String> = plan
        .equi_keys
        .iter()
        .map(|k| k.right_column.clone())
        .collect();
    let preserve_left_nulls = matches!(plan.join_type, JoinType::LeftOuter | JoinType::FullOuter);
    let preserve_right_nulls = matches!(plan.join_type, JoinType::RightOuter | JoinType::FullOuter);

    let left_count = left_ranges.len();
    let mut dispatches = Vec::with_capacity(left_count.saturating_add(right_ranges.len()));
    for range in left_ranges {
        let req = DistributedJoinFragmentRequest::ScanRangeSlice {
            table: plan.left.table.clone(),
            range_id: range.range_id,
            ownership_epoch: range.ownership_epoch,
            pushed_filter: plan.left.pushed_filter.clone(),
            required_columns: plan.left.required_columns.clone(),
            shuffle_partitions: Some(num_partitions),
            shuffle_key_columns: left_key_cols.clone(),
            shuffle_preserve_nulls: preserve_left_nulls,
            soft_row_limit: None,
            soft_byte_limit: None,
            max_rows: plan.max_output_rows,
        };
        dispatches.push((range.owner_id.clone(), req));
    }
    for range in right_ranges {
        let req = DistributedJoinFragmentRequest::ScanRangeSlice {
            table: plan.right.table.clone(),
            range_id: range.range_id,
            ownership_epoch: range.ownership_epoch,
            pushed_filter: plan.right.pushed_filter.clone(),
            required_columns: plan.right.required_columns.clone(),
            shuffle_partitions: Some(num_partitions),
            shuffle_key_columns: right_key_cols.clone(),
            shuffle_preserve_nulls: preserve_right_nulls,
            soft_row_limit: None,
            soft_byte_limit: None,
            max_rows: plan.max_output_rows,
        };
        dispatches.push((range.owner_id.clone(), req));
    }

    let mut all_replies = execute_fragments_bounded(host, dispatches).await?;
    let right_replies = all_replies.split_off(left_count);
    Ok((all_replies, right_replies))
}

async fn dispatch_shuffle_partitions<H: DistributedJoinHost + ?Sized>(
    host: &H,
    plan: &DistributedJoinPlan,
    num_partitions: usize,
    left_cols: &[String],
    left_buckets: &BTreeMap<usize, WireRowBatch>,
    right_cols: &[String],
    right_buckets: &BTreeMap<usize, WireRowBatch>,
) -> RedDBResult<Vec<DistributedJoinFragmentReply>> {
    let worker_nodes = sorted_worker_node_ids(host);
    let slice = plan.slice_spec();
    let mut dispatches = Vec::new();

    for partition_id in 0..num_partitions {
        let left_batch = left_buckets
            .get(&partition_id)
            .cloned()
            .unwrap_or_else(|| WireRowBatch::new(left_cols.to_vec(), Vec::new()));
        let right_batch = right_buckets
            .get(&partition_id)
            .cloned()
            .unwrap_or_else(|| WireRowBatch::new(right_cols.to_vec(), Vec::new()));

        let active = match plan.join_type {
            JoinType::Inner => !left_batch.rows.is_empty() && !right_batch.rows.is_empty(),
            JoinType::LeftOuter => !left_batch.rows.is_empty(),
            JoinType::RightOuter => !right_batch.rows.is_empty(),
            JoinType::FullOuter => !left_batch.rows.is_empty() || !right_batch.rows.is_empty(),
            JoinType::Cross => false,
        };
        if !active {
            continue;
        }
        let target_node = worker_nodes[partition_id % worker_nodes.len()].clone();
        let req = DistributedJoinFragmentRequest::ExecuteShufflePartition {
            partition_id,
            left_batch,
            right_batch,
            slice: Box::new(slice.clone()),
        };
        dispatches.push((target_node, req));
    }

    if dispatches.is_empty() {
        let empty_reply = if plan.agg.is_some() {
            DistributedJoinFragmentReply::PartialAgg {
                batch: PartialAggBatch::default(),
            }
        } else {
            let cols = compute_joined_visible_columns(left_cols, right_cols, &slice);
            DistributedJoinFragmentReply::Rows {
                batch: WireRowBatch::new(cols, Vec::new()),
                budget_exceeded: false,
            }
        };
        return Ok(vec![empty_reply]);
    }

    execute_fragments_bounded(host, dispatches).await
}

fn collect_shuffled_side(
    replies: Vec<DistributedJoinFragmentReply>,
    num_partitions: usize,
    max_rows: usize,
) -> RedDBResult<(Vec<String>, BTreeMap<usize, WireRowBatch>, usize)> {
    let mut canonical_cols: Vec<String> = Vec::new();
    let mut per_partition: BTreeMap<usize, Vec<WireRowBatch>> = BTreeMap::new();
    let mut total_rows = 0usize;

    for reply in replies {
        let DistributedJoinFragmentReply::ShuffledBuckets {
            num_partitions: reply_parts,
            columns,
            buckets,
            total_rows: chunk_rows,
        } = reply
        else {
            return Err(RedDBError::InvalidOperation(
                "expected ShuffledBuckets reply during hash-shuffle scan".into(),
            ));
        };
        if reply_parts != num_partitions {
            return Err(RedDBError::InvalidOperation(format!(
                "shuffle partition count mismatch: expected {num_partitions}, got {reply_parts}"
            )));
        }
        if canonical_cols.is_empty() && !columns.is_empty() {
            canonical_cols = columns;
        }
        total_rows = total_rows.saturating_add(chunk_rows);
        if total_rows > max_rows {
            return Err(RedDBError::MaterializationLimitExceeded {
                executor: "distributed_join_shuffle",
                limit: max_rows,
                current: total_rows,
            });
        }
        for (pid, batch) in buckets {
            if canonical_cols.is_empty() && !batch.columns.is_empty() {
                canonical_cols = batch.columns.clone();
            }
            per_partition.entry(pid).or_default().push(batch);
        }
    }

    let mut merged: BTreeMap<usize, WireRowBatch> = BTreeMap::new();
    for (pid, batches) in per_partition {
        merged.insert(pid, merge_wire_row_batches(batches, max_rows)?);
    }
    Ok((canonical_cols, merged, total_rows))
}

fn sorted_worker_node_ids<H: DistributedJoinHost + ?Sized>(host: &H) -> Vec<String> {
    let mut nodes: Vec<String> = host
        .live_data_nodes()
        .into_iter()
        .map(|(id, _)| id)
        .filter(|id| !id.trim().is_empty())
        .collect();
    nodes.sort();
    nodes.dedup();
    if nodes.is_empty() {
        nodes.push(host.local_node_id().to_owned());
    }
    nodes
}

fn merge_wire_row_batches(
    batches: Vec<WireRowBatch>,
    max_rows: usize,
) -> RedDBResult<WireRowBatch> {
    let canonical_cols = batches
        .iter()
        .find(|b| !b.columns.is_empty())
        .map(|b| b.columns.clone())
        .unwrap_or_default();
    let mut merged_rows = Vec::new();
    for batch in batches {
        batch.validate(max_rows)?;
        if batch.rows.is_empty() {
            continue;
        }
        if batch.columns == canonical_cols {
            if merged_rows.len().saturating_add(batch.rows.len()) > max_rows {
                return Err(RedDBError::MaterializationLimitExceeded {
                    executor: "distributed_join",
                    limit: max_rows,
                    current: merged_rows.len().saturating_add(batch.rows.len()),
                });
            }
            merged_rows.extend(batch.rows);
        } else {
            let remap: Vec<Option<usize>> = canonical_cols
                .iter()
                .map(|c| batch.columns.iter().position(|bc| bc == c))
                .collect();
            for row in batch.rows {
                let reordered = remap
                    .iter()
                    .map(|idx_opt| match idx_opt {
                        Some(idx) => row.values.get(*idx).cloned().unwrap_or(WireJoinValue::Null),
                        None => WireJoinValue::Null,
                    })
                    .collect();
                merged_rows.push(WireRow { values: reordered });
                if merged_rows.len() > max_rows {
                    return Err(RedDBError::MaterializationLimitExceeded {
                        executor: "distributed_join",
                        limit: max_rows,
                        current: merged_rows.len(),
                    });
                }
            }
        }
    }
    Ok(WireRowBatch::new(canonical_cols, merged_rows))
}

fn finalize_coordinator_replies(
    plan: &DistributedJoinPlan,
    replies: Vec<DistributedJoinFragmentReply>,
) -> RedDBResult<UnifiedResult> {
    if let Some(agg) = &plan.agg {
        return finalize_coordinator_partial_agg(
            agg,
            plan.top_n.as_ref(),
            plan.max_output_rows,
            replies,
        );
    }
    finalize_coordinator_rows(plan, replies)
}

fn finalize_coordinator_partial_agg(
    agg: &JoinAggPlan,
    top_n: Option<&JoinTopNPlan>,
    max_groups: usize,
    replies: Vec<DistributedJoinFragmentReply>,
) -> RedDBResult<UnifiedResult> {
    let mut merged: BTreeMap<Vec<u8>, (Vec<Value>, Vec<PartialAggState>)> = BTreeMap::new();
    for reply in replies {
        let DistributedJoinFragmentReply::PartialAgg { batch } = reply else {
            return Err(RedDBError::InvalidOperation(
                "expected PartialAgg reply for aggregated distributed join".into(),
            ));
        };
        for group in batch.groups {
            if group.group_values.len() != agg.group_by.len()
                || group.states.len() != agg.aggregates.len()
            {
                return Err(RedDBError::InvalidOperation(
                    "partial aggregate group shape does not match JoinAggPlan".into(),
                ));
            }
            let group_vals: Vec<Value> = group
                .group_values
                .iter()
                .map(WireJoinValue::to_value)
                .collect::<RedDBResult<_>>()?;
            let key = encode_group_key_tuple(&group_vals);
            if let Some((_, existing_states)) = merged.get_mut(&key) {
                for (acc, incoming) in existing_states.iter_mut().zip(group.states.iter()) {
                    acc.merge_from(incoming)?;
                }
            } else {
                if merged.len() >= max_groups {
                    return Err(RedDBError::MaterializationLimitExceeded {
                        executor: "distributed_join_agg",
                        limit: max_groups,
                        current: merged.len().saturating_add(1),
                    });
                }
                merged.insert(key, (group_vals, group.states));
            }
        }
    }

    if agg.group_by.is_empty() && merged.is_empty() {
        let initial: Vec<PartialAggState> = agg
            .aggregates
            .iter()
            .map(|item| PartialAggState::initial(item.func))
            .collect();
        merged.insert(Vec::new(), (Vec::new(), initial));
    }

    let order_items = top_n.map_or(&[][..], |tn| tn.order_by.as_slice());
    let mut materialized: Vec<(Vec<Value>, Vec<Value>)> = Vec::with_capacity(merged.len());

    for (group_vals, states) in merged.into_values() {
        let agg_vals: Vec<Value> = states
            .iter()
            .map(PartialAggState::finalize)
            .collect::<RedDBResult<_>>()?;
        let row_view = GroupAggRow {
            group_by: &agg.group_by,
            group_values: &group_vals,
            agg_values: &agg_vals,
        };
        if let Some(having) = &agg.having {
            if !eval_predicate_truthy(having, &row_view)? {
                continue;
            }
        }
        let mut visible = Vec::with_capacity(agg.outputs.len());
        for out_col in &agg.outputs {
            match out_col {
                JoinAggOutputCol::GroupKey { group_index, .. } => {
                    visible.push(group_vals.get(*group_index).cloned().unwrap_or(Value::Null));
                }
                JoinAggOutputCol::Aggregate { agg_index, .. } => {
                    visible.push(agg_vals.get(*agg_index).cloned().unwrap_or(Value::Null));
                }
            }
        }
        let mut sort_keys = Vec::with_capacity(order_items.len());
        for item in order_items {
            sort_keys.push(eval_value_expr(&item.expr, &row_view)?);
        }
        materialized.push((visible, sort_keys));
    }

    if !order_items.is_empty() {
        materialized.sort_by(|a, b| compare_row_with_sort_keys(a, b, order_items));
    }
    let sliced = apply_offset_limit(materialized, top_n);

    let columns: Vec<String> = agg
        .outputs
        .iter()
        .map(|col| match col {
            JoinAggOutputCol::GroupKey { output_name, .. }
            | JoinAggOutputCol::Aggregate { output_name, .. } => output_name.clone(),
        })
        .collect();
    build_unified_result(columns, sliced.into_iter().map(|(vis, _)| vis).collect())
}

fn finalize_coordinator_rows(
    plan: &DistributedJoinPlan,
    replies: Vec<DistributedJoinFragmentReply>,
) -> RedDBResult<UnifiedResult> {
    let mut batches = Vec::with_capacity(replies.len());
    for reply in replies {
        let DistributedJoinFragmentReply::Rows { batch, .. } = reply else {
            return Err(RedDBError::InvalidOperation(
                "expected Rows reply for non-aggregated distributed join".into(),
            ));
        };
        batches.push(batch);
    }
    let merged = merge_wire_row_batches(batches, plan.max_output_rows)?;
    let order_items = plan
        .top_n
        .as_ref()
        .map_or(&[][..], |tn| tn.order_by.as_slice());
    let hidden_count = order_items.len();

    let visible_width = merged.columns.len().saturating_sub(hidden_count);
    let visible_columns: Vec<String> = if hidden_count > 0
        && merged
            .columns
            .iter()
            .skip(visible_width)
            .all(|c| c.starts_with(HIDDEN_SORT_COL_PREFIX))
    {
        merged.columns[..visible_width].to_vec()
    } else if let Some(projs) = &plan.projections {
        projs.iter().map(|p| p.output_name.clone()).collect()
    } else {
        merged.columns.clone()
    };

    let has_hidden_sort =
        hidden_count > 0 && visible_columns.len() + hidden_count == merged.columns.len();
    let decoded = merged.to_value_rows()?;
    let mut pairs: Vec<(Vec<Value>, Vec<Value>)> = Vec::with_capacity(decoded.len());
    for mut row in decoded {
        if has_hidden_sort {
            let sort_keys = row.split_off(visible_columns.len());
            pairs.push((row, sort_keys));
        } else {
            pairs.push((row, Vec::new()));
        }
    }

    if has_hidden_sort && !order_items.is_empty() {
        pairs.sort_by(|a, b| compare_row_with_sort_keys(a, b, order_items));
    }
    let sliced = apply_offset_limit(pairs, plan.top_n.as_ref());
    build_unified_result(
        visible_columns,
        sliced.into_iter().map(|(vis, _)| vis).collect(),
    )
}

fn apply_offset_limit<T>(rows: Vec<T>, top_n: Option<&JoinTopNPlan>) -> Vec<T> {
    let Some(tn) = top_n else {
        return rows;
    };
    let offset = usize::try_from(tn.offset).unwrap_or(usize::MAX);
    let iter = rows.into_iter().skip(offset);
    match tn.limit {
        Some(limit) => {
            let lim = usize::try_from(limit).unwrap_or(usize::MAX);
            iter.take(lim).collect()
        }
        None => iter.collect(),
    }
}

fn build_unified_result(columns: Vec<String>, rows: Vec<Vec<Value>>) -> RedDBResult<UnifiedResult> {
    let schema: Arc<Vec<Arc<str>>> =
        Arc::new(columns.iter().map(|c| Arc::from(c.as_str())).collect());
    let records = rows
        .into_iter()
        .map(|vals| UnifiedRecord::with_schema(Arc::clone(&schema), vals))
        .collect();
    Ok(UnifiedResult {
        columns,
        records,
        ..Default::default()
    })
}

/// Equi-join key pair connecting an already-materialized left-tree column (`alias.col`)
/// with a column on the stage's right input table.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MultiWayStageKey {
    pub left_field: JoinFieldRef,
    pub right_column: String,
}

/// Single incremental join stage beyond stage 0 in a left-deep multi-way distributed join.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiWayJoinStage {
    pub stage_index: usize,
    #[serde(with = "join_type_serde")]
    pub join_type: JoinType,
    pub strategy: JoinStrategy,
    pub right: JoinTableSpec,
    pub equi_keys: Vec<MultiWayStageKey>,
    pub using_columns: Vec<String>,
    pub stage_filter: Option<JoinPredicate>,
    pub left_aliases: Vec<(String, String)>,
}

/// Physical execution plan for a 2..=8 table distributed join query.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MultiWayJoinPlan {
    TwoWay(Box<DistributedJoinPlan>),
    Staged {
        stage0: Box<DistributedJoinPlan>,
        stages: Vec<MultiWayJoinStage>,
        tables: Vec<(String, String)>,
        using_columns: Vec<String>,
        residual_filter: Option<JoinPredicate>,
        projections: Option<Vec<JoinProjectionCol>>,
        agg: Option<JoinAggPlan>,
        top_n: Option<JoinTopNPlan>,
        max_output_rows: usize,
    },
}

/// One node in the distributed EXPLAIN tree produced by [`explain_distributed_join_plan`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributedJoinExplainNode {
    pub op: String,
    pub source: String,
    pub estimated_rows: Option<u64>,
    pub estimated_cost: u64,
    pub depth: usize,
    pub strategy: String,
    pub target_ranges: Vec<u64>,
    pub target_nodes: Vec<String>,
    pub details: String,
}

struct FlattenedJoinStep<'a> {
    join_query: &'a JoinQuery,
    right_table: &'a TableQuery,
}

struct MultiWayIntermediate {
    tables: Vec<(String, String)>,
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
}

struct MultiWayRowView<'a> {
    tables: &'a [(String, String)],
    columns: &'a [String],
    values: &'a [Value],
    using_columns: &'a [String],
}

impl EvalRowView for MultiWayRowView<'_> {
    fn resolve_field(&self, field: &JoinFieldRef) -> RedDBResult<Value> {
        resolve_multiway_field(
            self.tables,
            self.columns,
            Some(self.values),
            self.using_columns,
            field,
        )
    }
}

struct MultiWayStageRowView<'a> {
    left_tables: &'a [(String, String)],
    left_cols: &'a [String],
    left_vals: Option<&'a [Value]>,
    right_table: &'a str,
    right_alias: &'a str,
    right_cols: &'a [String],
    right_vals: Option<&'a [Value]>,
    using_columns: &'a [String],
}

impl EvalRowView for MultiWayStageRowView<'_> {
    fn resolve_field(&self, field: &JoinFieldRef) -> RedDBResult<Value> {
        if !field.table.is_empty() {
            let matches_right = field.table == self.right_alias
                || (field.table == self.right_table
                    && resolve_table_in_scope(self.left_tables, &field.table).is_none());
            if matches_right {
                return Ok(lookup_side_column(
                    self.right_cols,
                    self.right_vals,
                    &field.column,
                ));
            }
            return resolve_multiway_field(
                self.left_tables,
                self.left_cols,
                self.left_vals,
                self.using_columns,
                field,
            );
        }
        let left_matches: Vec<usize> = self
            .left_cols
            .iter()
            .enumerate()
            .filter_map(|(idx, col)| {
                let bare = col.rsplit_once('.').map_or(col.as_str(), |(_, c)| c);
                (bare == field.column).then_some(idx)
            })
            .collect();
        let right_match = self.right_cols.iter().position(|c| c == &field.column);
        let total = left_matches
            .len()
            .saturating_add(usize::from(right_match.is_some()));
        if total == 0 {
            return Ok(Value::Null);
        }
        if total == 1 {
            if let Some(&li) = left_matches.first() {
                return Ok(self
                    .left_vals
                    .and_then(|v| v.get(li))
                    .cloned()
                    .unwrap_or(Value::Null));
            }
            return Ok(right_match
                .and_then(|ri| self.right_vals.and_then(|v| v.get(ri)))
                .cloned()
                .unwrap_or(Value::Null));
        }
        if self.using_columns.contains(&field.column) {
            for li in left_matches {
                let val = self
                    .left_vals
                    .and_then(|v| v.get(li))
                    .cloned()
                    .unwrap_or(Value::Null);
                if !val.is_null() {
                    return Ok(val);
                }
            }
            return Ok(right_match
                .and_then(|ri| self.right_vals.and_then(|v| v.get(ri)))
                .cloned()
                .unwrap_or(Value::Null));
        }
        Err(RedDBError::Query(format!(
            "ambiguous unqualified column '{}'",
            field.column
        )))
    }
}

fn resolve_table_in_scope(tables: &[(String, String)], qualifier: &str) -> Option<usize> {
    if qualifier.is_empty() {
        return None;
    }
    let mut alias_match = None;
    for (idx, (_, alias)) in tables.iter().enumerate() {
        if alias == qualifier {
            if alias_match.is_some() {
                return None;
            }
            alias_match = Some(idx);
        }
    }
    if alias_match.is_some() {
        return alias_match;
    }
    let mut table_match = None;
    for (idx, (table, _)) in tables.iter().enumerate() {
        if table == qualifier {
            if table_match.is_some() {
                return None;
            }
            table_match = Some(idx);
        }
    }
    table_match
}

fn resolve_multiway_field(
    tables: &[(String, String)],
    columns: &[String],
    values: Option<&[Value]>,
    using_columns: &[String],
    field: &JoinFieldRef,
) -> RedDBResult<Value> {
    if !field.table.is_empty() {
        let Some(tidx) = resolve_table_in_scope(tables, &field.table) else {
            return Err(RedDBError::Query(format!(
                "unknown table qualifier '{}' in column '{}'",
                field.table,
                field.display_name()
            )));
        };
        let qualified = format!("{}.{}", tables[tidx].1, field.column);
        return Ok(lookup_side_column(columns, values, &qualified));
    }
    let matches: Vec<usize> = columns
        .iter()
        .enumerate()
        .filter_map(|(idx, col)| {
            let bare = col.rsplit_once('.').map_or(col.as_str(), |(_, c)| c);
            (bare == field.column).then_some(idx)
        })
        .collect();
    match matches.as_slice() {
        [] => Ok(Value::Null),
        [only] => Ok(values
            .and_then(|v| v.get(*only))
            .cloned()
            .unwrap_or(Value::Null)),
        many => {
            if using_columns.contains(&field.column) {
                for &idx in many {
                    let val = values
                        .and_then(|v| v.get(idx))
                        .cloned()
                        .unwrap_or(Value::Null);
                    if !val.is_null() {
                        return Ok(val);
                    }
                }
                return Ok(Value::Null);
            }
            Err(RedDBError::Query(format!(
                "ambiguous unqualified column '{}'",
                field.column
            )))
        }
    }
}

/// Analyze a 2..=8 table [`JoinQuery`] against cluster topology and produce a validated
/// [`MultiWayJoinPlan`]. Two-table joins delegate directly to [`plan_distributed_join`].
pub fn plan_multiway_distributed_join<H: DistributedJoinHost + ?Sized>(
    host: &H,
    query: &JoinQuery,
    config: DistributedJoinConfig,
) -> RedDBResult<MultiWayJoinPlan> {
    let config = config.normalized();
    let (base_tq, steps) = flatten_left_deep_join(query)?;
    if steps.len() == 1 {
        let plan = plan_distributed_join(host, query, config)?;
        return Ok(MultiWayJoinPlan::TwoWay(Box::new(plan)));
    }
    plan_staged_multiway_join(host, query, base_tq, &steps, config)
}

fn flatten_left_deep_join(
    query: &JoinQuery,
) -> RedDBResult<(&TableQuery, Vec<FlattenedJoinStep<'_>>)> {
    let mut steps = Vec::new();
    let mut current: &QueryExpr = query.left.as_ref();
    let outer_right = extract_plain_table_query(query.right.as_ref(), "right")?;
    steps.push(FlattenedJoinStep {
        join_query: query,
        right_table: outer_right,
    });
    while let QueryExpr::Join(inner) = current {
        validate_intermediate_join_node(inner)?;
        if steps.len().saturating_add(2) > MAX_MULTIWAY_JOIN_TABLES {
            return Err(RedDBError::InvalidOperation(format!(
                "distributed join supports at most {MAX_MULTIWAY_JOIN_TABLES} tables"
            )));
        }
        let right_tq = extract_plain_table_query(inner.right.as_ref(), "right")?;
        steps.push(FlattenedJoinStep {
            join_query: inner,
            right_table: right_tq,
        });
        current = inner.left.as_ref();
    }
    let base_tq = extract_plain_table_query(current, "left")?;
    steps.reverse();
    Ok((base_tq, steps))
}

fn validate_intermediate_join_node(query: &JoinQuery) -> RedDBResult<()> {
    if query.lateral {
        return Err(RedDBError::InvalidOperation(
            "distributed join does not support LATERAL joins".into(),
        ));
    }
    if !query.group_by.is_empty()
        || query.having.is_some()
        || !query.order_by.is_empty()
        || query.limit.is_some()
        || query.offset.is_some()
        || query.limit_param.is_some()
        || query.offset_param.is_some()
    {
        return Err(RedDBError::InvalidOperation(
            "distributed multi-way join does not support nested GROUP BY/ORDER BY/LIMIT clauses"
                .into(),
        ));
    }
    if let Some(filter) = effective_join_filter(query) {
        check_filter_supported_for_distributed_join(&filter, 1)?;
    }
    Ok(())
}

fn collect_multiway_tables(
    base_tq: &TableQuery,
    steps: &[FlattenedJoinStep<'_>],
) -> RedDBResult<Vec<(String, String)>> {
    let mut tables = Vec::with_capacity(steps.len().saturating_add(1));
    let mut seen_aliases = BTreeSet::new();
    let base_alias = base_tq.alias.as_deref().unwrap_or(&base_tq.table);
    seen_aliases.insert(base_alias.to_owned());
    tables.push((base_tq.table.clone(), base_alias.to_owned()));
    for step in steps {
        let alias = step
            .right_table
            .alias
            .as_deref()
            .unwrap_or(&step.right_table.table);
        if !seen_aliases.insert(alias.to_owned()) {
            return Err(RedDBError::InvalidOperation(format!(
                "distributed join requires distinct table names or aliases (duplicate '{alias}')"
            )));
        }
        tables.push((step.right_table.table.clone(), alias.to_owned()));
    }
    Ok(tables)
}

fn plan_staged_multiway_join<H: DistributedJoinHost + ?Sized>(
    host: &H,
    outer_query: &JoinQuery,
    base_tq: &TableQuery,
    steps: &[FlattenedJoinStep<'_>],
    config: DistributedJoinConfig,
) -> RedDBResult<MultiWayJoinPlan> {
    validate_join_query_eligibility(outer_query)?;
    let tables = collect_multiway_tables(base_tq, steps)?;

    let mut table_filters: Vec<Option<JoinPredicate>> = Vec::with_capacity(tables.len());
    table_filters.push(lower_table_leaf_filter(base_tq)?);
    for step in steps {
        table_filters.push(lower_table_leaf_filter(step.right_table)?);
    }

    let (equi_keys0, stage0_residual) =
        extract_stage0_keys_and_filters(steps[0].join_query, &tables, &mut table_filters)?;
    let (stage_specs_raw, outer_where_conjuncts) =
        extract_subsequent_stages(steps, &tables, &mut table_filters)?;
    let push_safe = compute_multiway_push_safe(steps);
    let outer_residual = split_multiway_where_predicates(
        outer_where_conjuncts,
        &tables,
        &push_safe,
        &mut table_filters,
    );

    let (projections, mut agg) = plan_projections_and_agg(outer_query)?;
    let top_n = plan_top_n(outer_query, projections.as_deref(), agg.as_mut())?;
    let all_using = collect_all_using_columns(steps);
    let pruned_cols = compute_multiway_pruned_columns(
        &tables,
        &equi_keys0,
        &stage_specs_raw,
        &all_using,
        &table_filters,
        stage0_residual.as_ref(),
        outer_residual.as_ref(),
        projections.as_deref(),
        agg.as_ref(),
        top_n.as_ref(),
    );

    let all_ranges = collect_multiway_table_ranges(host, &tables)?;
    let stage0 = build_multiway_stage0_plan(
        steps[0].join_query.join_type,
        &tables,
        equi_keys0,
        stage0_residual,
        &table_filters,
        &pruned_cols,
        &all_ranges,
        config,
    );
    let stages = build_subsequent_multiway_stages(
        stage_specs_raw,
        &tables,
        &table_filters,
        &pruned_cols,
        &all_ranges,
        config,
    );

    Ok(MultiWayJoinPlan::Staged {
        stage0: Box::new(stage0),
        stages,
        tables,
        using_columns: all_using,
        residual_filter: outer_residual,
        projections,
        agg,
        top_n,
        max_output_rows: config.max_materialized_rows,
    })
}

fn extract_stage0_keys_and_filters(
    step0_query: &JoinQuery,
    tables: &[(String, String)],
    table_filters: &mut [Option<JoinPredicate>],
) -> RedDBResult<(Vec<JoinKeyPair>, Option<JoinPredicate>)> {
    let ctx0 = SideContext {
        left_table: &tables[0].0,
        left_alias: &tables[0].1,
        right_table: &tables[1].0,
        right_alias: &tables[1].1,
    };
    let join_type0 = step0_query.join_type;
    let (mut equi_keys0, conjuncts0) = extract_equi_keys_and_conjuncts(step0_query, &ctx0)?;
    if join_type0 == JoinType::Cross {
        equi_keys0.clear();
    } else if equi_keys0.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "distributed non-CROSS join requires at least one equi-join ON/USING key".into(),
        ));
    }
    let (left_p0, right_p0, stage0_residual) =
        split_where_predicates(conjuncts0, join_type0, &ctx0)?;
    table_filters[0] = combine_optional_and(table_filters[0].take(), left_p0);
    table_filters[1] = combine_optional_and(table_filters[1].take(), right_p0);
    Ok((equi_keys0, stage0_residual))
}

#[allow(clippy::too_many_arguments)]
fn build_multiway_stage0_plan(
    join_type0: JoinType,
    tables: &[(String, String)],
    equi_keys0: Vec<JoinKeyPair>,
    stage0_residual: Option<JoinPredicate>,
    table_filters: &[Option<JoinPredicate>],
    pruned_cols: &[Option<Vec<String>>],
    all_ranges: &[Vec<JoinRangeTarget>],
    config: DistributedJoinConfig,
) -> DistributedJoinPlan {
    let strategy0 = choose_join_strategy(
        &tables[0].0,
        &tables[1].0,
        join_type0,
        &equi_keys0,
        &all_ranges[0],
        &all_ranges[1],
        config,
    );
    DistributedJoinPlan {
        strategy: strategy0,
        join_type: join_type0,
        left: JoinTableSpec {
            table: tables[0].0.clone(),
            alias: tables[0].1.clone(),
            pushed_filter: table_filters[0].clone(),
            required_columns: pruned_cols[0].clone(),
        },
        right: JoinTableSpec {
            table: tables[1].0.clone(),
            alias: tables[1].1.clone(),
            pushed_filter: table_filters[1].clone(),
            required_columns: pruned_cols[1].clone(),
        },
        equi_keys: equi_keys0,
        using_columns: Vec::new(),
        residual_filter: stage0_residual,
        projections: None,
        agg: None,
        top_n: None,
        max_output_rows: config.max_materialized_rows,
    }
}

fn build_subsequent_multiway_stages(
    stage_specs_raw: Vec<RawMultiWayStage>,
    tables: &[(String, String)],
    table_filters: &[Option<JoinPredicate>],
    pruned_cols: &[Option<Vec<String>>],
    all_ranges: &[Vec<JoinRangeTarget>],
    config: DistributedJoinConfig,
) -> Vec<MultiWayJoinStage> {
    let mut stages = Vec::with_capacity(stage_specs_raw.len());
    for raw in stage_specs_raw {
        let tidx = raw.stage_index.saturating_add(1);
        let strategy = choose_multiway_stage_strategy(raw.join_type, &all_ranges[tidx], config);
        stages.push(MultiWayJoinStage {
            stage_index: raw.stage_index,
            join_type: raw.join_type,
            strategy,
            right: JoinTableSpec {
                table: tables[tidx].0.clone(),
                alias: tables[tidx].1.clone(),
                pushed_filter: table_filters[tidx].clone(),
                required_columns: pruned_cols[tidx].clone(),
            },
            equi_keys: raw.equi_keys,
            using_columns: raw.using_columns,
            stage_filter: raw.stage_filter,
            left_aliases: tables[..tidx].to_vec(),
        });
    }
    stages
}

struct RawMultiWayStage {
    stage_index: usize,
    join_type: JoinType,
    equi_keys: Vec<MultiWayStageKey>,
    using_columns: Vec<String>,
    stage_filter: Option<JoinPredicate>,
}

fn extract_subsequent_stages(
    steps: &[FlattenedJoinStep<'_>],
    tables: &[(String, String)],
    table_filters: &mut [Option<JoinPredicate>],
) -> RedDBResult<(Vec<RawMultiWayStage>, Vec<JoinPredicate>)> {
    let last_idx = steps.len().saturating_sub(1);
    let mut raw_stages = Vec::with_capacity(steps.len().saturating_sub(1));
    let mut outer_where = Vec::new();

    for (stage_index, step) in steps.iter().enumerate().skip(1) {
        let tidx = stage_index.saturating_add(1);
        let left_scope = &tables[..tidx];
        let right_pair = &tables[tidx];
        let jt = step.join_query.join_type;
        let (mut equi_keys, remaining) =
            extract_stage_equi_and_conjuncts(step.join_query, left_scope, right_pair)?;
        if jt == JoinType::Cross {
            equi_keys.clear();
        } else if equi_keys.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "distributed non-CROSS join requires at least one equi-join ON/USING key".into(),
            ));
        }
        let stage_filter = if stage_index == last_idx {
            outer_where = remaining;
            None
        } else {
            let mut kept_stage_preds = Vec::new();
            for pred in remaining {
                if jt == JoinType::Inner && predicate_only_touches_table(&pred, tables, tidx) {
                    let pushed = strip_table_qualifier_predicate(pred);
                    table_filters[tidx] =
                        combine_optional_and(table_filters[tidx].take(), Some(pushed));
                } else {
                    kept_stage_preds.push(pred);
                }
            }
            fold_and_predicates(kept_stage_preds)
        };
        raw_stages.push(RawMultiWayStage {
            stage_index,
            join_type: jt,
            equi_keys,
            using_columns: step.join_query.using_columns.clone(),
            stage_filter,
        });
    }
    Ok((raw_stages, outer_where))
}

fn extract_stage_equi_and_conjuncts(
    query: &JoinQuery,
    left_scope: &[(String, String)],
    right_pair: &(String, String),
) -> RedDBResult<(Vec<MultiWayStageKey>, Vec<JoinPredicate>)> {
    let mut keys = Vec::new();
    let mut seen = BTreeSet::new();
    let mut push_key = |key: MultiWayStageKey| {
        let dedup_id = (
            key.left_field.table.clone(),
            key.left_field.column.clone(),
            key.right_column.clone(),
        );
        if seen.insert(dedup_id) {
            keys.push(key);
        }
    };

    if query.join_type != JoinType::Cross {
        if let Some(key) = extract_multiway_condition_pair(
            &query.on.left_field,
            &query.on.right_field,
            left_scope,
            right_pair,
        )? {
            push_key(key);
        }
        for col in &query.using_columns {
            if col.trim().is_empty() {
                return Err(RedDBError::InvalidOperation(
                    "JOIN USING column name must not be empty".into(),
                ));
            }
            push_key(MultiWayStageKey {
                left_field: JoinFieldRef::unqualified(col.clone()),
                right_column: col.clone(),
            });
        }
    }

    let mut remaining = Vec::new();
    if let Some(filter) = effective_join_filter(query) {
        let mut raw_filters = Vec::new();
        flatten_filter_and(&filter, &mut raw_filters, 1)?;
        for f in raw_filters {
            let lowered = lower_filter(&f, 1)?;
            let mut conjuncts = Vec::new();
            flatten_join_predicate_and(lowered, &mut conjuncts);
            for pred in conjuncts {
                if query.join_type == JoinType::Inner {
                    if let Some(key) = try_extract_multiway_equi_pair(&pred, left_scope, right_pair)
                    {
                        push_key(key);
                        continue;
                    }
                }
                remaining.push(pred);
            }
        }
    }
    Ok((keys, remaining))
}

fn resolve_stage_qualifier(
    qualifier: &str,
    left_scope: &[(String, String)],
    right_pair: &(String, String),
) -> Option<Result<usize, ()>> {
    if qualifier.is_empty() {
        return None;
    }
    let left_idx = resolve_table_in_scope(left_scope, qualifier);
    let is_right_alias = qualifier == right_pair.1;
    let is_right_table = qualifier == right_pair.0;
    if is_right_alias && left_idx.is_none() {
        return Some(Err(()));
    }
    if let Some(idx) = left_idx {
        if !is_right_alias {
            return Some(Ok(idx));
        }
        return None;
    }
    if is_right_table {
        return Some(Err(()));
    }
    None
}

fn extract_multiway_condition_pair(
    left_field: &FieldRef,
    right_field: &FieldRef,
    left_scope: &[(String, String)],
    right_pair: &(String, String),
) -> RedDBResult<Option<MultiWayStageKey>> {
    let (lt, lc) = field_ref_table_col(left_field)?;
    let (rt, rc) = field_ref_table_col(right_field)?;
    if lc.is_empty() && rc.is_empty() {
        return Ok(None);
    }
    if lc.is_empty() || rc.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "join ON condition has an empty column name".into(),
        ));
    }
    let l_res = resolve_stage_qualifier(lt, left_scope, right_pair);
    let r_res = resolve_stage_qualifier(rt, left_scope, right_pair);
    match (l_res, r_res) {
        (Some(Ok(li)), Some(Err(()))) | (Some(Ok(li)), None) => Ok(Some(MultiWayStageKey {
            left_field: JoinFieldRef::new(&left_scope[li].1, lc),
            right_column: rc.to_owned(),
        })),
        (None, Some(Err(()))) | (None, None) => Ok(Some(MultiWayStageKey {
            left_field: JoinFieldRef::unqualified(lc),
            right_column: rc.to_owned(),
        })),
        (Some(Err(())), Some(Ok(ri))) | (None, Some(Ok(ri))) => Ok(Some(MultiWayStageKey {
            left_field: JoinFieldRef::new(&left_scope[ri].1, rc),
            right_column: lc.to_owned(),
        })),
        (Some(Err(())), None) => Ok(Some(MultiWayStageKey {
            left_field: JoinFieldRef::unqualified(rc),
            right_column: lc.to_owned(),
        })),
        (Some(Ok(_)), Some(Ok(_))) | (Some(Err(())), Some(Err(()))) => {
            Err(RedDBError::InvalidOperation(
                "join ON condition must reference both left input and right table".into(),
            ))
        }
    }
}

fn try_extract_multiway_equi_pair(
    pred: &JoinPredicate,
    left_scope: &[(String, String)],
    right_pair: &(String, String),
) -> Option<MultiWayStageKey> {
    let JoinPredicate::Compare {
        lhs: JoinValueExpr::Column { field: lf },
        op: CompareOp::Eq,
        rhs: JoinValueExpr::Column { field: rf },
    } = pred
    else {
        return None;
    };
    let l_res = resolve_stage_qualifier(&lf.table, left_scope, right_pair)?;
    let r_res = resolve_stage_qualifier(&rf.table, left_scope, right_pair)?;
    match (l_res, r_res) {
        (Ok(li), Err(())) => Some(MultiWayStageKey {
            left_field: JoinFieldRef::new(&left_scope[li].1, &lf.column),
            right_column: rf.column.clone(),
        }),
        (Err(()), Ok(ri)) => Some(MultiWayStageKey {
            left_field: JoinFieldRef::new(&left_scope[ri].1, &rf.column),
            right_column: lf.column.clone(),
        }),
        _ => None,
    }
}

fn compute_multiway_push_safe(steps: &[FlattenedJoinStep<'_>]) -> Vec<bool> {
    let num_tables = steps.len().saturating_add(1);
    let mut safe = vec![true; num_tables];
    for (table_idx, slot) in safe.iter_mut().enumerate() {
        if table_idx > 0
            && matches!(
                steps[table_idx - 1].join_query.join_type,
                JoinType::LeftOuter | JoinType::FullOuter
            )
        {
            *slot = false;
            continue;
        }
        for later in &steps[table_idx..] {
            if matches!(
                later.join_query.join_type,
                JoinType::RightOuter | JoinType::FullOuter
            ) {
                *slot = false;
                break;
            }
        }
    }
    safe
}

fn predicate_single_table_owner(
    pred: &JoinPredicate,
    tables: &[(String, String)],
) -> Option<usize> {
    let mut owner: Option<usize> = None;
    let mut invalid = false;
    visit_predicate_fields(pred, &mut |field| {
        if invalid {
            return;
        }
        match resolve_table_in_scope(tables, &field.table) {
            Some(idx) => {
                if let Some(prev) = owner {
                    if prev != idx {
                        invalid = true;
                    }
                } else {
                    owner = Some(idx);
                }
            }
            None => invalid = true,
        }
    });
    if invalid {
        None
    } else {
        owner
    }
}

fn predicate_only_touches_table(
    pred: &JoinPredicate,
    tables: &[(String, String)],
    target_idx: usize,
) -> bool {
    predicate_single_table_owner(pred, tables) == Some(target_idx)
}

fn split_multiway_where_predicates(
    conjuncts: Vec<JoinPredicate>,
    tables: &[(String, String)],
    push_safe: &[bool],
    table_filters: &mut [Option<JoinPredicate>],
) -> Option<JoinPredicate> {
    let mut residual = Vec::new();
    for pred in conjuncts {
        if let Some(tidx) = predicate_single_table_owner(&pred, tables) {
            if push_safe.get(tidx).copied().unwrap_or(false) {
                let pushed = strip_table_qualifier_predicate(pred);
                table_filters[tidx] =
                    combine_optional_and(table_filters[tidx].take(), Some(pushed));
                continue;
            }
        }
        residual.push(pred);
    }
    fold_and_predicates(residual)
}

fn collect_all_using_columns(steps: &[FlattenedJoinStep<'_>]) -> Vec<String> {
    let mut out = Vec::new();
    for step in steps {
        for col in &step.join_query.using_columns {
            if !out.contains(col) {
                out.push(col.clone());
            }
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn compute_multiway_pruned_columns(
    tables: &[(String, String)],
    equi_keys0: &[JoinKeyPair],
    raw_stages: &[RawMultiWayStage],
    all_using: &[String],
    table_filters: &[Option<JoinPredicate>],
    stage0_residual: Option<&JoinPredicate>,
    outer_residual: Option<&JoinPredicate>,
    projections: Option<&[JoinProjectionCol]>,
    agg: Option<&JoinAggPlan>,
    top_n: Option<&JoinTopNPlan>,
) -> Vec<Option<Vec<String>>> {
    let num_tables = tables.len();
    if projections.is_none() && agg.is_none() {
        return vec![None; num_tables];
    }
    let mut cols: Vec<BTreeSet<String>> = vec![BTreeSet::new(); num_tables];
    let mut ambiguous = false;

    for pair in equi_keys0 {
        cols[0].insert(pair.left_column.clone());
        cols[1].insert(pair.right_column.clone());
    }
    for (tidx, filter_opt) in table_filters.iter().enumerate() {
        if let Some(pred) = filter_opt {
            visit_predicate_fields(pred, &mut |f| {
                cols[tidx].insert(f.column.clone());
            });
        }
    }

    if let Some(pred) = stage0_residual {
        visit_predicate_fields(pred, &mut |f| {
            record_multiway_field_col(&mut cols, &mut ambiguous, tables, &all_using, f, 2);
        });
    }
    for raw in raw_stages {
        let tidx = raw.stage_index.saturating_add(1);
        for key in &raw.equi_keys {
            record_multiway_field_col(
                &mut cols,
                &mut ambiguous,
                tables,
                &all_using,
                &key.left_field,
                tidx,
            );
            cols[tidx].insert(key.right_column.clone());
        }
        if let Some(pred) = &raw.stage_filter {
            visit_predicate_fields(pred, &mut |f| {
                record_multiway_field_col(
                    &mut cols,
                    &mut ambiguous,
                    tables,
                    &all_using,
                    f,
                    tidx.saturating_add(1),
                );
            });
        }
    }
    if let Some(pred) = outer_residual {
        visit_predicate_fields(pred, &mut |f| {
            record_multiway_field_col(&mut cols, &mut ambiguous, tables, &all_using, f, num_tables);
        });
    }
    record_outer_clause_fields(projections, agg, top_n, &mut |f| {
        record_multiway_field_col(&mut cols, &mut ambiguous, tables, &all_using, f, num_tables);
    });

    if ambiguous {
        return vec![None; num_tables];
    }
    cols.into_iter()
        .map(|set| Some(set.into_iter().collect()))
        .collect()
}

fn record_multiway_field_col(
    cols: &mut [BTreeSet<String>],
    ambiguous: &mut bool,
    tables: &[JoinTableSpec],
    all_using: &BTreeSet<String>,
    field: &JoinFieldRef,
    scope_len: usize,
) {
    if field.table.is_empty() && all_using.contains(&field.column) {
        for set in cols.iter_mut().take(scope_len) {
            set.insert(field.column.clone());
        }
        return;
    }
    match resolve_table_in_scope(&tables[..scope_len], &field.table) {
        Some(tidx) => {
            cols[tidx].insert(field.column.clone());
        }
        None => *ambiguous = true,
    }
}

fn record_outer_clause_fields(
    projections: Option<&[JoinProjectionCol]>,
    agg: Option<&JoinAggPlan>,
    top_n: Option<&JoinTopNPlan>,
    record: &mut impl FnMut(&JoinFieldRef),
) {
    if let Some(projs) = projections {
        for p in projs {
            visit_value_expr_fields(&p.expr, record);
        }
    }
    if let Some(agg_plan) = agg {
        for g in &agg_plan.group_by {
            record(g);
        }
        for item in &agg_plan.aggregates {
            if let Some(input) = &item.input {
                visit_value_expr_fields(input, record);
            }
        }
        if let Some(having) = &agg_plan.having {
            visit_predicate_fields(having, record);
        }
    }
    if let Some(tn) = top_n {
        for order in &tn.order_by {
            visit_value_expr_fields(&order.expr, record);
        }
    }
}

fn collect_multiway_table_ranges<H: DistributedJoinHost + ?Sized>(
    host: &H,
    tables: &[(String, String)],
) -> RedDBResult<Vec<Vec<JoinRangeTarget>>> {
    let mut all = Vec::with_capacity(tables.len());
    for (table, _) in tables {
        let ranges = host.table_ranges(table);
        if ranges.is_empty() {
            return Err(RedDBError::NotFound(format!(
                "no cluster ranges found for join table '{table}'"
            )));
        }
        all.push(ranges);
    }
    Ok(all)
}

fn choose_multiway_stage_strategy(
    join_type: JoinType,
    right_ranges: &[JoinRangeTarget],
    config: DistributedJoinConfig,
) -> JoinStrategy {
    if join_type == JoinType::Cross
        || broadcast_candidate_cost(join_type, right_ranges, config).is_some()
    {
        return JoinStrategy::Broadcast {
            build_side: JoinSide::RightInput,
            max_rows: config.max_broadcast_rows,
            max_bytes: config.max_broadcast_bytes,
        };
    }
    JoinStrategy::HashShuffle {
        num_partitions: config.default_shuffle_partitions,
    }
}

/// Execute a pre-built [`MultiWayJoinPlan`] across cluster nodes.
pub async fn execute_multiway_distributed_join<H: DistributedJoinHost + ?Sized>(
    host: &H,
    plan: &MultiWayJoinPlan,
    config: DistributedJoinConfig,
    metrics: &DistributedJoinMetrics,
) -> RedDBResult<UnifiedResult> {
    match plan {
        MultiWayJoinPlan::TwoWay(inner) => {
            execute_distributed_join_plan(host, inner, config, metrics).await
        }
        MultiWayJoinPlan::Staged {
            stage0,
            stages,
            tables,
            using_columns,
            residual_filter,
            projections,
            agg,
            top_n,
            max_output_rows,
        } => {
            let config = config.normalized();
            metrics.total.fetch_add(1, AtomicOrdering::Relaxed);
            let result = execute_staged_multiway_inner(
                host,
                stage0,
                stages,
                tables,
                using_columns,
                residual_filter.as_ref(),
                projections.as_deref(),
                agg.as_ref(),
                top_n.as_ref(),
                *max_output_rows,
                config,
                metrics,
            )
            .await;
            if result.is_err() {
                metrics.errors_total.fetch_add(1, AtomicOrdering::Relaxed);
            }
            result
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_staged_multiway_inner<H: DistributedJoinHost + ?Sized>(
    host: &H,
    stage0: &DistributedJoinPlan,
    stages: &[MultiWayJoinStage],
    tables: &[(String, String)],
    using_columns: &[String],
    residual_filter: Option<&JoinPredicate>,
    projections: Option<&[JoinProjectionCol]>,
    agg: Option<&JoinAggPlan>,
    top_n: Option<&JoinTopNPlan>,
    max_output_rows: usize,
    config: DistributedJoinConfig,
    metrics: &DistributedJoinMetrics,
) -> RedDBResult<UnifiedResult> {
    let stage0_res = execute_plan_inner(host, stage0, config, metrics).await?;
    let mut intermediate = unified_result_to_intermediate(stage0, stage0_res);
    for stage in stages {
        intermediate = execute_multiway_stage(
            host,
            intermediate,
            stage,
            using_columns,
            max_output_rows,
            config,
            metrics,
        )
        .await?;
    }
    finalize_multiway_result(
        intermediate,
        tables,
        using_columns,
        residual_filter,
        projections,
        agg,
        top_n,
        max_output_rows,
    )
}

fn unified_result_to_intermediate(
    stage0: &DistributedJoinPlan,
    res: UnifiedResult,
) -> MultiWayIntermediate {
    let columns = if !res.columns.is_empty() {
        res.columns
    } else {
        let mut seeded = Vec::new();
        if let Some(cols) = &stage0.left.required_columns {
            for c in cols {
                seeded.push(format!("{}.{c}", stage0.left.alias));
            }
        }
        if let Some(cols) = &stage0.right.required_columns {
            for c in cols {
                seeded.push(format!("{}.{c}", stage0.right.alias));
            }
        }
        seeded
    };
    let mut rows = Vec::with_capacity(res.records.len());
    for rec in res.records {
        let vals = columns
            .iter()
            .map(|c| rec.get(c).cloned().unwrap_or(Value::Null))
            .collect();
        rows.push(vals);
    }
    MultiWayIntermediate {
        tables: vec![
            (stage0.left.table.clone(), stage0.left.alias.clone()),
            (stage0.right.table.clone(), stage0.right.alias.clone()),
        ],
        columns,
        rows,
    }
}

async fn execute_multiway_stage<H: DistributedJoinHost + ?Sized>(
    host: &H,
    left: MultiWayIntermediate,
    stage: &MultiWayJoinStage,
    using_columns: &[String],
    max_output_rows: usize,
    config: DistributedJoinConfig,
    metrics: &DistributedJoinMetrics,
) -> RedDBResult<MultiWayIntermediate> {
    match &stage.strategy {
        JoinStrategy::Broadcast {
            max_rows,
            max_bytes,
            ..
        } => {
            execute_multiway_stage_broadcast(
                host,
                left,
                stage,
                using_columns,
                *max_rows,
                *max_bytes,
                max_output_rows,
                config.default_shuffle_partitions,
                metrics,
            )
            .await
        }
        JoinStrategy::HashShuffle { num_partitions } => {
            metrics
                .hash_shuffle_total
                .fetch_add(1, AtomicOrdering::Relaxed);
            execute_multiway_stage_hash_shuffle(
                host,
                left,
                stage,
                using_columns,
                *num_partitions,
                max_output_rows,
                metrics,
            )
            .await
        }
        JoinStrategy::Colocated { .. } => {
            metrics
                .hash_shuffle_total
                .fetch_add(1, AtomicOrdering::Relaxed);
            execute_multiway_stage_hash_shuffle(
                host,
                left,
                stage,
                using_columns,
                config.default_shuffle_partitions,
                max_output_rows,
                metrics,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_multiway_stage_broadcast<H: DistributedJoinHost + ?Sized>(
    host: &H,
    left: MultiWayIntermediate,
    stage: &MultiWayJoinStage,
    using_columns: &[String],
    max_rows: usize,
    max_bytes: usize,
    max_output_rows: usize,
    fallback_partitions: usize,
    metrics: &DistributedJoinMetrics,
) -> RedDBResult<MultiWayIntermediate> {
    let right_ranges = host.table_ranges(&stage.right.table);
    if right_ranges.is_empty() {
        return Err(RedDBError::NotFound(format!(
            "cluster topology missing ranges for multi-way join table '{}'",
            stage.right.table
        )));
    }
    let mut dispatches = Vec::with_capacity(right_ranges.len());
    for range in &right_ranges {
        let req = DistributedJoinFragmentRequest::ScanRangeSlice {
            table: stage.right.table.clone(),
            range_id: range.range_id,
            ownership_epoch: range.ownership_epoch,
            pushed_filter: stage.right.pushed_filter.clone(),
            required_columns: stage.right.required_columns.clone(),
            shuffle_partitions: None,
            shuffle_key_columns: Vec::new(),
            shuffle_preserve_nulls: false,
            soft_row_limit: Some(max_rows),
            soft_byte_limit: Some(max_bytes),
            max_rows: max_output_rows,
        };
        dispatches.push((range.owner_id.clone(), req));
    }
    let replies = execute_fragments_bounded(host, dispatches).await?;
    let (batches, exceeded, total_rows) =
        collect_broadcast_build_batches(replies, max_rows, max_bytes)?;
    if exceeded {
        if stage.join_type == JoinType::Cross {
            return Err(RedDBError::MaterializationLimitExceeded {
                executor: "distributed_join_cross_broadcast",
                limit: max_rows,
                current: total_rows,
            });
        }
        metrics
            .broadcast_fallback_to_shuffle_total
            .fetch_add(1, AtomicOrdering::Relaxed);
        metrics
            .hash_shuffle_total
            .fetch_add(1, AtomicOrdering::Relaxed);
        return execute_multiway_stage_hash_shuffle(
            host,
            left,
            stage,
            using_columns,
            fallback_partitions,
            max_output_rows,
            metrics,
        )
        .await;
    }
    let right_batch = merge_wire_row_batches(batches, max_rows)?;
    metrics
        .broadcast_total
        .fetch_add(1, AtomicOrdering::Relaxed);
    let right_rows = right_batch.to_value_rows()?;
    join_multiway_intermediate_local(
        left,
        stage,
        &right_batch.columns,
        &right_rows,
        using_columns,
        max_output_rows,
    )
}

async fn execute_multiway_stage_hash_shuffle<H: DistributedJoinHost + ?Sized>(
    host: &H,
    left: MultiWayIntermediate,
    stage: &MultiWayJoinStage,
    using_columns: &[String],
    num_partitions: usize,
    max_output_rows: usize,
    metrics: &DistributedJoinMetrics,
) -> RedDBResult<MultiWayIntermediate> {
    if stage.join_type == JoinType::Cross || stage.equi_keys.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "hash-shuffle join stage requires at least one equi-join key pair".into(),
        ));
    }
    let num_partitions = num_partitions.clamp(1, MAX_SHUFFLE_PARTITIONS);
    let right_ranges = host.table_ranges(&stage.right.table);
    if right_ranges.is_empty() {
        return Err(RedDBError::NotFound(format!(
            "cluster topology missing ranges for multi-way shuffle table '{}'",
            stage.right.table
        )));
    }
    let right_key_cols: Vec<String> = stage
        .equi_keys
        .iter()
        .map(|k| k.right_column.clone())
        .collect();
    let preserve_right_nulls =
        matches!(stage.join_type, JoinType::RightOuter | JoinType::FullOuter);
    let mut scan_dispatches = Vec::with_capacity(right_ranges.len());
    for range in &right_ranges {
        let req = DistributedJoinFragmentRequest::ScanRangeSlice {
            table: stage.right.table.clone(),
            range_id: range.range_id,
            ownership_epoch: range.ownership_epoch,
            pushed_filter: stage.right.pushed_filter.clone(),
            required_columns: stage.right.required_columns.clone(),
            shuffle_partitions: Some(num_partitions),
            shuffle_key_columns: right_key_cols.clone(),
            shuffle_preserve_nulls: preserve_right_nulls,
            soft_row_limit: None,
            soft_byte_limit: None,
            max_rows: max_output_rows,
        };
        scan_dispatches.push((range.owner_id.clone(), req));
    }
    let right_replies = execute_fragments_bounded(host, scan_dispatches).await?;
    let (right_cols, right_buckets, right_shuffled) =
        collect_shuffled_side(right_replies, num_partitions, max_output_rows)?;

    let (left_buckets, left_shuffled) =
        partition_multiway_intermediate(&left, stage, using_columns, num_partitions)?;
    let total_shuffled =
        u64::try_from(left_shuffled.saturating_add(right_shuffled)).unwrap_or(u64::MAX);
    metrics
        .rows_shuffled_total
        .fetch_add(total_shuffled, AtomicOrdering::Relaxed);

    if stage.stage_filter.is_none() && !left.columns.is_empty() && !right_cols.is_empty() {
        if let Some(resolved_keys) = resolve_stage_keys_to_left_columns(&left, stage) {
            return dispatch_multiway_shuffle_partitions(
                host,
                left,
                stage,
                &resolved_keys,
                num_partitions,
                &left_buckets,
                &right_cols,
                &right_buckets,
                max_output_rows,
            )
            .await;
        }
    }

    execute_multiway_shuffle_partitions_local(
        left,
        stage,
        using_columns,
        num_partitions,
        left_buckets,
        &right_cols,
        right_buckets,
        max_output_rows,
    )
}

fn partition_multiway_intermediate(
    left: &MultiWayIntermediate,
    stage: &MultiWayJoinStage,
    using_columns: &[String],
    num_partitions: usize,
) -> RedDBResult<(BTreeMap<usize, Vec<Vec<Value>>>, usize)> {
    let preserve_left_nulls = matches!(stage.join_type, JoinType::LeftOuter | JoinType::FullOuter);
    let mut buckets: BTreeMap<usize, Vec<Vec<Value>>> = BTreeMap::new();
    let mut total_rows = 0usize;
    let mut key_vals = Vec::with_capacity(stage.equi_keys.len());

    for row in &left.rows {
        let view = MultiWayRowView {
            tables: &left.tables,
            columns: &left.columns,
            values: row,
            using_columns,
        };
        key_vals.clear();
        for key in &stage.equi_keys {
            key_vals.push(view.resolve_field(&key.left_field)?);
        }
        let partition = match shuffle_partition_for_keys(&key_vals, num_partitions) {
            Some(p) => p,
            None if preserve_left_nulls => 0,
            None => continue,
        };
        buckets.entry(partition).or_default().push(row.clone());
        total_rows = total_rows.saturating_add(1);
    }
    Ok((buckets, total_rows))
}

fn resolve_stage_keys_to_left_columns(
    left: &MultiWayIntermediate,
    stage: &MultiWayJoinStage,
) -> Option<Vec<JoinKeyPair>> {
    let mut out = Vec::with_capacity(stage.equi_keys.len());
    for key in &stage.equi_keys {
        let col_name = if !key.left_field.table.is_empty() {
            let tidx = resolve_table_in_scope(&left.tables, &key.left_field.table)?;
            let qualified = format!("{}.{}", left.tables[tidx].1, key.left_field.column);
            left.columns.iter().find(|c| **c == qualified)?.clone()
        } else {
            let mut matches = left.columns.iter().filter(|col| {
                col.rsplit_once('.').map_or(col.as_str(), |(_, c)| c) == key.left_field.column
            });
            let first = matches.next()?;
            if matches.next().is_some() {
                return None;
            }
            first.clone()
        };
        out.push(JoinKeyPair {
            left_column: col_name,
            right_column: key.right_column.clone(),
        });
    }
    Some(out)
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_multiway_shuffle_partitions<H: DistributedJoinHost + ?Sized>(
    host: &H,
    left: MultiWayIntermediate,
    stage: &MultiWayJoinStage,
    resolved_keys: &[JoinKeyPair],
    num_partitions: usize,
    left_buckets: &BTreeMap<usize, Vec<Vec<Value>>>,
    right_cols: &[String],
    right_buckets: &BTreeMap<usize, WireRowBatch>,
    max_output_rows: usize,
) -> RedDBResult<MultiWayIntermediate> {
    let dispatches = build_multiway_shuffle_dispatches(
        &sorted_worker_node_ids(host),
        &left.columns,
        stage,
        resolved_keys,
        num_partitions,
        left_buckets,
        right_cols,
        right_buckets,
        max_output_rows,
    );
    let mut next_tables = left.tables;
    next_tables.push((stage.right.table.clone(), stage.right.alias.clone()));
    if dispatches.is_empty() {
        let mut columns = left.columns;
        for c in right_cols {
            columns.push(format!("{}.{c}", stage.right.alias));
        }
        return Ok(MultiWayIntermediate {
            tables: next_tables,
            columns,
            rows: Vec::new(),
        });
    }
    let replies = execute_fragments_bounded(host, dispatches).await?;
    merge_multiway_shuffle_replies(next_tables, replies, max_output_rows)
}

#[allow(clippy::too_many_arguments)]
fn build_multiway_shuffle_dispatches(
    worker_nodes: &[String],
    left_columns: &[String],
    stage: &MultiWayJoinStage,
    resolved_keys: &[JoinKeyPair],
    num_partitions: usize,
    left_buckets: &BTreeMap<usize, Vec<Vec<Value>>>,
    right_cols: &[String],
    right_buckets: &BTreeMap<usize, WireRowBatch>,
    max_output_rows: usize,
) -> Vec<(String, DistributedJoinFragmentRequest)> {
    let slice = JoinSliceSpec {
        join_type: stage.join_type,
        left_table: MULTIWAY_LEFT_SYNTH_ALIAS.to_owned(),
        left_alias: MULTIWAY_LEFT_SYNTH_ALIAS.to_owned(),
        right_table: stage.right.table.clone(),
        right_alias: stage.right.alias.clone(),
        equi_keys: resolved_keys.to_vec(),
        using_columns: Vec::new(),
        residual_filter: None,
        projections: None,
        agg: None,
        top_n: None,
        max_output_rows,
    };
    let mut dispatches = Vec::new();
    for partition_id in 0..num_partitions {
        let left_rows = left_buckets
            .get(&partition_id)
            .map_or(&[][..], Vec::as_slice);
        let right_batch = right_buckets
            .get(&partition_id)
            .cloned()
            .unwrap_or_else(|| WireRowBatch::new(right_cols.to_vec(), Vec::new()));
        let active = match stage.join_type {
            JoinType::Inner => !left_rows.is_empty() && !right_batch.rows.is_empty(),
            JoinType::LeftOuter => !left_rows.is_empty(),
            JoinType::RightOuter => !right_batch.rows.is_empty(),
            JoinType::FullOuter => !left_rows.is_empty() || !right_batch.rows.is_empty(),
            JoinType::Cross => false,
        };
        if !active {
            continue;
        }
        let left_batch = WireRowBatch::from_value_rows(left_columns.to_vec(), left_rows);
        let target_node = worker_nodes[partition_id % worker_nodes.len()].clone();
        dispatches.push((
            target_node,
            DistributedJoinFragmentRequest::ExecuteShufflePartition {
                partition_id,
                left_batch,
                right_batch,
                slice: Box::new(slice.clone()),
            },
        ));
    }
    dispatches
}

fn merge_multiway_shuffle_replies(
    next_tables: Vec<(String, String)>,
    replies: Vec<DistributedJoinFragmentReply>,
    max_output_rows: usize,
) -> RedDBResult<MultiWayIntermediate> {
    let mut batches = Vec::with_capacity(replies.len());
    for reply in replies {
        let DistributedJoinFragmentReply::Rows { batch, .. } = reply else {
            return Err(RedDBError::InvalidOperation(
                "expected Rows reply for multi-way shuffle stage".into(),
            ));
        };
        batches.push(batch);
    }
    let merged = merge_wire_row_batches(batches, max_output_rows)?;
    let prefix = format!("{MULTIWAY_LEFT_SYNTH_ALIAS}.");
    let columns = merged
        .columns
        .iter()
        .map(|col| col.strip_prefix(&prefix).unwrap_or(col).to_owned())
        .collect();
    let rows = merged.to_value_rows()?;
    Ok(MultiWayIntermediate {
        tables: next_tables,
        columns,
        rows,
    })
}

#[allow(clippy::too_many_arguments)]
fn execute_multiway_shuffle_partitions_local(
    left: MultiWayIntermediate,
    stage: &MultiWayJoinStage,
    using_columns: &[String],
    num_partitions: usize,
    mut left_buckets: BTreeMap<usize, Vec<Vec<Value>>>,
    right_cols: &[String],
    mut right_buckets: BTreeMap<usize, WireRowBatch>,
    max_output_rows: usize,
) -> RedDBResult<MultiWayIntermediate> {
    let mut out_cols = left.columns.clone();
    for c in right_cols {
        out_cols.push(format!("{}.{c}", stage.right.alias));
    }
    let mut out_rows = Vec::new();
    for partition_id in 0..num_partitions {
        let l_rows = left_buckets.remove(&partition_id).unwrap_or_default();
        let r_rows = match right_buckets.remove(&partition_id) {
            Some(batch) => batch.to_value_rows()?,
            None => Vec::new(),
        };
        if l_rows.is_empty() && r_rows.is_empty() {
            continue;
        }
        run_multiway_stage_hash_join_into(
            &left.tables,
            &left.columns,
            &l_rows,
            stage,
            right_cols,
            &r_rows,
            using_columns,
            max_output_rows,
            &mut out_rows,
        )?;
    }
    let mut next_tables = left.tables;
    next_tables.push((stage.right.table.clone(), stage.right.alias.clone()));
    Ok(MultiWayIntermediate {
        tables: next_tables,
        columns: out_cols,
        rows: out_rows,
    })
}

fn join_multiway_intermediate_local(
    left: MultiWayIntermediate,
    stage: &MultiWayJoinStage,
    right_cols: &[String],
    right_rows: &[Vec<Value>],
    using_columns: &[String],
    max_output_rows: usize,
) -> RedDBResult<MultiWayIntermediate> {
    let mut out_cols = left.columns.clone();
    for c in right_cols {
        out_cols.push(format!("{}.{c}", stage.right.alias));
    }
    let mut out_rows = Vec::new();
    if stage.join_type == JoinType::Cross {
        for l_row in &left.rows {
            for r_row in right_rows {
                let view = MultiWayStageRowView {
                    left_tables: &left.tables,
                    left_cols: &left.columns,
                    left_vals: Some(l_row.as_slice()),
                    right_table: &stage.right.table,
                    right_alias: &stage.right.alias,
                    right_cols,
                    right_vals: Some(r_row.as_slice()),
                    using_columns,
                };
                if accept_stage_filter(stage.stage_filter.as_ref(), &view)? {
                    push_combined_multiway_row(
                        &mut out_rows,
                        left.columns.len(),
                        Some(l_row.as_slice()),
                        right_cols.len(),
                        Some(r_row.as_slice()),
                        max_output_rows,
                    )?;
                }
            }
        }
    } else {
        run_multiway_stage_hash_join_into(
            &left.tables,
            &left.columns,
            &left.rows,
            stage,
            right_cols,
            right_rows,
            using_columns,
            max_output_rows,
            &mut out_rows,
        )?;
    }
    let mut next_tables = left.tables;
    next_tables.push((stage.right.table.clone(), stage.right.alias.clone()));
    Ok(MultiWayIntermediate {
        tables: next_tables,
        columns: out_cols,
        rows: out_rows,
    })
}

#[allow(clippy::too_many_arguments)]
fn run_multiway_stage_hash_join_into(
    left_tables: &[(String, String)],
    left_cols: &[String],
    left_rows: &[Vec<Value>],
    stage: &MultiWayJoinStage,
    right_cols: &[String],
    right_rows: &[Vec<Value>],
    using_columns: &[String],
    max_output_rows: usize,
    out_rows: &mut Vec<Vec<Value>>,
) -> RedDBResult<()> {
    let right_index = build_multiway_right_index(stage, right_cols, right_rows);
    let track_right = matches!(stage.join_type, JoinType::RightOuter | JoinType::FullOuter);
    let emit_left = matches!(stage.join_type, JoinType::LeftOuter | JoinType::FullOuter);
    let mut right_matched = if track_right {
        vec![false; right_rows.len()]
    } else {
        Vec::new()
    };
    let mut key_buf = Vec::new();
    let mut key_vals = Vec::with_capacity(stage.equi_keys.len());

    for l_row in left_rows {
        let left_view = MultiWayRowView {
            tables: left_tables,
            columns: left_cols,
            values: l_row,
            using_columns,
        };
        key_vals.clear();
        for k in &stage.equi_keys {
            key_vals.push(left_view.resolve_field(&k.left_field)?);
        }
        let mut matched_any = false;
        if encode_non_null_join_key_tuple(&key_vals, &mut key_buf) {
            if let Some(candidates) = right_index.get(&key_buf) {
                for &r_idx in candidates {
                    let view = MultiWayStageRowView {
                        left_tables,
                        left_cols,
                        left_vals: Some(l_row.as_slice()),
                        right_table: &stage.right.table,
                        right_alias: &stage.right.alias,
                        right_cols,
                        right_vals: Some(right_rows[r_idx].as_slice()),
                        using_columns,
                    };
                    if !accept_stage_filter(stage.stage_filter.as_ref(), &view)? {
                        continue;
                    }
                    matched_any = true;
                    if track_right {
                        right_matched[r_idx] = true;
                    }
                    push_combined_multiway_row(
                        out_rows,
                        left_cols.len(),
                        Some(l_row.as_slice()),
                        right_cols.len(),
                        Some(right_rows[r_idx].as_slice()),
                        max_output_rows,
                    )?;
                }
            }
        }
        if !matched_any && emit_left {
            push_combined_multiway_row(
                out_rows,
                left_cols.len(),
                Some(l_row.as_slice()),
                right_cols.len(),
                None,
                max_output_rows,
            )?;
        }
    }

    if track_right {
        emit_unmatched_multiway_right(
            left_cols.len(),
            right_cols.len(),
            right_rows,
            &right_matched,
            max_output_rows,
            out_rows,
        )?;
    }
    Ok(())
}

fn build_multiway_right_index(
    stage: &MultiWayJoinStage,
    right_cols: &[String],
    right_rows: &[Vec<Value>],
) -> HashMap<Vec<u8>, Vec<usize>> {
    let right_key_idx: Vec<Option<usize>> = stage
        .equi_keys
        .iter()
        .map(|k| right_cols.iter().position(|c| c == &k.right_column))
        .collect();
    let mut right_index: HashMap<Vec<u8>, Vec<usize>> = HashMap::with_capacity(right_rows.len());
    let mut key_buf = Vec::new();
    let mut key_vals = Vec::with_capacity(stage.equi_keys.len());
    for (r_idx, r_row) in right_rows.iter().enumerate() {
        extract_row_key_values(r_row, &right_key_idx, &mut key_vals);
        if encode_non_null_join_key_tuple(&key_vals, &mut key_buf) {
            right_index.entry(key_buf.clone()).or_default().push(r_idx);
        }
    }
    right_index
}

fn emit_unmatched_multiway_right(
    left_width: usize,
    right_width: usize,
    right_rows: &[Vec<Value>],
    right_matched: &[bool],
    max_output_rows: usize,
    out_rows: &mut Vec<Vec<Value>>,
) -> RedDBResult<()> {
    for (r_idx, r_row) in right_rows.iter().enumerate() {
        if !right_matched[r_idx] {
            push_combined_multiway_row(
                out_rows,
                left_width,
                None,
                right_width,
                Some(r_row.as_slice()),
                max_output_rows,
            )?;
        }
    }
    Ok(())
}

fn accept_stage_filter(
    filter: Option<&JoinPredicate>,
    view: &dyn EvalRowView,
) -> RedDBResult<bool> {
    match filter {
        Some(pred) => eval_predicate_truthy(pred, view),
        None => Ok(true),
    }
}

fn push_combined_multiway_row(
    out_rows: &mut Vec<Vec<Value>>,
    left_width: usize,
    left_vals: Option<&[Value]>,
    right_width: usize,
    right_vals: Option<&[Value]>,
    max_output_rows: usize,
) -> RedDBResult<()> {
    if out_rows.len() >= max_output_rows {
        return Err(RedDBError::MaterializationLimitExceeded {
            executor: "distributed_join",
            limit: max_output_rows,
            current: out_rows.len().saturating_add(1),
        });
    }
    let mut combined = Vec::with_capacity(left_width.saturating_add(right_width));
    append_side_values(&mut combined, left_width, left_vals);
    append_side_values(&mut combined, right_width, right_vals);
    out_rows.push(combined);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn finalize_multiway_result(
    intermediate: MultiWayIntermediate,
    tables: &[(String, String)],
    using_columns: &[String],
    residual_filter: Option<&JoinPredicate>,
    projections: Option<&[JoinProjectionCol]>,
    agg: Option<&JoinAggPlan>,
    top_n: Option<&JoinTopNPlan>,
    max_output_rows: usize,
) -> RedDBResult<UnifiedResult> {
    let mut accepted: Vec<Vec<Value>> = Vec::with_capacity(intermediate.rows.len());
    for row in intermediate.rows {
        if let Some(pred) = residual_filter {
            let view = MultiWayRowView {
                tables,
                columns: &intermediate.columns,
                values: &row,
                using_columns,
            };
            if !eval_predicate_truthy(pred, &view)? {
                continue;
            }
        }
        accepted.push(row);
    }

    if let Some(agg_plan) = agg {
        return finalize_multiway_agg(
            tables,
            &intermediate.columns,
            &accepted,
            using_columns,
            agg_plan,
            top_n,
            max_output_rows,
        );
    }

    let order_items = top_n.map_or(&[][..], |tn| tn.order_by.as_slice());
    let out_columns: Vec<String> = match projections {
        Some(projs) => projs.iter().map(|p| p.output_name.clone()).collect(),
        None => intermediate.columns.clone(),
    };
    let mut pairs: Vec<(Vec<Value>, Vec<Value>)> = Vec::with_capacity(accepted.len());
    for row in &accepted {
        let view = MultiWayRowView {
            tables,
            columns: &intermediate.columns,
            values: row,
            using_columns,
        };
        let visible = match projections {
            Some(projs) => {
                let mut vals = Vec::with_capacity(projs.len());
                for proj in projs {
                    vals.push(eval_value_expr(&proj.expr, &view)?);
                }
                vals
            }
            None => row.clone(),
        };
        let mut sort_keys = Vec::with_capacity(order_items.len());
        for item in order_items {
            sort_keys.push(eval_value_expr(&item.expr, &view)?);
        }
        pairs.push((visible, sort_keys));
    }
    if !order_items.is_empty() {
        pairs.sort_by(|a, b| compare_row_with_sort_keys(a, b, order_items));
    }
    let sliced = apply_offset_limit(pairs, top_n);
    build_unified_result(
        out_columns,
        sliced.into_iter().map(|(vis, _)| vis).collect(),
    )
}

fn finalize_multiway_agg(
    tables: &[(String, String)],
    columns: &[String],
    rows: &[Vec<Value>],
    using_columns: &[String],
    agg_plan: &JoinAggPlan,
    top_n: Option<&JoinTopNPlan>,
    max_groups: usize,
) -> RedDBResult<UnifiedResult> {
    let mut groups: BTreeMap<Vec<u8>, (Vec<Value>, Vec<PartialAggState>)> = BTreeMap::new();
    for row in rows {
        let view = MultiWayRowView {
            tables,
            columns,
            values: row,
            using_columns,
        };
        let mut gvals = Vec::with_capacity(agg_plan.group_by.len());
        for gf in &agg_plan.group_by {
            gvals.push(view.resolve_field(gf)?);
        }
        let gkey = encode_group_key_tuple(&gvals);
        let is_new = !groups.contains_key(&gkey);
        if is_new && groups.len() >= max_groups {
            return Err(RedDBError::MaterializationLimitExceeded {
                executor: "distributed_join_agg",
                limit: max_groups,
                current: groups.len().saturating_add(1),
            });
        }
        let (_, states) = groups.entry(gkey).or_insert_with(|| {
            let init = agg_plan
                .aggregates
                .iter()
                .map(|item| PartialAggState::initial(item.func))
                .collect();
            (gvals, init)
        });
        for (item, state) in agg_plan.aggregates.iter().zip(states.iter_mut()) {
            let input_val = match &item.input {
                Some(expr) => eval_value_expr(expr, &view)?,
                None => Value::Null,
            };
            state.observe(item.func, &input_val)?;
        }
    }
    let batch = PartialAggBatch {
        groups: groups
            .into_values()
            .map(|(vals, states)| PartialAggGroup {
                group_values: vals.iter().map(WireJoinValue::from_value).collect(),
                states,
            })
            .collect(),
    };
    finalize_coordinator_partial_agg(
        agg_plan,
        top_n,
        max_groups,
        vec![DistributedJoinFragmentReply::PartialAgg { batch }],
    )
}

/// Produce a deterministic top-down distributed EXPLAIN tree for a 2-way or multi-way
/// [`MultiWayJoinPlan`] without executing any cluster RPCs.
pub fn explain_distributed_join_plan<H: DistributedJoinHost + ?Sized>(
    host: &H,
    plan: &MultiWayJoinPlan,
) -> Vec<DistributedJoinExplainNode> {
    let mut nodes = Vec::new();
    match plan {
        MultiWayJoinPlan::TwoWay(inner) => {
            emit_twoway_explain_nodes(host, inner, 0, true, &mut nodes);
        }
        MultiWayJoinPlan::Staged {
            stage0,
            stages,
            tables,
            residual_filter,
            agg,
            top_n,
            ..
        } => {
            let mut depth = 0usize;
            if let Some(tn) = top_n {
                nodes.push(explain_topn_node(tn, depth, false));
                depth = depth.saturating_add(1);
            }
            if let Some(agg_plan) = agg {
                nodes.push(explain_agg_node(agg_plan, depth, false));
                depth = depth.saturating_add(1);
            }
            if residual_filter.is_some() {
                nodes.push(DistributedJoinExplainNode {
                    op: "DistributedFilter".to_owned(),
                    source: tables
                        .iter()
                        .map(|(_, alias)| alias.as_str())
                        .collect::<Vec<_>>()
                        .join(","),
                    estimated_rows: None,
                    estimated_cost: 10,
                    depth,
                    strategy: "post_join_residual_filter".to_owned(),
                    target_ranges: Vec::new(),
                    target_nodes: vec![host.local_node_id().to_owned()],
                    details: "residual_where=true".to_owned(),
                });
                depth = depth.saturating_add(1);
            }
            for stage in stages.iter().rev() {
                emit_multiway_stage_explain(host, stage, depth, &mut nodes);
                depth = depth.saturating_add(1);
            }
            emit_twoway_explain_nodes(host, stage0, depth, false, &mut nodes);
        }
    }
    nodes
}

fn emit_multiway_stage_explain<H: DistributedJoinHost + ?Sized>(
    host: &H,
    stage: &MultiWayJoinStage,
    depth: usize,
    out: &mut Vec<DistributedJoinExplainNode>,
) {
    let right_ranges = host.table_ranges(&stage.right.table);
    let (r_ids, r_nodes, r_rows) = summarize_ranges(&right_ranges);
    let keys_desc = stage
        .equi_keys
        .iter()
        .map(|k| {
            format!(
                "{}={}.{}",
                k.left_field.display_name(),
                stage.right.alias,
                k.right_column
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    out.push(DistributedJoinExplainNode {
        op: "DistributedJoinStage".to_owned(),
        source: format!(
            "stage_{} {} {}",
            stage.stage_index,
            join_type_label(stage.join_type),
            stage.right.alias
        ),
        estimated_rows: r_rows,
        estimated_cost: strategy_cost_estimate(&stage.strategy, r_ids.len()),
        depth,
        strategy: strategy_label(&stage.strategy).to_owned(),
        target_ranges: r_ids,
        target_nodes: r_nodes,
        details: format!(
            "stage={} join={} {} keys=[{}] stage_filter={}",
            stage.stage_index,
            join_type_label(stage.join_type),
            strategy_details(&stage.strategy),
            keys_desc,
            stage.stage_filter.is_some()
        ),
    });
    out.push(explain_range_scan_node(
        &stage.right,
        &right_ranges,
        depth.saturating_add(1),
        &stage.strategy,
        JoinSide::RightInput,
    ));
}

fn emit_twoway_explain_nodes<H: DistributedJoinHost + ?Sized>(
    host: &H,
    plan: &DistributedJoinPlan,
    mut depth: usize,
    include_outer_ops: bool,
    out: &mut Vec<DistributedJoinExplainNode>,
) {
    if include_outer_ops {
        if let Some(tn) = &plan.top_n {
            let pushdown = plan.agg.is_none() && tn.limit.is_some();
            out.push(explain_topn_node(tn, depth, pushdown));
            depth = depth.saturating_add(1);
        }
        if let Some(agg_plan) = &plan.agg {
            out.push(explain_agg_node(agg_plan, depth, true));
            depth = depth.saturating_add(1);
        }
    }
    let left_ranges = host.table_ranges(&plan.left.table);
    let right_ranges = host.table_ranges(&plan.right.table);
    let (l_ids, l_nodes, l_rows) = summarize_ranges(&left_ranges);
    let (r_ids, r_nodes, r_rows) = summarize_ranges(&right_ranges);
    let mut all_ranges: BTreeSet<u64> = l_ids.into_iter().collect();
    all_ranges.extend(r_ids);
    let mut all_nodes: BTreeSet<String> = l_nodes.into_iter().collect();
    all_nodes.extend(r_nodes);
    let est_rows = match (l_rows, r_rows) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) | (None, Some(a)) => Some(a),
        (None, None) => None,
    };
    let keys_desc = plan
        .equi_keys
        .iter()
        .map(|k| {
            format!(
                "{}.{}={}.{}",
                plan.left.alias, k.left_column, plan.right.alias, k.right_column
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    out.push(DistributedJoinExplainNode {
        op: "DistributedJoinStage".to_owned(),
        source: format!(
            "{} {} {}",
            plan.left.alias,
            join_type_label(plan.join_type),
            plan.right.alias
        ),
        estimated_rows: est_rows,
        estimated_cost: strategy_cost_estimate(&plan.strategy, all_ranges.len()),
        depth,
        strategy: strategy_label(&plan.strategy).to_owned(),
        target_ranges: all_ranges.into_iter().collect(),
        target_nodes: all_nodes.into_iter().collect(),
        details: format!(
            "stage=0 join={} {} keys=[{}] residual_filter={}",
            join_type_label(plan.join_type),
            strategy_details(&plan.strategy),
            keys_desc,
            plan.residual_filter.is_some()
        ),
    });
    let leaf_depth = depth.saturating_add(1);
    out.push(explain_range_scan_node(
        &plan.left,
        &left_ranges,
        leaf_depth,
        &plan.strategy,
        JoinSide::LeftInput,
    ));
    out.push(explain_range_scan_node(
        &plan.right,
        &right_ranges,
        leaf_depth,
        &plan.strategy,
        JoinSide::RightInput,
    ));
}

fn explain_range_scan_node(
    spec: &JoinTableSpec,
    ranges: &[JoinRangeTarget],
    depth: usize,
    strategy: &JoinStrategy,
    side: JoinSide,
) -> DistributedJoinExplainNode {
    let (range_ids, node_ids, est_rows) = summarize_ranges(ranges);
    let scan_strategy = match strategy {
        JoinStrategy::Colocated { .. } => "colocated_range_scan",
        JoinStrategy::Broadcast { build_side, .. } => {
            if *build_side == side {
                "broadcast_build_scan"
            } else {
                "broadcast_probe_scan"
            }
        }
        JoinStrategy::HashShuffle { .. } => "shuffle_range_scan",
    };
    let pruned_desc = match &spec.required_columns {
        Some(cols) => format!("[{}]", cols.join(",")),
        None => "all".to_owned(),
    };
    let source = if spec.table == spec.alias {
        spec.table.clone()
    } else {
        format!("{} AS {}", spec.table, spec.alias)
    };
    DistributedJoinExplainNode {
        op: "DistributedRangeScan".to_owned(),
        source,
        estimated_rows: est_rows,
        estimated_cost: u64::try_from(range_ids.len().max(1))
            .unwrap_or(1)
            .saturating_mul(10),
        depth,
        strategy: scan_strategy.to_owned(),
        target_ranges: range_ids,
        target_nodes: node_ids,
        details: format!(
            "ranges={} pushed_filter={} pruned_columns={pruned_desc}",
            ranges.len(),
            spec.pushed_filter.is_some()
        ),
    }
}

fn explain_agg_node(
    agg: &JoinAggPlan,
    depth: usize,
    pushed_down: bool,
) -> DistributedJoinExplainNode {
    let groups = agg
        .group_by
        .iter()
        .map(JoinFieldRef::display_name)
        .collect::<Vec<_>>()
        .join(",");
    let aggs = agg
        .aggregates
        .iter()
        .map(|a| a.output_name.as_str())
        .collect::<Vec<_>>()
        .join(",");
    DistributedJoinExplainNode {
        op: if pushed_down {
            "PartialAggregatePushdown".to_owned()
        } else {
            "DistributedAggregate".to_owned()
        },
        source: String::new(),
        estimated_rows: None,
        estimated_cost: 25,
        depth,
        strategy: if pushed_down {
            "worker_partial_agg".to_owned()
        } else {
            "coordinator_agg".to_owned()
        },
        target_ranges: Vec::new(),
        target_nodes: Vec::new(),
        details: format!(
            "group_by=[{groups}] aggregates=[{aggs}] having={}",
            agg.having.is_some()
        ),
    }
}

fn explain_topn_node(
    top_n: &JoinTopNPlan,
    depth: usize,
    pushed_down: bool,
) -> DistributedJoinExplainNode {
    DistributedJoinExplainNode {
        op: if pushed_down {
            "TopNPushdown".to_owned()
        } else {
            "DistributedTopN".to_owned()
        },
        source: String::new(),
        estimated_rows: top_n.limit,
        estimated_cost: 15,
        depth,
        strategy: if pushed_down {
            "worker_topn_merge".to_owned()
        } else {
            "coordinator_sort_limit".to_owned()
        },
        target_ranges: Vec::new(),
        target_nodes: Vec::new(),
        details: format!(
            "order_keys={} limit={:?} offset={}",
            top_n.order_by.len(),
            top_n.limit,
            top_n.offset
        ),
    }
}

fn summarize_ranges(ranges: &[JoinRangeTarget]) -> (Vec<u64>, Vec<String>, Option<u64>) {
    let mut range_ids: Vec<u64> = ranges.iter().map(|r| r.range_id).collect();
    range_ids.sort_unstable();
    let mut nodes: BTreeSet<String> = BTreeSet::new();
    for r in ranges {
        if !r.owner_id.is_empty() {
            nodes.insert(r.owner_id.clone());
        }
    }
    let est_rows = sum_optional_u64(ranges.iter().map(|r| r.estimated_rows));
    (range_ids, nodes.into_iter().collect(), est_rows)
}

fn join_type_label(jt: JoinType) -> &'static str {
    match jt {
        JoinType::Inner => "INNER JOIN",
        JoinType::LeftOuter => "LEFT OUTER JOIN",
        JoinType::RightOuter => "RIGHT OUTER JOIN",
        JoinType::FullOuter => "FULL OUTER JOIN",
        JoinType::Cross => "CROSS JOIN",
    }
}

fn strategy_label(strategy: &JoinStrategy) -> &'static str {
    match strategy {
        JoinStrategy::Colocated { .. } => "colocated",
        JoinStrategy::Broadcast { .. } => "broadcast",
        JoinStrategy::HashShuffle { .. } => "hash_shuffle",
    }
}

fn strategy_details(strategy: &JoinStrategy) -> String {
    match strategy {
        JoinStrategy::Colocated {
            pairs,
            join_key_left,
            join_key_right,
            ..
        } => format!(
            "colocated_pairs={} shard_key={join_key_left}={join_key_right}",
            pairs.len()
        ),
        JoinStrategy::Broadcast {
            build_side,
            max_rows,
            ..
        } => {
            let side = match build_side {
                JoinSide::LeftInput => "left",
                JoinSide::RightInput => "right",
            };
            format!("build_side={side} max_rows={max_rows}")
        }
        JoinStrategy::HashShuffle { num_partitions } => {
            format!("partitions={num_partitions}")
        }
    }
}

fn strategy_cost_estimate(strategy: &JoinStrategy, range_count: usize) -> u64 {
    let ranges = u64::try_from(range_count.max(1)).unwrap_or(1);
    match strategy {
        JoinStrategy::Colocated { .. } => ranges.saturating_mul(20),
        JoinStrategy::Broadcast { .. } => ranges.saturating_mul(50),
        JoinStrategy::HashShuffle { num_partitions } => {
            let parts = u64::try_from((*num_partitions).max(1)).unwrap_or(1);
            ranges
                .saturating_mul(80)
                .saturating_add(parts.saturating_mul(10))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::slot::hash_shard_key_to_slot;
    use parking_lot::Mutex;
    use reddb_rql::ast::JoinCondition;
    use reddb_rql::modes::parse_multi;

    #[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
    struct MockRpcCounts {
        scan_calls: usize,
        broadcast_probe_calls: usize,
        colocated_calls: usize,
        shuffle_partition_calls: usize,
    }

    struct MockNodeStorage {
        ranges: HashMap<(String, u64), (u64, WireRowBatch)>,
    }

    impl LocalRangeScanner for MockNodeStorage {
        fn scan_local_range(
            &self,
            table: &str,
            range_id: u64,
            ownership_epoch: u64,
            required_columns: Option<&[String]>,
        ) -> RedDBResult<WireRowBatch> {
            let (stored_epoch, batch) =
                self.ranges
                    .get(&(table.to_owned(), range_id))
                    .ok_or_else(|| {
                        RedDBError::NotFound(format!("range ({table}, {range_id}) not on node"))
                    })?;
            if *stored_epoch != ownership_epoch {
                return Err(RedDBError::InvalidOperation(format!(
                    "stale ownership epoch {ownership_epoch} != {stored_epoch}"
                )));
            }
            let (cols, indices) = compute_prune_projection(&batch.columns, required_columns);
            let rows = batch
                .rows
                .iter()
                .map(|r| project_wire_row(&r.values, &indices))
                .collect();
            Ok(WireRowBatch::new(cols, rows))
        }
    }

    struct MockShardedJoinHost {
        local_node: String,
        nodes: BTreeMap<String, (String, MockNodeStorage)>,
        topology: HashMap<String, Vec<JoinRangeTarget>>,
        rpc_counts: Mutex<MockRpcCounts>,
    }

    impl MockShardedJoinHost {
        fn new_three_node() -> Self {
            let mut nodes = BTreeMap::new();
            for (id, port) in [("node-1", 7001), ("node-2", 7002), ("node-3", 7003)] {
                nodes.insert(
                    id.to_owned(),
                    (
                        format!("http://127.0.0.1:{port}"),
                        MockNodeStorage {
                            ranges: HashMap::new(),
                        },
                    ),
                );
            }
            Self {
                local_node: "node-1".to_owned(),
                nodes,
                topology: HashMap::new(),
                rpc_counts: Mutex::new(MockRpcCounts::default()),
            }
        }

        fn counts(&self) -> MockRpcCounts {
            *self.rpc_counts.lock()
        }

        fn reset_counts(&self) {
            *self.rpc_counts.lock() = MockRpcCounts::default();
        }

        fn add_hash_sharded_table(
            &mut self,
            table: &str,
            shard_column: &str,
            columns: Vec<String>,
            rows: Vec<Vec<Value>>,
            owners: [&str; 3],
            base_range_id: u64,
            estimated_rows_per_range: Option<u64>,
        ) {
            let splits: [(u16, u16, RangeBound, RangeBound); 3] = [
                (
                    0,
                    5_461,
                    RangeBound::Min,
                    RangeBound::key(5_461u16.to_be_bytes()),
                ),
                (
                    5_461,
                    10_922,
                    RangeBound::key(5_461u16.to_be_bytes()),
                    RangeBound::key(10_922u16.to_be_bytes()),
                ),
                (
                    10_922,
                    PRODUCTION_HASH_SLOT_COUNT,
                    RangeBound::key(10_922u16.to_be_bytes()),
                    RangeBound::Max,
                ),
            ];
            let shard_idx = columns
                .iter()
                .position(|c| c == shard_column)
                .expect("shard column must exist in schema");
            let mut per_range: [Vec<Vec<Value>>; 3] = [Vec::new(), Vec::new(), Vec::new()];
            for row in rows {
                let val = &row[shard_idx];
                let slot = if val.is_null() {
                    0u16
                } else {
                    let mut buf = Vec::new();
                    canonical_value_key_bytes(val, &mut buf);
                    hash_shard_key_to_slot(&buf).value()
                };
                let bucket = if slot < 5_461 {
                    0
                } else if slot < 10_922 {
                    1
                } else {
                    2
                };
                per_range[bucket].push(row);
            }
            let mut targets = Vec::with_capacity(3);
            for (idx, ((lo, hi, lb, ub), bucket_rows)) in
                splits.into_iter().zip(per_range.into_iter()).enumerate()
            {
                let range_id = base_range_id + u64::try_from(idx).expect("idx fits u64");
                let owner_id = owners[idx].to_owned();
                let (addr, storage) = self
                    .nodes
                    .get_mut(&owner_id)
                    .expect("owner node must exist");
                let batch = WireRowBatch::from_value_rows(columns.clone(), &bucket_rows);
                storage
                    .ranges
                    .insert((table.to_owned(), range_id), (1, batch));
                targets.push(JoinRangeTarget {
                    range_id,
                    owner_id,
                    owner_grpc_addr: addr.clone(),
                    ownership_epoch: 1,
                    shard_column: Some(shard_column.to_owned()),
                    shard_key_mode: ShardKeyMode::Hash,
                    slot_start: lo,
                    slot_end: hi,
                    lower_bound: lb,
                    upper_bound: ub,
                    logical_partition_id: None,
                    estimated_rows: estimated_rows_per_range,
                    estimated_bytes: None,
                });
            }
            self.topology.insert(table.to_owned(), targets);
        }

        fn add_ordered_sharded_table(
            &mut self,
            table: &str,
            shard_column: &str,
            columns: Vec<String>,
            rows: Vec<Vec<Value>>,
            owners: [&str; 3],
            base_range_id: u64,
        ) {
            let split_1 = 4i64;
            let split_2 = 8i64;
            let splits: [(RangeBound, RangeBound); 3] = [
                (RangeBound::Min, RangeBound::key(split_1.to_be_bytes())),
                (
                    RangeBound::key(split_1.to_be_bytes()),
                    RangeBound::key(split_2.to_be_bytes()),
                ),
                (RangeBound::key(split_2.to_be_bytes()), RangeBound::Max),
            ];
            let shard_idx = columns
                .iter()
                .position(|c| c == shard_column)
                .expect("shard column must exist");
            let mut per_range: [Vec<Vec<Value>>; 3] = [Vec::new(), Vec::new(), Vec::new()];
            for row in rows {
                let key = row[shard_idx].as_integer().unwrap_or(i64::MIN);
                let idx = if key < split_1 {
                    0
                } else if key < split_2 {
                    1
                } else {
                    2
                };
                per_range[idx].push(row);
            }
            let mut targets = Vec::with_capacity(3);
            for (idx, ((lb, ub), bucket_rows)) in
                splits.into_iter().zip(per_range.into_iter()).enumerate()
            {
                let range_id = base_range_id + u64::try_from(idx).expect("idx fits u64");
                let owner_id = owners[idx].to_owned();
                let (addr, storage) = self
                    .nodes
                    .get_mut(&owner_id)
                    .expect("owner node must exist");
                let batch = WireRowBatch::from_value_rows(columns.clone(), &bucket_rows);
                storage
                    .ranges
                    .insert((table.to_owned(), range_id), (1, batch));
                targets.push(JoinRangeTarget {
                    range_id,
                    owner_id,
                    owner_grpc_addr: addr.clone(),
                    ownership_epoch: 1,
                    shard_column: Some(shard_column.to_owned()),
                    shard_key_mode: ShardKeyMode::Ordered,
                    slot_start: 0,
                    slot_end: PRODUCTION_HASH_SLOT_COUNT,
                    lower_bound: lb,
                    upper_bound: ub,
                    logical_partition_id: None,
                    estimated_rows: None,
                    estimated_bytes: None,
                });
            }
            self.topology.insert(table.to_owned(), targets);
        }

        fn add_single_range_table(
            &mut self,
            table: &str,
            columns: Vec<String>,
            rows: Vec<Vec<Value>>,
            owner_id: &str,
            range_id: u64,
            estimated_rows: Option<u64>,
        ) {
            let (addr, storage) = self.nodes.get_mut(owner_id).expect("owner node must exist");
            let batch = WireRowBatch::from_value_rows(columns, &rows);
            storage
                .ranges
                .insert((table.to_owned(), range_id), (1, batch));
            self.topology.insert(
                table.to_owned(),
                vec![JoinRangeTarget {
                    range_id,
                    owner_id: owner_id.to_owned(),
                    owner_grpc_addr: addr.clone(),
                    ownership_epoch: 1,
                    shard_column: None,
                    shard_key_mode: ShardKeyMode::Hash,
                    slot_start: 0,
                    slot_end: PRODUCTION_HASH_SLOT_COUNT,
                    lower_bound: RangeBound::Min,
                    upper_bound: RangeBound::Max,
                    logical_partition_id: None,
                    estimated_rows,
                    estimated_bytes: None,
                }],
            );
        }

        fn all_rows_for_table(&self, table: &str) -> (Vec<String>, Vec<Vec<Value>>) {
            let ranges = self.table_ranges(table);
            let mut cols = Vec::new();
            let mut rows = Vec::new();
            for r in ranges {
                let (_, storage) = &self.nodes[&r.owner_id];
                let (_, batch) = &storage.ranges[&(table.to_owned(), r.range_id)];
                if cols.is_empty() && !batch.columns.is_empty() {
                    cols = batch.columns.clone();
                }
                rows.extend(batch.to_value_rows().expect("valid stored rows"));
            }
            (cols, rows)
        }
    }

    impl DistributedJoinHost for MockShardedJoinHost {
        fn table_ranges(&self, collection: &str) -> Vec<JoinRangeTarget> {
            self.topology.get(collection).cloned().unwrap_or_default()
        }

        fn live_data_nodes(&self) -> Vec<(String, String)> {
            self.nodes
                .iter()
                .map(|(id, (addr, _))| (id.clone(), addr.clone()))
                .collect()
        }

        fn local_node_id(&self) -> &str {
            &self.local_node
        }

        fn execute_fragment<'a>(
            &'a self,
            target_node_id: &'a str,
            req: DistributedJoinFragmentRequest,
        ) -> BoxJoinFuture<'a, RedDBResult<DistributedJoinFragmentReply>> {
            Box::pin(async move {
                {
                    let mut counts = self.rpc_counts.lock();
                    match &req {
                        DistributedJoinFragmentRequest::ScanRangeSlice { .. } => {
                            counts.scan_calls += 1;
                        }
                        DistributedJoinFragmentRequest::ExecuteBroadcastProbe { .. } => {
                            counts.broadcast_probe_calls += 1;
                        }
                        DistributedJoinFragmentRequest::ExecuteColocatedSlice { .. } => {
                            counts.colocated_calls += 1;
                        }
                        DistributedJoinFragmentRequest::ExecuteShufflePartition { .. } => {
                            counts.shuffle_partition_calls += 1;
                        }
                    }
                }
                let encoded = encode_join_fragment_rpc(&req)?;
                let decoded =
                    decode_join_fragment_rpc(&encoded)?.expect("encoded join fragment must decode");
                let (_, storage) = self.nodes.get(target_node_id).ok_or_else(|| {
                    RedDBError::NotFound(format!("unknown target node '{target_node_id}'"))
                })?;
                let reply = handle_local_join_fragment(storage, decoded)?;
                let encoded_reply = encode_join_fragment_reply(&reply)?;
                decode_join_fragment_reply(&encoded_reply)
            })
        }
    }

    fn parse_join_sql(sql: &str) -> JoinQuery {
        match parse_multi(sql).expect("test SQL must parse") {
            QueryExpr::Join(q) => q,
            other => panic!("expected JoinQuery from SQL '{sql}', got {other:?}"),
        }
    }

    /// Independent single-node brute-force nested-loop SQL oracle with NO predicate pushdown,
    /// NO range sharding, NO partial aggregation, and NO worker Top-N truncation.
    fn oracle_execute_join(host: &MockShardedJoinHost, query: &JoinQuery) -> UnifiedResult {
        let left_tq = extract_plain_table_query(query.left.as_ref(), "left").expect("left table");
        let right_tq =
            extract_plain_table_query(query.right.as_ref(), "right").expect("right table");
        let left_alias = left_tq.alias.as_deref().unwrap_or(&left_tq.table);
        let right_alias = right_tq.alias.as_deref().unwrap_or(&right_tq.table);
        let ctx = SideContext {
            left_table: &left_tq.table,
            left_alias,
            right_table: &right_tq.table,
            right_alias,
        };
        let (left_cols, left_rows) = host.all_rows_for_table(&left_tq.table);
        let (right_cols, right_rows) = host.all_rows_for_table(&right_tq.table);
        let join_type = query.join_type;
        let (equi_keys, where_conjuncts) =
            extract_equi_keys_and_conjuncts(query, &ctx).expect("extract keys");
        let full_where = fold_and_predicates(where_conjuncts);
        let (projections, mut agg) = plan_projections_and_agg(query).expect("plan proj/agg");
        let top_n = plan_top_n(query, projections.as_deref(), agg.as_mut()).expect("plan top_n");

        let matched = oracle_nested_loop_pairs(
            join_type,
            &equi_keys,
            &left_cols,
            &left_rows,
            &right_cols,
            &right_rows,
        );
        let accepted: Vec<(Option<usize>, Option<usize>)> = matched
            .into_iter()
            .filter(|&(li_opt, ri_opt)| {
                let joined = JoinedRow {
                    left_table: &left_tq.table,
                    left_alias,
                    left_cols: &left_cols,
                    left_vals: li_opt.map(|i| left_rows[i].as_slice()),
                    right_table: &right_tq.table,
                    right_alias,
                    right_cols: &right_cols,
                    right_vals: ri_opt.map(|i| right_rows[i].as_slice()),
                    using_columns: &query.using_columns,
                };
                accept_residual_filter(full_where.as_ref(), &joined).expect("eval where")
            })
            .collect();

        if let Some(agg_plan) = &agg {
            return oracle_finalize_agg(
                agg_plan,
                top_n.as_ref(),
                &ctx,
                &left_cols,
                &left_rows,
                &right_cols,
                &right_rows,
                &query.using_columns,
                &accepted,
            );
        }

        let slice = JoinSliceSpec {
            join_type,
            left_table: left_tq.table.clone(),
            left_alias: left_alias.to_owned(),
            right_table: right_tq.table.clone(),
            right_alias: right_alias.to_owned(),
            equi_keys,
            using_columns: query.using_columns.clone(),
            residual_filter: None,
            projections,
            agg: None,
            top_n: top_n.clone(),
            max_output_rows: MAX_JOIN_MATERIALIZED_ROWS,
        };
        let columns = compute_joined_visible_columns(&left_cols, &right_cols, &slice);
        let order_items = top_n.as_ref().map_or(&[][..], |tn| tn.order_by.as_slice());
        let mut rows: Vec<(Vec<Value>, Vec<Value>)> = Vec::with_capacity(accepted.len());
        for (li_opt, ri_opt) in accepted {
            let joined = JoinedRow {
                left_table: &left_tq.table,
                left_alias,
                left_cols: &left_cols,
                left_vals: li_opt.map(|i| left_rows[i].as_slice()),
                right_table: &right_tq.table,
                right_alias,
                right_cols: &right_cols,
                right_vals: ri_opt.map(|i| right_rows[i].as_slice()),
                using_columns: &query.using_columns,
            };
            let vis = project_joined_row(&joined, &slice).expect("project");
            let sk: Vec<Value> = order_items
                .iter()
                .map(|o| eval_value_expr(&o.expr, &joined).expect("order expr"))
                .collect();
            rows.push((vis, sk));
        }
        if !order_items.is_empty() {
            rows.sort_by(|a, b| compare_row_with_sort_keys(a, b, order_items));
        }
        let sliced = apply_offset_limit(rows, top_n.as_ref());
        build_unified_result(columns, sliced.into_iter().map(|(v, _)| v).collect())
            .expect("oracle unified result")
    }

    fn oracle_nested_loop_pairs(
        join_type: JoinType,
        equi_keys: &[JoinKeyPair],
        left_cols: &[String],
        left_rows: &[Vec<Value>],
        right_cols: &[String],
        right_rows: &[Vec<Value>],
    ) -> Vec<(Option<usize>, Option<usize>)> {
        let mut matched_pairs = Vec::new();
        let mut right_hit = vec![false; right_rows.len()];
        for (li, l_row) in left_rows.iter().enumerate() {
            let mut left_hit = false;
            for (ri, r_row) in right_rows.iter().enumerate() {
                let is_match = if join_type == JoinType::Cross {
                    true
                } else {
                    oracle_keys_match(equi_keys, left_cols, l_row, right_cols, r_row)
                };
                if is_match {
                    left_hit = true;
                    right_hit[ri] = true;
                    matched_pairs.push((Some(li), Some(ri)));
                }
            }
            if !left_hit && matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter) {
                matched_pairs.push((Some(li), None));
            }
        }
        if matches!(join_type, JoinType::RightOuter | JoinType::FullOuter) {
            for (ri, &hit) in right_hit.iter().enumerate() {
                if !hit {
                    matched_pairs.push((None, Some(ri)));
                }
            }
        }
        matched_pairs
    }

    fn oracle_finalize_agg(
        agg_plan: &JoinAggPlan,
        top_n: Option<&JoinTopNPlan>,
        ctx: &SideContext<'_>,
        left_cols: &[String],
        left_rows: &[Vec<Value>],
        right_cols: &[String],
        right_rows: &[Vec<Value>],
        using_columns: &[String],
        accepted: &[(Option<usize>, Option<usize>)],
    ) -> UnifiedResult {
        let mut groups: BTreeMap<Vec<u8>, (Vec<Value>, Vec<PartialAggState>)> = BTreeMap::new();
        for &(li_opt, ri_opt) in accepted {
            let joined = JoinedRow {
                left_table: ctx.left_table,
                left_alias: ctx.left_alias,
                left_cols,
                left_vals: li_opt.map(|i| left_rows[i].as_slice()),
                right_table: ctx.right_table,
                right_alias: ctx.right_alias,
                right_cols,
                right_vals: ri_opt.map(|i| right_rows[i].as_slice()),
                using_columns,
            };
            let gvals: Vec<Value> = agg_plan
                .group_by
                .iter()
                .map(|gf| joined.resolve_field(gf).expect("resolve group"))
                .collect();
            let gkey = encode_group_key_tuple(&gvals);
            let (_, states) = groups.entry(gkey).or_insert_with(|| {
                let st = agg_plan
                    .aggregates
                    .iter()
                    .map(|a| PartialAggState::initial(a.func))
                    .collect();
                (gvals, st)
            });
            for (item, st) in agg_plan.aggregates.iter().zip(states.iter_mut()) {
                let v = match &item.input {
                    Some(expr) => eval_value_expr(expr, &joined).expect("eval agg arg"),
                    None => Value::Null,
                };
                st.observe(item.func, &v).expect("observe agg");
            }
        }
        let batch = PartialAggBatch {
            groups: groups
                .into_values()
                .map(|(vals, states)| PartialAggGroup {
                    group_values: vals.iter().map(WireJoinValue::from_value).collect(),
                    states,
                })
                .collect(),
        };
        finalize_coordinator_partial_agg(
            agg_plan,
            top_n,
            MAX_JOIN_MATERIALIZED_ROWS,
            vec![DistributedJoinFragmentReply::PartialAgg { batch }],
        )
        .expect("finalize oracle agg")
    }

    fn oracle_keys_match(
        keys: &[JoinKeyPair],
        left_cols: &[String],
        left_row: &[Value],
        right_cols: &[String],
        right_row: &[Value],
    ) -> bool {
        for pair in keys {
            let li = left_cols.iter().position(|c| c == &pair.left_column);
            let ri = right_cols.iter().position(|c| c == &pair.right_column);
            let lv = li.and_then(|i| left_row.get(i)).unwrap_or(&Value::Null);
            let rv = ri.and_then(|i| right_row.get(i)).unwrap_or(&Value::Null);
            if compare_values_sql(lv, rv) != Some(Ordering::Equal) {
                return false;
            }
        }
        true
    }

    fn extract_rows(res: &UnifiedResult) -> Vec<Vec<Value>> {
        res.records
            .iter()
            .map(|r| {
                res.columns
                    .iter()
                    .map(|c| r.get(c).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect()
    }

    fn assert_matches_oracle(actual: &UnifiedResult, expected: &UnifiedResult, ordered: bool) {
        assert_eq!(actual.columns, expected.columns, "column headers mismatch");
        let mut a_rows = extract_rows(actual);
        let mut e_rows = extract_rows(expected);
        if !ordered {
            a_rows.sort_by(|x, y| compare_value_slices_tiebreak(x, y));
            e_rows.sort_by(|x, y| compare_value_slices_tiebreak(x, y));
        }
        assert_eq!(a_rows.len(), e_rows.len(), "row count mismatch");
        for (idx, (a_row, e_row)) in a_rows.iter().zip(e_rows.iter()).enumerate() {
            assert_eq!(a_row.len(), e_row.len(), "row {idx} width mismatch");
            for (cidx, (av, ev)) in a_row.iter().zip(e_row.iter()).enumerate() {
                match (av, ev) {
                    (Value::Float(af), Value::Float(ef)) => {
                        assert!(
                            (af - ef).abs() < 1e-9,
                            "row {idx} col {cidx} float mismatch: actual={af} expected={ef}"
                        );
                    }
                    _ => assert_eq!(
                        av, ev,
                        "row {idx} col {cidx} mismatch: actual={av:?} expected={ev:?}"
                    ),
                }
            }
        }
    }

    fn sample_users_rows() -> (Vec<String>, Vec<Vec<Value>>) {
        let cols = vec![
            "id".to_owned(),
            "name".to_owned(),
            "region".to_owned(),
            "active".to_owned(),
            "score".to_owned(),
        ];
        let rows = vec![
            vec![
                Value::Integer(1),
                Value::text("alice"),
                Value::text("us"),
                Value::Boolean(true),
                Value::Integer(100),
            ],
            vec![
                Value::Integer(2),
                Value::text("bob"),
                Value::text("eu"),
                Value::Boolean(true),
                Value::Integer(80),
            ],
            vec![
                Value::Integer(3),
                Value::text("carol"),
                Value::text("us"),
                Value::Boolean(false),
                Value::Integer(60),
            ],
            vec![
                Value::Integer(4),
                Value::text("dave"),
                Value::text("ap"),
                Value::Boolean(true),
                Value::Integer(90),
            ],
            vec![
                Value::Integer(5),
                Value::text("eve"),
                Value::text("eu"),
                Value::Boolean(true),
                Value::Integer(50),
            ],
            vec![
                Value::Null,
                Value::text("ghost_user"),
                Value::text("us"),
                Value::Boolean(true),
                Value::Integer(10),
            ],
        ];
        (cols, rows)
    }

    fn sample_orders_rows() -> (Vec<String>, Vec<Vec<Value>>) {
        let cols = vec![
            "id".to_owned(),
            "user_id".to_owned(),
            "amount".to_owned(),
            "status".to_owned(),
        ];
        let rows = vec![
            vec![
                Value::Integer(101),
                Value::Integer(1),
                Value::Integer(50),
                Value::text("paid"),
            ],
            vec![
                Value::Integer(102),
                Value::Integer(1),
                Value::Integer(120),
                Value::text("paid"),
            ],
            vec![
                Value::Integer(103),
                Value::Integer(2),
                Value::Integer(70),
                Value::text("pending"),
            ],
            vec![
                Value::Integer(104),
                Value::Integer(3),
                Value::Integer(40),
                Value::text("paid"),
            ],
            vec![
                Value::Integer(105),
                Value::Integer(4),
                Value::Null,
                Value::text("refunded"),
            ],
            vec![
                Value::Integer(106),
                Value::Integer(99),
                Value::Integer(200),
                Value::text("orphan"),
            ],
            vec![
                Value::Integer(107),
                Value::Null,
                Value::Integer(15),
                Value::text("null_key"),
            ],
        ];
        (cols, rows)
    }

    #[tokio::test]
    async fn colocated_join_executes_in_single_round_for_all_outer_types() {
        let mut host = MockShardedJoinHost::new_three_node();
        let (u_cols, u_rows) = sample_users_rows();
        let (o_cols, o_rows) = sample_orders_rows();
        host.add_hash_sharded_table(
            "users",
            "id",
            u_cols,
            u_rows,
            ["node-1", "node-2", "node-3"],
            10,
            None,
        );
        host.add_hash_sharded_table(
            "orders",
            "user_id",
            o_cols,
            o_rows,
            ["node-1", "node-2", "node-3"],
            20,
            None,
        );

        let metrics = DistributedJoinMetrics::new();
        for join_kw in [
            "INNER JOIN",
            "LEFT OUTER JOIN",
            "RIGHT OUTER JOIN",
            "FULL OUTER JOIN",
        ] {
            host.reset_counts();
            let sql = format!(
                "SELECT u.id, u.name, o.id AS order_id, o.amount \
                 FROM users u {join_kw} orders o ON u.id = o.user_id"
            );
            let query = parse_join_sql(&sql);
            let plan = plan_distributed_join(&host, &query, DistributedJoinConfig::default())
                .expect("plan colocated");
            assert!(
                matches!(plan.strategy, JoinStrategy::Colocated { ref pairs, .. } if pairs.len() == 3),
                "{join_kw} must select Colocated strategy with 3 range pairs, got {:?}",
                plan.strategy
            );

            let actual =
                execute_distributed_join(&host, &query, DistributedJoinConfig::default(), &metrics)
                    .await
                    .expect("execute colocated");
            let expected = oracle_execute_join(&host, &query);
            assert_matches_oracle(&actual, &expected, false);

            let counts = host.counts();
            assert_eq!(counts.colocated_calls, 3, "expected 1 local RPC per pair");
            assert_eq!(counts.scan_calls, 0, "colocated must not run scatter scans");
            assert_eq!(
                counts.shuffle_partition_calls, 0,
                "colocated must have zero shuffle"
            );
        }
        let snap = metrics.snapshot();
        assert_eq!(snap.total, 4);
        assert_eq!(snap.colocated_total, 4);
        assert_eq!(snap.hash_shuffle_total, 0);
        assert_eq!(snap.rows_shuffled_total, 0);
    }

    #[tokio::test]
    async fn colocated_ordered_mode_and_refusal_on_mismatched_owners() {
        let mut host = MockShardedJoinHost::new_three_node();
        let (u_cols, u_rows) = sample_users_rows();
        let (o_cols, o_rows) = sample_orders_rows();
        host.add_ordered_sharded_table(
            "users",
            "id",
            u_cols.clone(),
            u_rows.clone(),
            ["node-1", "node-2", "node-3"],
            100,
        );
        host.add_ordered_sharded_table(
            "orders",
            "user_id",
            o_cols.clone(),
            o_rows.clone(),
            ["node-1", "node-2", "node-3"],
            200,
        );

        let query = parse_join_sql(
            "SELECT u.id, o.amount FROM users u FULL OUTER JOIN orders o ON u.id = o.user_id",
        );
        let plan = plan_distributed_join(&host, &query, DistributedJoinConfig::default())
            .expect("plan ordered colocated");
        assert!(matches!(plan.strategy, JoinStrategy::Colocated { .. }));
        let metrics = DistributedJoinMetrics::new();
        let actual =
            execute_distributed_join(&host, &query, DistributedJoinConfig::default(), &metrics)
                .await
                .expect("execute ordered colocated");
        assert_matches_oracle(&actual, &oracle_execute_join(&host, &query), false);

        // Now move one range's owner on orders -> MUST refuse co-location and use HashShuffle.
        let mut mismatched = MockShardedJoinHost::new_three_node();
        mismatched.add_ordered_sharded_table(
            "users",
            "id",
            u_cols,
            u_rows,
            ["node-1", "node-2", "node-3"],
            100,
        );
        mismatched.add_ordered_sharded_table(
            "orders",
            "user_id",
            o_cols,
            o_rows,
            ["node-1", "node-3", "node-2"],
            200,
        );
        let plan2 = plan_distributed_join(&mismatched, &query, DistributedJoinConfig::default())
            .expect("plan mismatched");
        assert!(
            matches!(plan2.strategy, JoinStrategy::HashShuffle { .. }),
            "mismatched owners must refuse co-location and fall back to HashShuffle"
        );
    }

    #[tokio::test]
    async fn broadcast_respects_outer_join_sides_and_degrades_on_budget_overflow() {
        let mut host = MockShardedJoinHost::new_three_node();
        let (u_cols, u_rows) = sample_users_rows();
        let (o_cols, o_rows) = sample_orders_rows();
        host.add_hash_sharded_table(
            "users",
            "region",
            u_cols,
            u_rows,
            ["node-1", "node-2", "node-3"],
            10,
            None,
        );
        host.add_single_range_table("orders", o_cols, o_rows, "node-2", 20, Some(7));

        let metrics = DistributedJoinMetrics::new();

        // INNER: orders is 1 range -> broadcasts Right.
        let inner_q = parse_join_sql(
            "SELECT u.id, u.name, o.amount FROM users u INNER JOIN orders o ON u.id = o.user_id",
        );
        let inner_plan = plan_distributed_join(&host, &inner_q, DistributedJoinConfig::default())
            .expect("plan inner broadcast");
        assert!(matches!(
            inner_plan.strategy,
            JoinStrategy::Broadcast {
                build_side: JoinSide::RightInput,
                ..
            }
        ));
        let inner_res =
            execute_distributed_join(&host, &inner_q, DistributedJoinConfig::default(), &metrics)
                .await
                .expect("exec inner broadcast");
        assert_matches_oracle(&inner_res, &oracle_execute_join(&host, &inner_q), false);

        // LEFT OUTER: broadcasts Right (safe).
        let left_q = parse_join_sql(
            "SELECT u.id, o.id AS oid FROM users u LEFT OUTER JOIN orders o ON u.id = o.user_id",
        );
        let left_plan = plan_distributed_join(&host, &left_q, DistributedJoinConfig::default())
            .expect("plan left broadcast");
        assert!(matches!(
            left_plan.strategy,
            JoinStrategy::Broadcast {
                build_side: JoinSide::RightInput,
                ..
            }
        ));
        let left_res =
            execute_distributed_join(&host, &left_q, DistributedJoinConfig::default(), &metrics)
                .await
                .expect("exec left broadcast");
        assert_matches_oracle(&left_res, &oracle_execute_join(&host, &left_q), false);

        // RIGHT OUTER: Right cannot be broadcast, and Left has 3 ranges -> HashShuffle!
        let right_q = parse_join_sql(
            "SELECT u.id, o.id AS oid FROM users u RIGHT OUTER JOIN orders o ON u.id = o.user_id",
        );
        let right_plan = plan_distributed_join(&host, &right_q, DistributedJoinConfig::default())
            .expect("plan right outer");
        assert!(
            matches!(right_plan.strategy, JoinStrategy::HashShuffle { .. }),
            "RIGHT OUTER cannot broadcast Right side"
        );
        let right_res =
            execute_distributed_join(&host, &right_q, DistributedJoinConfig::default(), &metrics)
                .await
                .expect("exec right outer");
        assert_matches_oracle(&right_res, &oracle_execute_join(&host, &right_q), false);

        // FULL OUTER: NEVER broadcasts -> always HashShuffle.
        let full_q = parse_join_sql(
            "SELECT u.id, o.id AS oid FROM users u FULL OUTER JOIN orders o ON u.id = o.user_id",
        );
        let full_plan = plan_distributed_join(&host, &full_q, DistributedJoinConfig::default())
            .expect("plan full outer");
        assert!(matches!(
            full_plan.strategy,
            JoinStrategy::HashShuffle { .. }
        ));

        // RIGHT OUTER when Left IS single-range -> broadcasts Left!
        let mut right_bcast_host = MockShardedJoinHost::new_three_node();
        let (u2_cols, u2_rows) = sample_users_rows();
        let (o2_cols, o2_rows) = sample_orders_rows();
        right_bcast_host.add_single_range_table("users", u2_cols, u2_rows, "node-1", 10, Some(6));
        right_bcast_host.add_hash_sharded_table(
            "orders",
            "status",
            o2_cols,
            o2_rows,
            ["node-1", "node-2", "node-3"],
            20,
            None,
        );
        let rb_plan = plan_distributed_join(
            &right_bcast_host,
            &right_q,
            DistributedJoinConfig::default(),
        )
        .expect("plan right outer broadcast left");
        assert!(matches!(
            rb_plan.strategy,
            JoinStrategy::Broadcast {
                build_side: JoinSide::LeftInput,
                ..
            }
        ));
        let rb_res = execute_distributed_join(
            &right_bcast_host,
            &right_q,
            DistributedJoinConfig::default(),
            &metrics,
        )
        .await
        .expect("exec right outer broadcast left");
        assert_matches_oracle(
            &rb_res,
            &oracle_execute_join(&right_bcast_host, &right_q),
            false,
        );
    }

    #[tokio::test]
    async fn broadcast_transparently_degrades_to_hash_shuffle_on_row_and_byte_limits() {
        let mut degrade_host = MockShardedJoinHost::new_three_node();
        let (u_cols, u_rows) = sample_users_rows();
        let (o_cols, o_rows) = sample_orders_rows();
        degrade_host.add_hash_sharded_table(
            "users",
            "region",
            u_cols,
            u_rows,
            ["node-1", "node-2", "node-3"],
            10,
            None,
        );
        degrade_host.add_single_range_table("orders", o_cols, o_rows, "node-2", 20, None);

        let left_q = parse_join_sql(
            "SELECT u.id, o.id AS oid FROM users u LEFT OUTER JOIN orders o ON u.id = o.user_id",
        );
        let tight_rows_cfg = DistributedJoinConfig {
            max_broadcast_rows: 3,
            max_broadcast_bytes: MAX_BROADCAST_BYTES,
            default_shuffle_partitions: 8,
            max_materialized_rows: MAX_JOIN_MATERIALIZED_ROWS,
        };
        let deg_plan =
            plan_distributed_join(&degrade_host, &left_q, tight_rows_cfg).expect("plan degrade");
        assert!(matches!(deg_plan.strategy, JoinStrategy::Broadcast { .. }));
        let deg_metrics = DistributedJoinMetrics::new();
        let deg_res =
            execute_distributed_join(&degrade_host, &left_q, tight_rows_cfg, &deg_metrics)
                .await
                .expect("degraded join must succeed");
        assert_matches_oracle(
            &deg_res,
            &oracle_execute_join(&degrade_host, &left_q),
            false,
        );
        let deg_snap = deg_metrics.snapshot();
        assert_eq!(deg_snap.broadcast_total, 0);
        assert_eq!(deg_snap.broadcast_fallback_to_shuffle_total, 1);
        assert_eq!(deg_snap.hash_shuffle_total, 1);
        assert!(deg_snap.rows_shuffled_total > 0);

        let inner_q = parse_join_sql(
            "SELECT u.id, u.name, o.amount FROM users u INNER JOIN orders o ON u.id = o.user_id",
        );
        let tight_bytes_cfg = DistributedJoinConfig {
            max_broadcast_rows: 1_000,
            max_broadcast_bytes: 64,
            default_shuffle_partitions: 8,
            max_materialized_rows: MAX_JOIN_MATERIALIZED_ROWS,
        };
        let byte_metrics = DistributedJoinMetrics::new();
        let byte_res =
            execute_distributed_join(&degrade_host, &inner_q, tight_bytes_cfg, &byte_metrics)
                .await
                .expect("byte-degraded join must succeed");
        assert_matches_oracle(
            &byte_res,
            &oracle_execute_join(&degrade_host, &inner_q),
            false,
        );
        assert_eq!(
            byte_metrics.snapshot().broadcast_fallback_to_shuffle_total,
            1
        );
    }

    fn build_multi_key_shuffle_host() -> MockShardedJoinHost {
        let mut host = MockShardedJoinHost::new_three_node();
        let left_cols = vec![
            "k1".to_owned(),
            "k2".to_owned(),
            "lval".to_owned(),
            "shard_l".to_owned(),
        ];
        let left_rows = vec![
            vec![
                Value::Integer(1),
                Value::text("a"),
                Value::Integer(10),
                Value::Integer(1),
            ],
            vec![
                Value::Integer(1),
                Value::text("a"),
                Value::Integer(11),
                Value::Integer(2),
            ],
            vec![
                Value::Integer(1),
                Value::text("b"),
                Value::Integer(12),
                Value::Integer(3),
            ],
            vec![
                Value::Integer(2),
                Value::text("a"),
                Value::Integer(20),
                Value::Integer(4),
            ],
            vec![
                Value::Null,
                Value::text("a"),
                Value::Integer(30),
                Value::Integer(5),
            ],
            vec![
                Value::Integer(3),
                Value::Null,
                Value::Integer(40),
                Value::Integer(6),
            ],
        ];
        let right_cols = vec![
            "k1".to_owned(),
            "k2".to_owned(),
            "rval".to_owned(),
            "shard_r".to_owned(),
        ];
        let right_rows = vec![
            vec![
                Value::Integer(1),
                Value::text("a"),
                Value::Integer(100),
                Value::Integer(10),
            ],
            vec![
                Value::Integer(1),
                Value::text("a"),
                Value::Integer(101),
                Value::Integer(11),
            ],
            vec![
                Value::Integer(1),
                Value::text("c"),
                Value::Integer(102),
                Value::Integer(12),
            ],
            vec![
                Value::Integer(9),
                Value::text("z"),
                Value::Integer(900),
                Value::Integer(13),
            ],
            vec![
                Value::Null,
                Value::text("a"),
                Value::Integer(300),
                Value::Integer(14),
            ],
            vec![
                Value::Integer(3),
                Value::Null,
                Value::Integer(400),
                Value::Integer(15),
            ],
        ];
        host.add_hash_sharded_table(
            "left_t",
            "shard_l",
            left_cols,
            left_rows,
            ["node-1", "node-2", "node-3"],
            1,
            None,
        );
        host.add_hash_sharded_table(
            "right_t",
            "shard_r",
            right_cols,
            right_rows,
            ["node-2", "node-3", "node-1"],
            11,
            None,
        );
        host
    }

    #[tokio::test]
    async fn hash_shuffle_handles_all_join_types_nulls_duplicates_and_multi_keys() {
        let host = build_multi_key_shuffle_host();

        let metrics = DistributedJoinMetrics::new();

        // Single-key INNER, LEFT, RIGHT, FULL OUTER over HashShuffle (with duplicates & NULLs).
        for join_kw in [
            "INNER JOIN",
            "LEFT OUTER JOIN",
            "RIGHT OUTER JOIN",
            "FULL OUTER JOIN",
        ] {
            let sql = format!(
                "SELECT l.k1, l.lval, r.k1 AS rk1, r.rval \
                 FROM left_t l {join_kw} right_t r ON l.k1 = r.k1"
            );
            let query = parse_join_sql(&sql);
            let plan = plan_distributed_join(&host, &query, DistributedJoinConfig::default())
                .expect("plan shuffle");
            assert!(matches!(plan.strategy, JoinStrategy::HashShuffle { .. }));
            let actual =
                execute_distributed_join(&host, &query, DistributedJoinConfig::default(), &metrics)
                    .await
                    .expect("exec shuffle");
            assert_matches_oracle(&actual, &oracle_execute_join(&host, &query), false);
        }

        // Multi-key ON l.k1 = r.k1 AND l.k2 = r.k2
        let multi_sql = "SELECT l.k1, l.k2, l.lval, r.rval \
                         FROM left_t l INNER JOIN right_t r ON l.k1 = r.k1 AND l.k2 = r.k2";
        let multi_q = parse_join_sql(multi_sql);
        let multi_plan = plan_distributed_join(&host, &multi_q, DistributedJoinConfig::default())
            .expect("plan multi-key");
        assert_eq!(multi_plan.equi_keys.len(), 2);
        let multi_res =
            execute_distributed_join(&host, &multi_q, DistributedJoinConfig::default(), &metrics)
                .await
                .expect("exec multi-key");
        assert_matches_oracle(&multi_res, &oracle_execute_join(&host, &multi_q), false);
        // 2 left (1,'a') x 2 right (1,'a') = 4 rows!
        assert_eq!(multi_res.records.len(), 4);

        // Multi-key USING (k1, k2)
        let using_sql = "SELECT k1, k2, l.lval, r.rval \
                         FROM left_t l INNER JOIN right_t r USING (k1, k2)";
        let using_q = parse_join_sql(using_sql);
        let using_res =
            execute_distributed_join(&host, &using_q, DistributedJoinConfig::default(), &metrics)
                .await
                .expect("exec using");
        assert_matches_oracle(&using_res, &oracle_execute_join(&host, &using_q), false);
        assert_eq!(using_res.records.len(), 4);
    }

    #[tokio::test]
    async fn outer_join_predicate_pushdown_preserves_anti_join_semantics() {
        let mut host = MockShardedJoinHost::new_three_node();
        let (u_cols, u_rows) = sample_users_rows();
        let (o_cols, o_rows) = sample_orders_rows();
        host.add_hash_sharded_table(
            "users",
            "region",
            u_cols,
            u_rows,
            ["node-1", "node-2", "node-3"],
            1,
            None,
        );
        host.add_hash_sharded_table(
            "orders",
            "status",
            o_cols,
            o_rows,
            ["node-2", "node-3", "node-1"],
            11,
            None,
        );

        let metrics = DistributedJoinMetrics::new();

        // Anti-join: LEFT JOIN ... WHERE o.id IS NULL -> MUST NOT push o.id IS NULL into right!
        let anti_left = parse_join_sql(
            "SELECT u.id, u.name FROM users u \
             LEFT OUTER JOIN orders o ON u.id = o.user_id \
             WHERE o.id IS NULL",
        );
        let anti_plan = plan_distributed_join(&host, &anti_left, DistributedJoinConfig::default())
            .expect("plan left anti-join");
        assert!(
            anti_plan.right.pushed_filter.is_none(),
            "right-side filter must NEVER be pushed below LEFT OUTER JOIN"
        );
        assert!(anti_plan.residual_filter.is_some());
        let anti_res = execute_distributed_join(
            &host,
            &anti_left,
            DistributedJoinConfig::default(),
            &metrics,
        )
        .await
        .expect("exec left anti-join");
        assert_matches_oracle(&anti_res, &oracle_execute_join(&host, &anti_left), false);
        // Users 5 ('eve') and NULL ('ghost_user') have no matching orders -> 2 anti-join rows!
        assert_eq!(anti_res.records.len(), 2);

        // Mixed LEFT JOIN: left predicate pushes down, right predicate stays residual.
        let mixed_left = parse_join_sql(
            "SELECT u.id, o.amount FROM users u \
             LEFT OUTER JOIN orders o ON u.id = o.user_id \
             WHERE u.active = true AND o.amount > 60",
        );
        let mixed_plan =
            plan_distributed_join(&host, &mixed_left, DistributedJoinConfig::default())
                .expect("plan mixed left");
        assert!(
            mixed_plan.left.pushed_filter.is_some(),
            "non-nullable left-side predicate must push to left scan"
        );
        assert!(
            mixed_plan.right.pushed_filter.is_none(),
            "nullable right-side predicate must stay in residual filter"
        );
        assert!(mixed_plan.residual_filter.is_some());
        let mixed_res = execute_distributed_join(
            &host,
            &mixed_left,
            DistributedJoinConfig::default(),
            &metrics,
        )
        .await
        .expect("exec mixed left");
        assert_matches_oracle(&mixed_res, &oracle_execute_join(&host, &mixed_left), false);

        // Right anti-join: RIGHT OUTER JOIN ... WHERE u.id IS NULL -> MUST NOT push into left!
        let anti_right = parse_join_sql(
            "SELECT o.id, o.status FROM users u \
             RIGHT OUTER JOIN orders o ON u.id = o.user_id \
             WHERE u.id IS NULL",
        );
        let ar_plan = plan_distributed_join(&host, &anti_right, DistributedJoinConfig::default())
            .expect("plan right anti-join");
        assert!(
            ar_plan.left.pushed_filter.is_none(),
            "left-side filter must NEVER be pushed below RIGHT OUTER JOIN"
        );
        let ar_res = execute_distributed_join(
            &host,
            &anti_right,
            DistributedJoinConfig::default(),
            &metrics,
        )
        .await
        .expect("exec right anti-join");
        assert_matches_oracle(&ar_res, &oracle_execute_join(&host, &anti_right), false);
        // Orders 106 (orphan user 99) and 107 (NULL user_id) -> 2 right anti-join rows!
        assert_eq!(ar_res.records.len(), 2);

        // Cross-table arithmetic filter stays residual and matches oracle.
        let cross_pred = parse_join_sql(
            "SELECT u.name, o.amount FROM users u \
             INNER JOIN orders o ON u.id = o.user_id \
             WHERE u.score + o.amount > 160",
        );
        let cp_plan = plan_distributed_join(&host, &cross_pred, DistributedJoinConfig::default())
            .expect("plan cross pred");
        assert!(cp_plan.residual_filter.is_some());
        let cp_res = execute_distributed_join(
            &host,
            &cross_pred,
            DistributedJoinConfig::default(),
            &metrics,
        )
        .await
        .expect("exec cross pred");
        assert_matches_oracle(&cp_res, &oracle_execute_join(&host, &cross_pred), false);
    }

    #[tokio::test]
    async fn partial_group_by_having_and_top_n_pushdown_match_oracle_across_all_strategies() {
        // Test across all 3 layouts: Co-located, Broadcast, and Hash-Shuffle.
        let mut colocated_host = MockShardedJoinHost::new_three_node();
        let (u_cols, u_rows) = sample_users_rows();
        let (o_cols, o_rows) = sample_orders_rows();
        colocated_host.add_hash_sharded_table(
            "users",
            "id",
            u_cols.clone(),
            u_rows.clone(),
            ["node-1", "node-2", "node-3"],
            1,
            None,
        );
        colocated_host.add_hash_sharded_table(
            "orders",
            "user_id",
            o_cols.clone(),
            o_rows.clone(),
            ["node-1", "node-2", "node-3"],
            11,
            None,
        );

        let mut broadcast_host = MockShardedJoinHost::new_three_node();
        broadcast_host.add_hash_sharded_table(
            "users",
            "region",
            u_cols.clone(),
            u_rows.clone(),
            ["node-1", "node-2", "node-3"],
            1,
            None,
        );
        broadcast_host.add_single_range_table(
            "orders",
            o_cols.clone(),
            o_rows.clone(),
            "node-2",
            11,
            Some(7),
        );

        let mut shuffle_host = MockShardedJoinHost::new_three_node();
        shuffle_host.add_hash_sharded_table(
            "users",
            "region",
            u_cols,
            u_rows,
            ["node-1", "node-2", "node-3"],
            1,
            None,
        );
        shuffle_host.add_hash_sharded_table(
            "orders",
            "status",
            o_cols,
            o_rows,
            ["node-2", "node-3", "node-1"],
            11,
            None,
        );

        let agg_sql = "SELECT u.region, COUNT(*) AS cnt, COUNT(o.amount) AS non_null_amt, \
                              SUM(o.amount) AS total_amt, AVG(o.amount) AS avg_amt, \
                              MIN(o.amount) AS min_amt, MAX(o.amount) AS max_amt \
                       FROM users u LEFT OUTER JOIN orders o ON u.id = o.user_id \
                       GROUP BY u.region \
                       HAVING COUNT(*) >= 2 \
                       ORDER BY total_amt DESC, u.region ASC \
                       LIMIT 2 OFFSET 0";
        let agg_q = parse_join_sql(agg_sql);

        // Non-grouped Top-N with ORDER BY on a column NOT in SELECT (tests hidden sort keys).
        let topn_sql = "SELECT u.name, o.status \
                        FROM users u INNER JOIN orders o ON u.id = o.user_id \
                        ORDER BY o.amount DESC, u.id ASC \
                        LIMIT 2 OFFSET 1";
        let topn_q = parse_join_sql(topn_sql);

        // Global non-grouped aggregate on empty join result -> must return 1 row (0, NULL, ...).
        let empty_agg_sql = "SELECT COUNT(*) AS cnt, SUM(o.amount) AS s, AVG(o.amount) AS a, \
                                    MIN(o.amount) AS mn, MAX(o.amount) AS mx \
                             FROM users u INNER JOIN orders o ON u.id = o.user_id \
                             WHERE o.amount > 999999";
        let empty_agg_q = parse_join_sql(empty_agg_sql);

        for (label, host) in [
            ("colocated", &colocated_host),
            ("broadcast", &broadcast_host),
            ("shuffle", &shuffle_host),
        ] {
            let metrics = DistributedJoinMetrics::new();

            let agg_res =
                execute_distributed_join(host, &agg_q, DistributedJoinConfig::default(), &metrics)
                    .await
                    .expect("agg join must succeed");
            assert_matches_oracle(&agg_res, &oracle_execute_join(host, &agg_q), true);

            let topn_res =
                execute_distributed_join(host, &topn_q, DistributedJoinConfig::default(), &metrics)
                    .await
                    .expect("top-n join must succeed");
            assert_matches_oracle(&topn_res, &oracle_execute_join(host, &topn_q), true);
            assert_eq!(topn_res.columns, vec!["u.name", "o.status"]);
            assert_eq!(topn_res.records.len(), 2);

            let empty_res = execute_distributed_join(
                host,
                &empty_agg_q,
                DistributedJoinConfig::default(),
                &metrics,
            )
            .await
            .expect("empty global agg must succeed");
            assert_eq!(
                empty_res.records.len(),
                1,
                "{label}: empty global agg = 1 row"
            );
            assert_eq!(empty_res.records[0].get("cnt"), Some(&Value::Integer(0)));
            assert_eq!(empty_res.records[0].get("s"), Some(&Value::Null));
            assert_eq!(empty_res.records[0].get("a"), Some(&Value::Null));
            assert_eq!(empty_res.records[0].get("mn"), Some(&Value::Null));
            assert_eq!(empty_res.records[0].get("mx"), Some(&Value::Null));

            let snap = metrics.snapshot();
            assert_eq!(snap.partial_agg_pushdown_total, 2, "{label}: 2 agg queries");
            assert_eq!(snap.topn_pushdown_total, 1, "{label}: 1 top-n query");
            assert_eq!(snap.errors_total, 0, "{label}: zero errors");
        }
    }

    #[tokio::test]
    async fn rpc_codec_rejects_malformed_oversized_and_unsupported_queries() {
        // 1. Non-prefixed SQL returns Ok(None).
        assert_eq!(
            decode_join_fragment_rpc("SELECT 1").expect("plain SQL"),
            None
        );

        // 2. Round-trip valid fragment request and reply.
        let req = DistributedJoinFragmentRequest::ScanRangeSlice {
            table: "users".to_owned(),
            range_id: 7,
            ownership_epoch: 3,
            pushed_filter: Some(JoinPredicate::Compare {
                lhs: JoinValueExpr::Column {
                    field: JoinFieldRef::unqualified("id"),
                },
                op: CompareOp::Ge,
                rhs: JoinValueExpr::Literal {
                    value: WireJoinValue::Int(10),
                },
            }),
            required_columns: Some(vec!["id".to_owned(), "name".to_owned()]),
            shuffle_partitions: Some(16),
            shuffle_key_columns: vec!["id".to_owned()],
            shuffle_preserve_nulls: true,
            soft_row_limit: None,
            soft_byte_limit: None,
            max_rows: 1_000,
        };
        let encoded = encode_join_fragment_rpc(&req).expect("encode req");
        assert!(encoded.starts_with(INTERNAL_DIST_JOIN_PREFIX));
        let decoded = decode_join_fragment_rpc(&encoded)
            .expect("decode req")
            .expect("present");
        assert_eq!(decoded, req);

        // 3. Malformed JSON, empty payload, and oversized envelope rejected cleanly.
        assert!(decode_join_fragment_rpc(INTERNAL_DIST_JOIN_PREFIX).is_err());
        assert!(
            decode_join_fragment_rpc(&format!("{INTERNAL_DIST_JOIN_PREFIX}{{not-json")).is_err()
        );
        let huge = format!(
            "{INTERNAL_DIST_JOIN_PREFIX}{}",
            "x".repeat(MAX_DIST_JOIN_RPC_BYTES)
        );
        assert!(decode_join_fragment_rpc(&huge).is_err());

        // 4. Excessive nesting depth rejected cleanly.
        let mut deep = JoinPredicate::IsNull {
            expr: JoinValueExpr::Column {
                field: JoinFieldRef::unqualified("x"),
            },
        };
        for _ in 0..=MAX_PREDICATE_DEPTH {
            deep = JoinPredicate::Not {
                inner: Box::new(deep),
            };
        }
        let deep_req = DistributedJoinFragmentRequest::ScanRangeSlice {
            table: "t".to_owned(),
            range_id: 1,
            ownership_epoch: 1,
            pushed_filter: Some(deep),
            required_columns: None,
            shuffle_partitions: None,
            shuffle_key_columns: Vec::new(),
            shuffle_preserve_nulls: false,
            soft_row_limit: None,
            soft_byte_limit: None,
            max_rows: 10,
        };
        assert!(encode_join_fragment_rpc(&deep_req).is_err());

        // 5. Unsupported LATERAL join & subquery rejected cleanly with InvalidOperation + error metric.
        let mut host = MockShardedJoinHost::new_three_node();
        let (u_cols, u_rows) = sample_users_rows();
        let (o_cols, o_rows) = sample_orders_rows();
        host.add_single_range_table("users", u_cols, u_rows, "node-1", 1, Some(6));
        host.add_single_range_table("orders", o_cols, o_rows, "node-2", 2, Some(7));

        let mut lateral_q = JoinQuery::new(
            QueryExpr::Table(TableQuery::new("users")),
            QueryExpr::Table(TableQuery::new("orders")),
            JoinCondition::new(
                FieldRef::column("users", "id"),
                FieldRef::column("orders", "user_id"),
            ),
        );
        lateral_q.lateral = true;

        let metrics = DistributedJoinMetrics::new();
        let err = execute_distributed_join(
            &host,
            &lateral_q,
            DistributedJoinConfig::default(),
            &metrics,
        )
        .await
        .expect_err("LATERAL must be rejected");
        assert!(matches!(err, RedDBError::InvalidOperation(_)));

        let mut subq_table = TableQuery::from_subquery(
            QueryExpr::Table(TableQuery::new("orders")),
            Some("sub".to_owned()),
        );
        subq_table.alias = Some("sub".to_owned());
        let subq_join = JoinQuery::new(
            QueryExpr::Table(TableQuery::new("users")),
            QueryExpr::Table(subq_table),
            JoinCondition::new(
                FieldRef::column("users", "id"),
                FieldRef::column("sub", "user_id"),
            ),
        );
        let err2 = execute_distributed_join(
            &host,
            &subq_join,
            DistributedJoinConfig::default(),
            &metrics,
        )
        .await
        .expect_err("derived subquery join must be rejected");
        assert!(matches!(err2, RedDBError::InvalidOperation(_)));

        let snap = metrics.snapshot();
        assert_eq!(snap.total, 2);
        assert_eq!(snap.errors_total, 2);
        let prom = metrics.to_prometheus_text();
        assert!(prom.contains("reddb_cluster_dist_join_total 2"));
        assert!(prom.contains("reddb_cluster_dist_join_errors_total 2"));
    }

    #[test]
    fn shuffle_partition_is_deterministic_and_null_keys_return_none() {
        let k_int = vec![Value::Integer(42), Value::text("us")];
        let k_uint = vec![Value::UnsignedInteger(42), Value::text("us")];
        let k_bigint = vec![Value::BigInt(42), Value::text("us")];
        let p1 = shuffle_partition_for_keys(&k_int, 16).expect("non-null key");
        let p2 = shuffle_partition_for_keys(&k_uint, 16).expect("non-null key");
        let p3 = shuffle_partition_for_keys(&k_bigint, 16).expect("non-null key");
        assert_eq!(p1, p2);
        assert_eq!(p2, p3);
        assert!(p1 < 16);

        assert_eq!(
            shuffle_partition_for_keys(&[Value::Null, Value::text("us")], 16),
            None
        );
        assert_eq!(
            shuffle_partition_for_keys(&[Value::Integer(1), Value::Float(f64::NAN)], 16),
            None
        );
    }

    fn multiway_users_rows() -> (Vec<String>, Vec<Vec<Value>>) {
        let u_cols = vec![
            "id".to_owned(),
            "name".to_owned(),
            "region".to_owned(),
            "active".to_owned(),
            "tier_id".to_owned(),
        ];
        let u_rows = vec![
            vec![
                Value::Integer(1),
                Value::text("alice"),
                Value::text("us"),
                Value::Boolean(true),
                Value::Integer(10),
            ],
            vec![
                Value::Integer(2),
                Value::text("bob"),
                Value::text("eu"),
                Value::Boolean(true),
                Value::Integer(20),
            ],
            vec![
                Value::Integer(3),
                Value::text("carol"),
                Value::text("us"),
                Value::Boolean(false),
                Value::Integer(10),
            ],
            vec![
                Value::Integer(4),
                Value::text("dave"),
                Value::text("ap"),
                Value::Boolean(true),
                Value::Integer(99),
            ],
            vec![
                Value::Integer(5),
                Value::text("eve"),
                Value::text("eu"),
                Value::Boolean(true),
                Value::Null,
            ],
        ];
        (u_cols, u_rows)
    }

    fn multiway_orders_rows() -> (Vec<String>, Vec<Vec<Value>>) {
        let o_cols = vec![
            "id".to_owned(),
            "user_id".to_owned(),
            "amount".to_owned(),
            "status".to_owned(),
        ];
        let o_rows = vec![
            vec![
                Value::Integer(101),
                Value::Integer(1),
                Value::Integer(50),
                Value::text("paid"),
            ],
            vec![
                Value::Integer(102),
                Value::Integer(1),
                Value::Integer(120),
                Value::text("paid"),
            ],
            vec![
                Value::Integer(103),
                Value::Integer(2),
                Value::Integer(70),
                Value::text("pending"),
            ],
            vec![
                Value::Integer(104),
                Value::Integer(3),
                Value::Integer(40),
                Value::text("paid"),
            ],
            vec![
                Value::Integer(105),
                Value::Integer(4),
                Value::Integer(30),
                Value::text("paid"),
            ],
        ];
        (o_cols, o_rows)
    }

    fn build_multiway_test_host(tiers_sharded: bool) -> MockShardedJoinHost {
        let mut host = MockShardedJoinHost::new_three_node();
        let (u_cols, u_rows) = multiway_users_rows();
        let (o_cols, o_rows) = multiway_orders_rows();
        let t_cols = vec!["id".to_owned(), "label".to_owned(), "discount".to_owned()];
        let t_rows = vec![
            vec![Value::Integer(10), Value::text("gold"), Value::Integer(15)],
            vec![Value::Integer(20), Value::text("silver"), Value::Integer(5)],
            vec![Value::Integer(30), Value::text("bronze"), Value::Integer(0)],
        ];
        let p_cols = vec!["id".to_owned(), "order_id".to_owned(), "method".to_owned()];
        let p_rows = vec![
            vec![
                Value::Integer(501),
                Value::Integer(101),
                Value::text("card"),
            ],
            vec![
                Value::Integer(502),
                Value::Integer(102),
                Value::text("wire"),
            ],
            vec![
                Value::Integer(503),
                Value::Integer(103),
                Value::text("card"),
            ],
        ];

        host.add_hash_sharded_table(
            "users",
            "id",
            u_cols,
            u_rows,
            ["node-1", "node-2", "node-3"],
            10,
            None,
        );
        host.add_hash_sharded_table(
            "orders",
            "user_id",
            o_cols,
            o_rows,
            ["node-1", "node-2", "node-3"],
            20,
            None,
        );
        if tiers_sharded {
            host.add_hash_sharded_table(
                "tiers",
                "id",
                t_cols,
                t_rows,
                ["node-2", "node-3", "node-1"],
                30,
                None,
            );
        } else {
            host.add_single_range_table("tiers", t_cols, t_rows, "node-2", 30, Some(3));
        }
        host.add_hash_sharded_table(
            "payments",
            "order_id",
            p_cols,
            p_rows,
            ["node-3", "node-1", "node-2"],
            40,
            None,
        );
        host
    }

    #[tokio::test]
    async fn multiway_three_table_inner_join_broadcast_and_shuffle() {
        let sql = "SELECT u.name, o.id AS order_id, o.amount, t.label \
                   FROM users u \
                   INNER JOIN orders o ON u.id = o.user_id \
                   INNER JOIN tiers t ON u.tier_id = t.id \
                   ORDER BY o.id ASC";
        let query = parse_join_sql(sql);
        let expected_rows = vec![
            vec![
                Value::text("alice"),
                Value::Integer(101),
                Value::Integer(50),
                Value::text("gold"),
            ],
            vec![
                Value::text("alice"),
                Value::Integer(102),
                Value::Integer(120),
                Value::text("gold"),
            ],
            vec![
                Value::text("bob"),
                Value::Integer(103),
                Value::Integer(70),
                Value::text("silver"),
            ],
            vec![
                Value::text("carol"),
                Value::Integer(104),
                Value::Integer(40),
                Value::text("gold"),
            ],
        ];

        for tiers_sharded in [false, true] {
            let host = build_multiway_test_host(tiers_sharded);
            let cfg = DistributedJoinConfig::default();
            let plan =
                plan_multiway_distributed_join(&host, &query, cfg).expect("plan 3-table inner");
            let MultiWayJoinPlan::Staged {
                ref stage0,
                ref stages,
                ..
            } = plan
            else {
                panic!("3-table join must produce MultiWayJoinPlan::Staged");
            };
            assert!(matches!(stage0.strategy, JoinStrategy::Colocated { .. }));
            assert_eq!(stages.len(), 1);
            if tiers_sharded {
                assert!(matches!(
                    stages[0].strategy,
                    JoinStrategy::HashShuffle { .. }
                ));
            } else {
                assert!(matches!(stages[0].strategy, JoinStrategy::Broadcast { .. }));
            }

            let metrics = DistributedJoinMetrics::new();
            let res = execute_multiway_distributed_join(&host, &plan, cfg, &metrics)
                .await
                .expect("execute 3-table inner");
            assert_eq!(
                res.columns,
                vec!["u.name", "order_id", "o.amount", "t.label"]
            );
            assert_eq!(extract_rows(&res), expected_rows);
            assert_eq!(metrics.snapshot().errors_total, 0);
        }
    }

    #[tokio::test]
    async fn multiway_three_table_left_outer_join_preserves_nulls() {
        let host = build_multiway_test_host(false);
        let cfg = DistributedJoinConfig::default();
        let metrics = DistributedJoinMetrics::new();

        let sql = "SELECT u.id, u.name, o.id AS order_id, t.label \
                   FROM users u \
                   LEFT OUTER JOIN orders o ON u.id = o.user_id \
                   LEFT OUTER JOIN tiers t ON u.tier_id = t.id \
                   ORDER BY u.id ASC, o.id ASC";
        let query = parse_join_sql(sql);
        let plan =
            plan_multiway_distributed_join(&host, &query, cfg).expect("plan 3-table left outer");
        let res = execute_multiway_distributed_join(&host, &plan, cfg, &metrics)
            .await
            .expect("exec 3-table left outer");
        assert_eq!(
            extract_rows(&res),
            vec![
                vec![
                    Value::Integer(1),
                    Value::text("alice"),
                    Value::Integer(101),
                    Value::text("gold"),
                ],
                vec![
                    Value::Integer(1),
                    Value::text("alice"),
                    Value::Integer(102),
                    Value::text("gold"),
                ],
                vec![
                    Value::Integer(2),
                    Value::text("bob"),
                    Value::Integer(103),
                    Value::text("silver"),
                ],
                vec![
                    Value::Integer(3),
                    Value::text("carol"),
                    Value::Integer(104),
                    Value::text("gold"),
                ],
                vec![
                    Value::Integer(4),
                    Value::text("dave"),
                    Value::Integer(105),
                    Value::Null,
                ],
                vec![
                    Value::Integer(5),
                    Value::text("eve"),
                    Value::Null,
                    Value::Null,
                ],
            ]
        );
    }

    #[tokio::test]
    async fn multiway_three_table_left_outer_anti_join_refuses_right_pushdown() {
        let host = build_multiway_test_host(false);
        let cfg = DistributedJoinConfig::default();
        let metrics = DistributedJoinMetrics::new();
        let anti_sql = "SELECT u.id, u.name \
                        FROM users u \
                        LEFT OUTER JOIN orders o ON u.id = o.user_id \
                        LEFT OUTER JOIN tiers t ON u.tier_id = t.id \
                        WHERE t.label IS NULL \
                        ORDER BY u.id ASC";
        let anti_q = parse_join_sql(anti_sql);
        let anti_plan =
            plan_multiway_distributed_join(&host, &anti_q, cfg).expect("plan anti-join");
        let MultiWayJoinPlan::Staged {
            ref stages,
            ref residual_filter,
            ..
        } = anti_plan
        else {
            panic!("expected staged plan");
        };
        assert!(
            stages[0].right.pushed_filter.is_none(),
            "nullable right table filter must not push below LEFT OUTER JOIN"
        );
        assert!(residual_filter.is_some());
        let anti_res = execute_multiway_distributed_join(&host, &anti_plan, cfg, &metrics)
            .await
            .expect("exec 3-table anti-join");
        assert_eq!(
            extract_rows(&anti_res),
            vec![
                vec![Value::Integer(4), Value::text("dave")],
                vec![Value::Integer(5), Value::text("eve")],
            ]
        );
    }

    #[tokio::test]
    async fn multiway_three_table_where_group_by_having_order_by_limit() {
        let host = build_multiway_test_host(true);
        let cfg = DistributedJoinConfig::default();
        let metrics = DistributedJoinMetrics::new();

        let sql = "SELECT u.region, t.label, COUNT(*) AS cnt, SUM(o.amount) AS total_amt \
                   FROM users u \
                   INNER JOIN orders o ON u.id = o.user_id \
                   INNER JOIN tiers t ON u.tier_id = t.id \
                   WHERE u.active = true \
                   GROUP BY u.region, t.label \
                   HAVING SUM(o.amount) >= 70 \
                   ORDER BY total_amt DESC, u.region ASC \
                   LIMIT 1 OFFSET 0";
        let query = parse_join_sql(sql);
        let plan =
            plan_multiway_distributed_join(&host, &query, cfg).expect("plan grouped 3-table join");
        let res = execute_multiway_distributed_join(&host, &plan, cfg, &metrics)
            .await
            .expect("exec grouped 3-table join");
        assert_eq!(res.columns, vec!["u.region", "t.label", "cnt", "total_amt"]);
        assert_eq!(
            extract_rows(&res),
            vec![vec![
                Value::text("us"),
                Value::text("gold"),
                Value::Integer(2),
                Value::Integer(170),
            ]]
        );
    }

    #[tokio::test]
    async fn multiway_four_table_join_explain_and_max_table_limit() {
        let host = build_multiway_test_host(false);
        let cfg = DistributedJoinConfig::default();
        let metrics = DistributedJoinMetrics::new();

        let sql = "SELECT u.name, o.id AS order_id, t.label, p.method \
                   FROM users u \
                   INNER JOIN orders o ON u.id = o.user_id \
                   LEFT OUTER JOIN tiers t ON u.tier_id = t.id \
                   LEFT OUTER JOIN payments p ON o.id = p.order_id \
                   ORDER BY o.id ASC";
        let query = parse_join_sql(sql);
        let plan = plan_multiway_distributed_join(&host, &query, cfg).expect("plan 4-table join");
        let explain_nodes = explain_distributed_join_plan(&host, &plan);
        let stage_count = explain_nodes
            .iter()
            .filter(|n| n.op == "DistributedJoinStage")
            .count();
        let scan_count = explain_nodes
            .iter()
            .filter(|n| n.op == "DistributedRangeScan")
            .count();
        assert_eq!(stage_count, 3, "4-table join has 3 join stages");
        assert_eq!(scan_count, 4, "4-table join has 4 leaf range scans");

        let res = execute_multiway_distributed_join(&host, &plan, cfg, &metrics)
            .await
            .expect("exec 4-table join");
        assert_eq!(
            extract_rows(&res),
            vec![
                vec![
                    Value::text("alice"),
                    Value::Integer(101),
                    Value::text("gold"),
                    Value::text("card"),
                ],
                vec![
                    Value::text("alice"),
                    Value::Integer(102),
                    Value::text("gold"),
                    Value::text("wire"),
                ],
                vec![
                    Value::text("bob"),
                    Value::Integer(103),
                    Value::text("silver"),
                    Value::text("card"),
                ],
                vec![
                    Value::text("carol"),
                    Value::Integer(104),
                    Value::text("gold"),
                    Value::Null,
                ],
                vec![
                    Value::text("dave"),
                    Value::Integer(105),
                    Value::Null,
                    Value::Null,
                ],
            ]
        );
    }

    #[test]
    fn multiway_join_rejects_more_than_max_tables() {
        let host = build_multiway_test_host(false);
        let cfg = DistributedJoinConfig::default();
        let mut expr = QueryExpr::Table(TableQuery::new("t0"));
        for idx in 1..=MAX_MULTIWAY_JOIN_TABLES {
            let mut rhs = TableQuery::new(&format!("t{idx}"));
            let alias = format!("a{idx}");
            rhs.alias = Some(alias.clone());
            let prev = if idx == 1 {
                "t0".to_owned()
            } else {
                format!("a{}", idx - 1)
            };
            expr = QueryExpr::Join(JoinQuery::new(
                expr,
                QueryExpr::Table(rhs),
                JoinCondition::new(
                    FieldRef::column(&prev, "id"),
                    FieldRef::column(&alias, "id"),
                ),
            ));
        }
        let QueryExpr::Join(too_many) = expr else {
            panic!("expected JoinQuery");
        };
        let err = plan_multiway_distributed_join(&host, &too_many, cfg)
            .expect_err("9-table join must exceed MAX_MULTIWAY_JOIN_TABLES");
        assert!(matches!(err, RedDBError::InvalidOperation(_)));
    }

    #[tokio::test]
    async fn bounded_parallel_fanout_respects_limit_and_cancels_on_error() {
        use std::sync::atomic::AtomicUsize;

        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let mut futs: Vec<BoxJoinFuture<'static, RedDBResult<usize>>> = Vec::new();
        for idx in 0..24usize {
            let cur = Arc::clone(&in_flight);
            let peak = Arc::clone(&max_seen);
            futs.push(Box::pin(async move {
                let active = cur.fetch_add(1, AtomicOrdering::SeqCst) + 1;
                peak.fetch_max(active, AtomicOrdering::SeqCst);
                tokio::task::yield_now().await;
                cur.fetch_sub(1, AtomicOrdering::SeqCst);
                Ok(idx)
            }));
        }
        let values = try_join_all_bounded(futs, 4)
            .await
            .expect("bounded fanout must succeed");
        assert_eq!(values, (0..24usize).collect::<Vec<_>>());
        assert!(
            max_seen.load(AtomicOrdering::SeqCst) <= 4,
            "concurrency exceeded cap"
        );

        let started = Arc::new(AtomicUsize::new(0));
        let mut err_futs: Vec<BoxJoinFuture<'static, RedDBResult<usize>>> = Vec::new();
        for idx in 0..16usize {
            let s = Arc::clone(&started);
            err_futs.push(Box::pin(async move {
                s.fetch_add(1, AtomicOrdering::SeqCst);
                if idx == 1 {
                    return Err(RedDBError::Query("boom".into()));
                }
                tokio::task::yield_now().await;
                Ok(idx)
            }));
        }
        let err = try_join_all_bounded(err_futs, 3)
            .await
            .expect_err("error must short-circuit");
        assert!(err.to_string().contains("boom"));
        assert!(
            started.load(AtomicOrdering::SeqCst) <= 3,
            "remaining queued futures must not start after early error"
        );
    }
}
