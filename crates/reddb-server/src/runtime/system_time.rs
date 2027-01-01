use std::fmt;

use reddb_engine::hlc::{HlcTimestamp, DEFAULT_MAX_CLOCK_OFFSET_MS};
use reddb_rql::ast::SystemTimeExpr;

/// Default relative offset for `AS OF SYSTEM TIME follower_read_timestamp()` (-4.8s).
pub const DEFAULT_FOLLOWER_READ_OFFSET_MS: i64 = -4_800;

/// Default MVCC history retention floor for `AS OF SYSTEM TIME` follower reads (60s).
pub const DEFAULT_FOLLOWER_READ_RETENTION_MS: u64 = 60_000;

/// Maximum future clock-skew tolerance accepted for `AS OF SYSTEM TIME` targets (500ms).
pub const MAX_FOLLOWER_READ_FUTURE_TOLERANCE_MS: u64 = DEFAULT_MAX_CLOCK_OFFSET_MS;

const _: () = assert!(DEFAULT_FOLLOWER_READ_OFFSET_MS < 0);
const _: () = assert!(DEFAULT_FOLLOWER_READ_RETENTION_MS > 0);
const _: () = assert!(MAX_FOLLOWER_READ_FUTURE_TOLERANCE_MS == 500);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FollowerReadError {
    InvalidOffsetMs {
        offset_ms: i64,
    },
    NegativeTimestampMs {
        timestamp_ms: i64,
    },
    FutureTimestamp {
        target_ms: u64,
        now_ms: u64,
        max_future_tolerance_ms: u64,
    },
    BeforeRetentionWindow {
        target_ms: u64,
        retention_floor_ms: u64,
        retention_ms: u64,
    },
}

impl fmt::Display for FollowerReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidOffsetMs { offset_ms } => write!(
                f,
                "AS OF SYSTEM TIME relative offset {offset_ms}ms must be <= 0"
            ),
            Self::NegativeTimestampMs { timestamp_ms } => write!(
                f,
                "AS OF SYSTEM TIME epoch timestamp {timestamp_ms}ms must be non-negative"
            ),
            Self::FutureTimestamp {
                target_ms,
                now_ms,
                max_future_tolerance_ms,
            } => write!(
                f,
                "AS OF SYSTEM TIME target {target_ms}ms exceeds current wall time {now_ms}ms \
                 plus maximum clock-skew tolerance {max_future_tolerance_ms}ms"
            ),
            Self::BeforeRetentionWindow {
                target_ms,
                retention_floor_ms,
                retention_ms,
            } => write!(
                f,
                "AS OF SYSTEM TIME target {target_ms}ms precedes MVCC follower-read retention \
                 floor {retention_floor_ms}ms (retention window {retention_ms}ms)"
            ),
        }
    }
}

impl std::error::Error for FollowerReadError {}

/// Resolves an RQL `SystemTimeExpr` against local wall time (`now_ms`) and the node's MVCC
/// follower-read retention window (`retention_ms`).
pub fn resolve_system_time_hlc(
    expr: &SystemTimeExpr,
    now_ms: u64,
    retention_ms: u64,
) -> Result<HlcTimestamp, FollowerReadError> {
    let retention_floor_ms = now_ms.saturating_sub(retention_ms);
    let target_ms = match *expr {
        SystemTimeExpr::FollowerReadTimestamp => {
            let offset_abs = DEFAULT_FOLLOWER_READ_OFFSET_MS.unsigned_abs();
            let target_ms = now_ms.saturating_sub(offset_abs);
            if retention_ms > 0 && offset_abs > retention_ms {
                return Err(FollowerReadError::BeforeRetentionWindow {
                    target_ms,
                    retention_floor_ms,
                    retention_ms,
                });
            }
            target_ms
        }
        SystemTimeExpr::RelativeOffsetMs(offset_ms) => {
            if offset_ms > 0 {
                return Err(FollowerReadError::InvalidOffsetMs { offset_ms });
            }
            let offset_abs = offset_ms.unsigned_abs();
            let target_ms = now_ms.saturating_sub(offset_abs);
            if retention_ms > 0 && offset_abs > retention_ms {
                return Err(FollowerReadError::BeforeRetentionWindow {
                    target_ms,
                    retention_floor_ms,
                    retention_ms,
                });
            }
            target_ms
        }
        SystemTimeExpr::AbsoluteUnixMs(timestamp_ms) => {
            let Ok(target_ms) = u64::try_from(timestamp_ms) else {
                return Err(FollowerReadError::NegativeTimestampMs { timestamp_ms });
            };
            let max_allowed_ms = now_ms.saturating_add(MAX_FOLLOWER_READ_FUTURE_TOLERANCE_MS);
            if target_ms > max_allowed_ms {
                return Err(FollowerReadError::FutureTimestamp {
                    target_ms,
                    now_ms,
                    max_future_tolerance_ms: MAX_FOLLOWER_READ_FUTURE_TOLERANCE_MS,
                });
            }
            if retention_ms > 0 && target_ms < retention_floor_ms {
                return Err(FollowerReadError::BeforeRetentionWindow {
                    target_ms,
                    retention_floor_ms,
                    retention_ms,
                });
            }
            target_ms
        }
    };
    Ok(HlcTimestamp::new(target_ms, 0))
}
