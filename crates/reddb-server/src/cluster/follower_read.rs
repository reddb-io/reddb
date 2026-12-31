#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

use reddb_engine::hlc::{HlcTimestamp, DEFAULT_MAX_CLOCK_OFFSET_MS};
use reddb_rql::ast::{AsOfClause, QueryExpr, SystemTimeExpr};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FollowerReadEligibility {
    /// Local mirror safe time has already caught up to or passed `target_hlc`.
    ServeLocalMirror { safe_hlc: HlcTimestamp },
    /// Local mirror is a healthy installed replica, but its safe time still lags `target_hlc`.
    WaitForSafeTime {
        current_safe_hlc: Option<HlcTimestamp>,
        target_hlc: HlcTimestamp,
    },
    /// Local mirror cannot serve this follower read; route to the range owner instead.
    FallbackToOwner { reason: &'static str },
}

/// Evaluates whether a range replica can serve an `AS OF SYSTEM TIME` follower read locally
/// at `target_hlc`, must wait for HLC safe time to advance, or must fall back to the owner.
pub fn evaluate_mirror_follower_read(
    is_replica: bool,
    install_complete: bool,
    safe_hlc: Option<HlcTimestamp>,
    target_hlc: HlcTimestamp,
) -> FollowerReadEligibility {
    if !is_replica {
        return FollowerReadEligibility::FallbackToOwner {
            reason: "node_not_range_replica",
        };
    }
    if !install_complete {
        return FollowerReadEligibility::FallbackToOwner {
            reason: "mirror_install_incomplete",
        };
    }
    if target_hlc.is_zero() {
        return FollowerReadEligibility::FallbackToOwner {
            reason: "zero_target_hlc",
        };
    }
    match safe_hlc {
        Some(safe) if safe >= target_hlc => {
            FollowerReadEligibility::ServeLocalMirror { safe_hlc: safe }
        }
        current_safe_hlc => FollowerReadEligibility::WaitForSafeTime {
            current_safe_hlc,
            target_hlc,
        },
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FollowerReadMetricsSnapshot {
    pub local_mirror_reads_total: u64,
    pub owner_fallback_reads_total: u64,
    pub safe_time_waits_total: u64,
    pub rejected_stale_or_future_total: u64,
}

#[derive(Debug, Default)]
pub struct FollowerReadMetrics {
    local_mirror_reads_total: AtomicU64,
    owner_fallback_reads_total: AtomicU64,
    safe_time_waits_total: AtomicU64,
    rejected_stale_or_future_total: AtomicU64,
}

impl FollowerReadMetrics {
    pub const fn new() -> Self {
        Self {
            local_mirror_reads_total: AtomicU64::new(0),
            owner_fallback_reads_total: AtomicU64::new(0),
            safe_time_waits_total: AtomicU64::new(0),
            rejected_stale_or_future_total: AtomicU64::new(0),
        }
    }

    pub fn record_local_mirror_read(&self) {
        self.local_mirror_reads_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_owner_fallback_read(&self) {
        self.owner_fallback_reads_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_safe_time_wait(&self) {
        self.safe_time_waits_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_rejected_stale_or_future(&self) {
        self.rejected_stale_or_future_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> FollowerReadMetricsSnapshot {
        FollowerReadMetricsSnapshot {
            local_mirror_reads_total: self.local_mirror_reads_total.load(Ordering::Relaxed),
            owner_fallback_reads_total: self.owner_fallback_reads_total.load(Ordering::Relaxed),
            safe_time_waits_total: self.safe_time_waits_total.load(Ordering::Relaxed),
            rejected_stale_or_future_total: self
                .rejected_stale_or_future_total
                .load(Ordering::Relaxed),
        }
    }
}

/// Extracts a top-level `AS OF SYSTEM TIME` expression from a parsed RQL `QueryExpr`, if any.
pub fn extract_system_time_clause(expr: &QueryExpr) -> Option<&SystemTimeExpr> {
    match expr {
        QueryExpr::Table(table) => match table.as_of.as_ref() {
            Some(AsOfClause::SystemTime(system_time)) => Some(system_time),
            _ => None,
        },
        QueryExpr::Explain(explain) => extract_system_time_clause(&explain.inner),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_system_time_hlc_validates_bounds_and_offsets() {
        let now_ms = 1_700_000_100_000;
        let retention_ms = DEFAULT_FOLLOWER_READ_RETENTION_MS;

        let helper =
            resolve_system_time_hlc(&SystemTimeExpr::FollowerReadTimestamp, now_ms, retention_ms)
                .expect("follower_read_timestamp resolves");
        assert_eq!(helper, HlcTimestamp::new(now_ms - 4_800, 0));

        let rel = resolve_system_time_hlc(
            &SystemTimeExpr::RelativeOffsetMs(-5_000),
            now_ms,
            retention_ms,
        )
        .expect("relative offset resolves");
        assert_eq!(rel, HlcTimestamp::new(now_ms - 5_000, 0));

        let abs = resolve_system_time_hlc(
            &SystemTimeExpr::AbsoluteUnixMs(1_700_000_090_000),
            now_ms,
            retention_ms,
        )
        .expect("absolute timestamp resolves");
        assert_eq!(abs, HlcTimestamp::new(1_700_000_090_000, 0));

        // Within clock-skew future tolerance (+500ms) is allowed; +501ms is rejected.
        let skew_ok = resolve_system_time_hlc(
            &SystemTimeExpr::AbsoluteUnixMs(1_700_000_100_500),
            now_ms,
            retention_ms,
        )
        .expect("within skew tolerance");
        assert_eq!(skew_ok, HlcTimestamp::new(1_700_000_100_500, 0));

        let future_err = resolve_system_time_hlc(
            &SystemTimeExpr::AbsoluteUnixMs(1_700_000_100_501),
            now_ms,
            retention_ms,
        )
        .expect_err("beyond future tolerance must fail");
        assert!(matches!(
            future_err,
            FollowerReadError::FutureTimestamp { .. }
        ));

        let stale_abs = resolve_system_time_hlc(
            &SystemTimeExpr::AbsoluteUnixMs(1_700_000_039_999),
            now_ms,
            retention_ms,
        )
        .expect_err("older than retention floor must fail");
        assert!(matches!(
            stale_abs,
            FollowerReadError::BeforeRetentionWindow { .. }
        ));

        let stale_rel = resolve_system_time_hlc(
            &SystemTimeExpr::RelativeOffsetMs(-65_000),
            now_ms,
            retention_ms,
        )
        .expect_err("relative offset beyond retention must fail");
        assert!(matches!(
            stale_rel,
            FollowerReadError::BeforeRetentionWindow { .. }
        ));

        let pos_rel = resolve_system_time_hlc(
            &SystemTimeExpr::RelativeOffsetMs(1_000),
            now_ms,
            retention_ms,
        )
        .expect_err("positive relative offset must fail");
        assert_eq!(
            pos_rel,
            FollowerReadError::InvalidOffsetMs { offset_ms: 1_000 }
        );

        let neg_abs =
            resolve_system_time_hlc(&SystemTimeExpr::AbsoluteUnixMs(-1), now_ms, retention_ms)
                .expect_err("negative absolute timestamp must fail");
        assert_eq!(
            neg_abs,
            FollowerReadError::NegativeTimestampMs { timestamp_ms: -1 }
        );
    }

    #[test]
    fn evaluate_mirror_follower_read_classifies_all_states() {
        let target = HlcTimestamp::new(1_700_000_000_100, 0);
        let caught_up = HlcTimestamp::new(1_700_000_000_100, 0);
        let ahead = HlcTimestamp::new(1_700_000_000_200, 0);
        let lagging = HlcTimestamp::new(1_700_000_000_050, 0);

        assert_eq!(
            evaluate_mirror_follower_read(false, true, Some(ahead), target),
            FollowerReadEligibility::FallbackToOwner {
                reason: "node_not_range_replica"
            }
        );
        assert_eq!(
            evaluate_mirror_follower_read(true, false, Some(ahead), target),
            FollowerReadEligibility::FallbackToOwner {
                reason: "mirror_install_incomplete"
            }
        );
        assert_eq!(
            evaluate_mirror_follower_read(true, true, Some(ahead), HlcTimestamp::MIN),
            FollowerReadEligibility::FallbackToOwner {
                reason: "zero_target_hlc"
            }
        );
        assert_eq!(
            evaluate_mirror_follower_read(true, true, Some(caught_up), target),
            FollowerReadEligibility::ServeLocalMirror {
                safe_hlc: caught_up
            }
        );
        assert_eq!(
            evaluate_mirror_follower_read(true, true, Some(ahead), target),
            FollowerReadEligibility::ServeLocalMirror { safe_hlc: ahead }
        );
        assert_eq!(
            evaluate_mirror_follower_read(true, true, Some(lagging), target),
            FollowerReadEligibility::WaitForSafeTime {
                current_safe_hlc: Some(lagging),
                target_hlc: target
            }
        );
        assert_eq!(
            evaluate_mirror_follower_read(true, true, None, target),
            FollowerReadEligibility::WaitForSafeTime {
                current_safe_hlc: None,
                target_hlc: target
            }
        );
    }

    #[test]
    fn follower_read_metrics_and_ast_extractor_behave_accurately() {
        let metrics = FollowerReadMetrics::new();
        metrics.record_local_mirror_read();
        metrics.record_local_mirror_read();
        metrics.record_owner_fallback_read();
        metrics.record_safe_time_wait();
        metrics.record_rejected_stale_or_future();
        assert_eq!(
            metrics.snapshot(),
            FollowerReadMetricsSnapshot {
                local_mirror_reads_total: 2,
                owner_fallback_reads_total: 1,
                safe_time_waits_total: 1,
                rejected_stale_or_future_total: 1,
            }
        );

        let parsed =
            reddb_rql::parser::parse("SELECT * FROM ledger WHERE id = 1 AS OF SYSTEM TIME '-5s'")
                .expect("parse AS OF SYSTEM TIME");
        assert_eq!(
            extract_system_time_clause(&parsed.query),
            Some(&SystemTimeExpr::RelativeOffsetMs(-5_000))
        );

        let explain = reddb_rql::parser::parse(
            "EXPLAIN SELECT * FROM ledger AS OF SYSTEM TIME follower_read_timestamp()",
        )
        .expect("parse EXPLAIN AS OF SYSTEM TIME");
        assert_eq!(
            extract_system_time_clause(&explain.query),
            Some(&SystemTimeExpr::FollowerReadTimestamp)
        );

        let plain = reddb_rql::parser::parse("SELECT * FROM ledger").expect("parse plain");
        assert_eq!(extract_system_time_clause(&plain.query), None);
    }
}

#[cfg(all(test, feature = "server", not(target_family = "wasm")))]
mod e2e_runtime_tests {
    use std::thread;
    use std::time::Duration;

    use reddb_types::Value;

    use crate::runtime::RedDBRuntime;

    fn now_unix_ms() -> u64 {
        u64::try_from(reddb_engine::query::runtime::temporal::current_unix_ms()).unwrap_or(0)
    }

    fn query_balances(rt: &RedDBRuntime, sql: &str) -> Vec<i64> {
        let res = rt.execute_query(sql).expect("execute historical query");
        res.result
            .records
            .iter()
            .map(|rec| match rec.get("balance") {
                Some(Value::Integer(n)) => *n,
                Some(Value::BigInt(n)) => *n,
                other => panic!("expected integer balance, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn as_of_system_time_reads_historical_versions_across_insert_update_delete_without_vcs() {
        let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
        rt.execute_query("SET CONFIG runtime.mvcc.follower_read_retention_ms = 60000")
            .expect("enable follower-read MVCC retention");
        rt.execute_query("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER)")
            .expect("create table");

        let t_before_insert = now_unix_ms();
        thread::sleep(Duration::from_millis(15));

        rt.execute_query("INSERT INTO accounts (id, balance) VALUES (1, 100)")
            .expect("insert v1");
        thread::sleep(Duration::from_millis(15));
        let t_after_v1 = now_unix_ms();
        thread::sleep(Duration::from_millis(15));

        rt.execute_query("UPDATE accounts SET balance = 250 WHERE id = 1")
            .expect("update v2");
        thread::sleep(Duration::from_millis(15));
        let t_after_v2 = now_unix_ms();
        thread::sleep(Duration::from_millis(15));

        rt.execute_query("DELETE FROM accounts WHERE id = 1")
            .expect("delete v2");
        thread::sleep(Duration::from_millis(15));
        let t_after_delete = now_unix_ms();

        // Explicit VACUUM must honor follower_read_retention_ms and preserve recent versions.
        rt.execute_query("VACUUM accounts")
            .expect("vacuum under retention floor");

        assert!(query_balances(
            &rt,
            &format!("SELECT balance FROM accounts AS OF SYSTEM TIME {t_before_insert}")
        )
        .is_empty());
        assert_eq!(
            query_balances(
                &rt,
                &format!("SELECT balance FROM accounts AS OF SYSTEM TIME {t_after_v1}")
            ),
            vec![100]
        );
        assert_eq!(
            query_balances(
                &rt,
                &format!(
                    "SELECT balance FROM accounts WHERE id = 1 AS OF SYSTEM TIME {t_after_v2}"
                )
            ),
            vec![250]
        );
        assert!(query_balances(
            &rt,
            &format!("SELECT balance FROM accounts AS OF SYSTEM TIME {t_after_delete}")
        )
        .is_empty());
        assert!(query_balances(&rt, "SELECT balance FROM accounts").is_empty());

        // Future timestamp beyond clock-skew tolerance and stale timestamp beyond retention fail.
        let far_future = now_unix_ms().saturating_add(60_000);
        assert!(rt
            .execute_query(&format!(
                "SELECT balance FROM accounts AS OF SYSTEM TIME {far_future}"
            ))
            .is_err());

        let too_old = now_unix_ms().saturating_sub(120_000);
        assert!(rt
            .execute_query(&format!(
                "SELECT balance FROM accounts AS OF SYSTEM TIME {too_old}"
            ))
            .is_err());
    }
}
