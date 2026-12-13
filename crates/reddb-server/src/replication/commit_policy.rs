//! Primary commit policies (PLAN.md Phase 11.4).
//!
//! `Local` — commit returns after the local WAL is durable (default;
//! current behaviour). No replica involvement at commit time.
//!
//! `RemoteWal` — commit returns after the WAL segment containing the
//! transaction has been archived to the remote backend. Bounds
//! durability to "survives a single-node loss as long as the remote
//! is reachable".
//!
//! `AckN(n)` — commit returns after `n` replicas have ack'd the
//! transaction's LSN via `ack_replica_lsn`. `n=0` is equivalent to
//! `Local`. The primary blocks the commit response until the count
//! is met or `RED_REPLICATION_ACK_TIMEOUT_MS` elapses.
//!
//! `Quorum` — commit returns after the configured `QuorumConfig`
//! reaches its durable commit watermark.
//!
//! `RemoteWal` has no durable publication waiter yet and is rejected before
//! mutation. Synchronous timeouts report an uncertain replica outcome after
//! local commit; `RED_COMMIT_FAIL_ON_TIMEOUT` no longer weakens the policy.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CommitPolicy {
    #[default]
    Local,
    RemoteWal,
    AckN(u32),
    Quorum,
}

impl CommitPolicy {
    pub fn from_env_strict() -> Result<Self, String> {
        match std::env::var("RED_PRIMARY_COMMIT_POLICY") {
            Ok(raw) => Self::parse_strict(&raw)
                .ok_or_else(|| format!("invalid RED_PRIMARY_COMMIT_POLICY: {raw}")),
            Err(std::env::VarError::NotPresent) => Ok(Self::Local),
            Err(_) => Err("RED_PRIMARY_COMMIT_POLICY must be valid UTF-8".into()),
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::RemoteWal => "remote_wal",
            Self::AckN(_) => "ack_n",
            Self::Quorum => "quorum",
        }
    }

    pub fn detail_label(self) -> String {
        match self {
            Self::AckN(n) => format!("ack_n={n}"),
            _ => self.label().to_string(),
        }
    }

    pub fn parse_strict(raw: &str) -> Option<Self> {
        let lower = raw.trim().to_ascii_lowercase();
        match lower.as_str() {
            "local" => Some(Self::Local),
            "remote_wal" => Some(Self::RemoteWal),
            "quorum" => Some(Self::Quorum),
            _ => lower
                .strip_prefix("ack_n=")?
                .parse::<u32>()
                .ok()
                .map(Self::AckN),
        }
    }

    /// Parse from `RED_PRIMARY_COMMIT_POLICY` env var. Accepts:
    /// `local` (default), `remote_wal`, `ack_n=N` (decimal),
    /// `quorum`. Unknown values fall back to `Local` with a warning.
    pub fn from_env() -> Self {
        match std::env::var("RED_PRIMARY_COMMIT_POLICY").ok() {
            Some(raw) => Self::parse(raw.trim()),
            None => Self::Local,
        }
    }

    pub fn parse(raw: &str) -> Self {
        if raw.is_empty() {
            return Self::Local;
        }
        Self::parse_strict(raw).unwrap_or_else(|| {
            tracing::warn!(
                target: "reddb::replication::commit_policy",
                value = %raw,
                "unknown RED_PRIMARY_COMMIT_POLICY; falling back to local"
            );
            Self::Local
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_policy_parse_strict_and_labels() {
        assert_eq!(CommitPolicy::default(), CommitPolicy::Local);
        for (raw, expected, label) in [
            ("local", CommitPolicy::Local, "local"),
            ("LOCAL", CommitPolicy::Local, "local"),
            ("remote_wal", CommitPolicy::RemoteWal, "remote_wal"),
            ("quorum", CommitPolicy::Quorum, "quorum"),
            ("ack_n=3", CommitPolicy::AckN(3), "ack_n"),
            ("ack_n=0", CommitPolicy::AckN(0), "ack_n"),
        ] {
            let parsed = CommitPolicy::parse(raw);
            assert_eq!(parsed, expected);
            assert_eq!(parsed.label(), label);
        }
        assert_eq!(CommitPolicy::AckN(5).label(), "ack_n");
        assert_eq!(
            CommitPolicy::parse_strict("ack_n=2"),
            Some(CommitPolicy::AckN(2))
        );
        for bad in ["nonsense", "ack_n=abc", ""] {
            assert_eq!(CommitPolicy::parse(bad), CommitPolicy::Local);
            assert_eq!(CommitPolicy::parse_strict(bad), None);
        }
    }
}
