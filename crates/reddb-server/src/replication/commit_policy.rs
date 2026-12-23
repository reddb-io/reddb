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
        if lower == "local" {
            return Some(Self::Local);
        }
        if lower == "remote_wal" {
            return Some(Self::RemoteWal);
        }
        if lower == "quorum" {
            return Some(Self::Quorum);
        }
        if let Some(n_str) = lower.strip_prefix("ack_n=") {
            return n_str.parse::<u32>().ok().map(Self::AckN);
        }
        None
    }
}

/// What the environment asks of commits. The server reads it once, when it starts.
#[derive(Debug, Clone)]
pub(crate) struct CommitSettings {
    pub(crate) policy: Result<CommitPolicy, String>,
    pub(crate) ack_timeout: std::time::Duration,
}

impl CommitSettings {
    pub(crate) fn from_env() -> Self {
        let policy = CommitPolicy::from_env_strict();
        if let Err(error) = &policy {
            tracing::warn!(target: "reddb::replication::commit_policy", "{error}");
        }
        let ack_timeout_ms = std::env::var("RED_REPLICATION_ACK_TIMEOUT_MS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(5_000);
        Self {
            policy,
            ack_timeout: std::time::Duration::from_millis(ack_timeout_ms),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_local() {
        assert_eq!(CommitPolicy::default(), CommitPolicy::Local);
    }

    #[test]
    fn parse_known_values() {
        for (raw, policy) in [
            ("local", CommitPolicy::Local),
            (" LOCAL ", CommitPolicy::Local),
            ("remote_wal", CommitPolicy::RemoteWal),
            ("quorum", CommitPolicy::Quorum),
            ("ack_n=3", CommitPolicy::AckN(3)),
            ("ack_n=0", CommitPolicy::AckN(0)),
        ] {
            assert_eq!(CommitPolicy::parse_strict(raw), Some(policy), "{raw}");
        }
    }

    #[test]
    fn label_round_trips_known_values() {
        assert_eq!(CommitPolicy::Local.label(), "local");
        assert_eq!(CommitPolicy::RemoteWal.label(), "remote_wal");
        assert_eq!(CommitPolicy::AckN(5).label(), "ack_n");
        assert_eq!(CommitPolicy::Quorum.label(), "quorum");
    }

    #[test]
    fn strict_parse_rejects_unknown_values() {
        assert_eq!(
            CommitPolicy::parse_strict("ack_n=2"),
            Some(CommitPolicy::AckN(2))
        );
        assert_eq!(CommitPolicy::parse_strict("nonsense"), None);
        assert_eq!(CommitPolicy::parse_strict("ack_n=abc"), None);
        assert_eq!(CommitPolicy::parse_strict(""), None);
    }
}
