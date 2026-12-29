use std::time::Duration;

#[derive(Debug, Clone, Default)]
pub struct ResourceLimits {
    pub max_db_size_bytes: Option<u64>,

    pub max_connections: Option<u64>,

    pub max_memory_bytes: Option<u64>,

    pub max_qps: Option<u64>,

    pub max_query_duration: Option<Duration>,

    pub max_concurrent_queries: Option<u64>,

    pub max_result_bytes: Option<u64>,

    pub max_batch_size: Option<u64>,

    pub disk_reserve_bytes: Option<u64>,
}

impl ResourceLimits {
    pub(crate) fn read_execution_limits_enabled(&self) -> bool {
        self.max_query_duration
            .is_some_and(|value| !value.is_zero())
            || self.max_concurrent_queries.is_some_and(|value| value > 0)
    }
    pub fn from_env() -> Self {
        let mut out = Self {
            max_db_size_bytes: Self::read_u64("MAX_DB_SIZE_BYTES"),
            max_connections: Self::read_u64("MAX_CONNECTIONS"),
            max_memory_bytes: Self::read_u64("MAX_MEMORY_MB")
                .map(|mb| mb.saturating_mul(1_048_576)),
            max_qps: Self::read_u64("MAX_QPS"),
            max_query_duration: Self::read_u64("MAX_QUERY_DURATION_MS").map(Duration::from_millis),
            max_concurrent_queries: Self::read_u64("MAX_CONCURRENT_QUERIES"),
            max_result_bytes: Self::read_u64("MAX_RESULT_BYTES"),
            max_batch_size: Self::read_u64("MAX_BATCH_SIZE"),
            disk_reserve_bytes: Self::read_u64("DISK_RESERVE_BYTES"),
        };

        if out.max_memory_bytes.is_none() {
            out.max_memory_bytes = read_cgroup_memory_max();
        }

        out
    }

    fn read_u64(suffix: &str) -> Option<u64> {
        std::env::var(format!("RED_{suffix}"))
            .or_else(|_| std::env::var(format!("REDDB_{suffix}")))
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
    }

    pub fn db_size_exceeded(&self, current_bytes: u64) -> bool {
        match self.max_db_size_bytes {
            Some(limit) if limit > 0 => current_bytes > limit,
            _ => false,
        }
    }

    pub fn batch_size_exceeded(&self, requested: usize) -> bool {
        match self.max_batch_size {
            Some(limit) if limit > 0 => (requested as u64) > limit,
            _ => false,
        }
    }

    pub fn check_disk_headroom(
        &self,
        path: &str,
        available_bytes: u64,
        threshold_bytes: u64,
    ) -> bool {
        if threshold_bytes > 0 && available_bytes < threshold_bytes {
            crate::telemetry::operator_event::OperatorEvent::DiskSpaceCritical {
                path: path.to_string(),
                available_bytes,
                threshold_bytes,
            }
            .emit_global();
            true
        } else {
            false
        }
    }
}

fn read_cgroup_memory_max() -> Option<u64> {
    let (v2, v1) = crate::utils::cgroup_memory::limits();
    v2.or(v1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_set(key: &str, value: &str) {
        unsafe {
            std::env::set_var(key, value);
        }
    }
    fn env_unset(key: &str) {
        unsafe {
            std::env::remove_var(key);
        }
    }

    #[test]
    fn from_env_reads_max_db_size() {
        env_set("RED_MAX_DB_SIZE_BYTES", "1073741824");
        let limits = ResourceLimits::from_env();
        env_unset("RED_MAX_DB_SIZE_BYTES");
        assert_eq!(limits.max_db_size_bytes, Some(1_073_741_824));
    }

    #[test]
    fn legacy_reddb_prefix_is_accepted() {
        env_set("REDDB_MAX_BATCH_SIZE", "10000");
        let limits = ResourceLimits::from_env();
        env_unset("REDDB_MAX_BATCH_SIZE");
        assert_eq!(limits.max_batch_size, Some(10_000));
    }

    #[test]
    fn unset_env_yields_no_limit() {
        env_unset("RED_MAX_QPS");
        env_unset("REDDB_MAX_QPS");
        let limits = ResourceLimits::from_env();
        assert!(limits.max_qps.is_none());
    }

    #[test]
    fn db_size_exceeded_respects_zero_as_unbounded() {
        let limits = ResourceLimits {
            max_db_size_bytes: Some(0),
            ..Default::default()
        };
        assert!(!limits.db_size_exceeded(u64::MAX));
    }

    #[test]
    fn db_size_exceeded_triggers_above_limit() {
        let limits = ResourceLimits {
            max_db_size_bytes: Some(1024),
            ..Default::default()
        };
        assert!(!limits.db_size_exceeded(1024));
        assert!(limits.db_size_exceeded(1025));
    }

    #[test]
    fn memory_mb_converts_to_bytes() {
        env_set("RED_MAX_MEMORY_MB", "256");
        let limits = ResourceLimits::from_env();
        env_unset("RED_MAX_MEMORY_MB");
        assert_eq!(limits.max_memory_bytes, Some(256 * 1024 * 1024));
    }

    #[test]
    fn query_duration_parses_to_duration() {
        env_set("RED_MAX_QUERY_DURATION_MS", "30000");
        let limits = ResourceLimits::from_env();
        env_unset("RED_MAX_QUERY_DURATION_MS");
        assert_eq!(limits.max_query_duration, Some(Duration::from_secs(30)));
    }
}
