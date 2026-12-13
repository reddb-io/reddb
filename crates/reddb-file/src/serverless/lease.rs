use super::*;

use serde_json::{json, Value as JsonValue};
use std::sync::atomic::{AtomicU64, Ordering};

pub const SERVERLESS_WRITER_LEASE_DEFAULT_TERM: u64 = 1;
static SERVERLESS_WRITER_LEASE_TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessWriterLease {
    pub database_key: String,
    pub holder_id: String,
    pub term: u64,
    pub generation: u64,
    pub acquired_at_ms: u64,
    pub expires_at_ms: u64,
}

impl ServerlessWriterLease {
    pub fn is_expired(&self, now_ms: u64) -> bool {
        self.expires_at_ms <= now_ms
    }

    pub fn fenced_by_term(&self, current_term: u64) -> bool {
        self.term < current_term
    }

    pub fn fencing_token(&self) -> (u64, u64) {
        (self.term, self.generation)
    }
}

pub fn serverless_writer_lease_key(prefix: &str, database_key: &str) -> String {
    format!("{prefix}{database_key}.lease.json")
}

pub fn serverless_writer_lease_temp_path(
    kind: &str,
    process_id: u32,
    now_unix_nanos: u128,
    unique: u64,
) -> PathBuf {
    crate::host::scratch_dir().join(format!(
        "reddb-lease-{kind}-{process_id}-{now_unix_nanos}-{unique}.json"
    ))
}

#[derive(Debug)]
pub struct ServerlessWriterLeaseTempFile {
    path: PathBuf,
}

impl ServerlessWriterLeaseTempFile {
    pub fn new(kind: &str) -> Self {
        let unique = SERVERLESS_WRITER_LEASE_TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        Self::with_clock(kind, crate::host::instance_id(), now_unix_nanos(), unique)
    }

    pub fn with_clock(kind: &str, process_id: u32, now_unix_nanos: u128, unique: u64) -> Self {
        Self {
            path: serverless_writer_lease_temp_path(kind, process_id, now_unix_nanos, unique),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn write_bytes(&self, bytes: &[u8]) -> RdbFileResult<()> {
        Ok(fs::write(&self.path, bytes)?)
    }

    pub fn read_bytes(&self) -> RdbFileResult<Vec<u8>> {
        Ok(fs::read(&self.path)?)
    }

    pub fn cleanup(&self) -> RdbFileResult<()> {
        remove_file_if_exists(&self.path)
    }
}

impl Drop for ServerlessWriterLeaseTempFile {
    fn drop(&mut self) {
        let _ = self.cleanup();
    }
}

fn now_unix_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

pub fn encode_serverless_writer_lease_json(
    lease: &ServerlessWriterLease,
) -> RdbFileResult<Vec<u8>> {
    let value = json!({
        "database_key": lease.database_key,
        "holder_id": lease.holder_id,
        "term": lease.term,
        "generation": lease.generation,
        "acquired_at_ms": lease.acquired_at_ms,
        "expires_at_ms": lease.expires_at_ms,
    });
    serde_json::to_vec(&value).map_err(|err| invalid(format!("encode writer lease: {err}")))
}

pub fn decode_serverless_writer_lease_json(bytes: &[u8]) -> RdbFileResult<ServerlessWriterLease> {
    let value: JsonValue = serde_json::from_slice(bytes)
        .map_err(|err| invalid(format!("decode writer lease json: {err}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid("lease json is not an object"))?;
    Ok(ServerlessWriterLease {
        database_key: json_req_str(object, "database_key")?,
        holder_id: json_req_str(object, "holder_id")?,
        term: object
            .get("term")
            .and_then(JsonValue::as_u64)
            .unwrap_or(SERVERLESS_WRITER_LEASE_DEFAULT_TERM),
        generation: json_req_u64(object, "generation")?,
        acquired_at_ms: json_req_u64(object, "acquired_at_ms")?,
        expires_at_ms: json_req_u64(object, "expires_at_ms")?,
    })
}

#[cfg(test)]
mod clock_skew_tests {
    use super::*;
    use crate::clock::{Clock, SimClock};

    const SEED_MS: u64 = 1_710_033_000_000;
    const LEASE_DURATION_MS: u64 = 5_000;

    fn make_lease(acquired_at_ms: u64) -> ServerlessWriterLease {
        ServerlessWriterLease {
            database_key: "test-db".to_string(),
            holder_id: "holder-A".to_string(),
            term: 1,
            generation: 1,
            acquired_at_ms,
            expires_at_ms: acquired_at_ms + LEASE_DURATION_MS,
        }
    }

    #[test]
    fn clock_skew_and_term_fencing_enforce_single_writer_semantics() {
        let skew_ms = 2 * 3_600_000u64;
        let coordinator = SimClock::from_seed(SEED_MS);
        let holder = SimClock::from_seed(SEED_MS - skew_ms);
        let lease = make_lease(coordinator.now_unix_millis());

        coordinator.advance_ms(6_000);
        holder.advance_ms(6_000);
        assert!(lease.is_expired(coordinator.now_unix_millis()));
        assert!(!lease.is_expired(holder.now_unix_millis()));
        assert!(lease.is_expired(coordinator.now_unix_millis()));

        let fresh = make_lease(SEED_MS);
        assert!(!fresh.is_expired(SEED_MS));
        assert!(fresh.fenced_by_term(2));
        let _old_primary_clock = SimClock::from_seed(SEED_MS - 3_600_000);
        assert!(fresh.fenced_by_term(2));
    }

    #[test]
    fn simclock_reproducibility_and_timezone_shifts() {
        let clock_a = SimClock::from_seed(SEED_MS);
        let clock_b = SimClock::from_seed(SEED_MS);
        clock_a.advance_ms(3_600_000);
        clock_b.advance_ms(3_600_000);
        assert_eq!(clock_a.now_unix_millis(), clock_b.now_unix_millis());
        let lease = make_lease(SEED_MS);
        assert!(lease.is_expired(clock_a.now_unix_millis()));
        assert!(lease.is_expired(clock_b.now_unix_millis()));

        let shifted = SimClock::from_seed(SEED_MS);
        let lease = make_lease(shifted.now_unix_millis());
        shifted.set_ms(SEED_MS + 3_600_000);
        assert!(lease.is_expired(shifted.now_unix_millis()));
        shifted.set_ms(SEED_MS + 1_000);
        assert!(!lease.is_expired(shifted.now_unix_millis()));
    }
}
