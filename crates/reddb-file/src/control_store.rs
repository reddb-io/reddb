use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Mutex, MutexGuard};

use serde_json::{json, Value as JsonValue};

use crate::embedded::{RdbFileError, RdbFileResult};
use crate::AtomicU64;

pub const DEFAULT_FILE_TERM: u64 = 1;
pub const LAST_VOTE_TEMP_EXTENSION: &str = "lastvote.tmp";
pub const TERM_TEMP_EXTENSION: &str = "term.tmp";
pub const WATERMARK_TEMP_EXTENSION: &str = "watermark.tmp";
pub const CONTROL_PLANE_LOG_TEMP_EXTENSION: &str = "cplog.tmp";

fn invalid(msg: impl Into<String>) -> RdbFileError {
    RdbFileError::InvalidOperation(msg.into())
}

fn lock_unpoisoned(m: &Mutex<()>) -> MutexGuard<'_, ()> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn read_or_default<T>(
    path: &Path,
    decode: impl FnOnce(&[u8]) -> RdbFileResult<T>,
    default: impl FnOnce() -> T,
) -> RdbFileResult<T> {
    match fs::read(path) {
        Ok(bytes) => decode(&bytes),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(default()),
        Err(err) => Err(err.into()),
    }
}

fn encode_json(label: &str, value: &JsonValue) -> RdbFileResult<Vec<u8>> {
    serde_json::to_vec(value).map_err(|err| invalid(format!("serialize {label}: {err}")))
}

fn parse_json(label: &str, bytes: &[u8]) -> RdbFileResult<JsonValue> {
    serde_json::from_slice(bytes).map_err(|err| invalid(format!("parse {label}: {err}")))
}

fn req_u64(obj: &serde_json::Map<String, JsonValue>, key: &str, err: &str) -> RdbFileResult<u64> {
    obj.get(key)
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| invalid(err))
}

/// Closed tag discriminant for entries stored in [`FileControlPlaneLog`]
/// (ADR 0052: only control-plane metadata, never user data).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum DurableControlPlaneKind {
    MembershipChange = 1,
    OwnershipTransition = 2,
    LeaderConfiguration = 3,
}

impl DurableControlPlaneKind {
    pub fn from_u8(raw: u8) -> RdbFileResult<Self> {
        match raw {
            1 => Ok(Self::MembershipChange),
            2 => Ok(Self::OwnershipTransition),
            3 => Ok(Self::LeaderConfiguration),
            other => Err(invalid(format!(
                "invalid control-plane entry kind: {other}"
            ))),
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// One durable entry in the supervisor control-plane consensus log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableControlPlaneEntry {
    pub index: u64,
    pub term: u64,
    pub kind: DurableControlPlaneKind,
    pub payload: Vec<u8>,
}

/// Complete durable snapshot of the supervisor control-plane log.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DurableControlPlaneLogState {
    pub commit_index: u64,
    pub entries: Vec<DurableControlPlaneEntry>,
}

impl DurableControlPlaneLogState {
    pub fn last_index(&self) -> u64 {
        self.entries.last().map(|e| e.index).unwrap_or(0)
    }

    pub fn last_term(&self) -> u64 {
        self.entries.last().map(|e| e.term).unwrap_or(0)
    }

    pub fn encode(&self) -> RdbFileResult<Vec<u8>> {
        let entries_json: Vec<JsonValue> = self
            .entries
            .iter()
            .map(|e| {
                let payload_hex = hex::encode(&e.payload);
                json!({
                    "index": e.index,
                    "term": e.term,
                    "kind": e.kind.as_u8() as u64,
                    "payload_hex": payload_hex,
                })
            })
            .collect();
        encode_json(
            "control-plane log",
            &json!({ "commit_index": self.commit_index, "entries": entries_json }),
        )
    }

    pub fn decode(bytes: &[u8]) -> RdbFileResult<Self> {
        let value = parse_json("control-plane log", bytes)?;
        let obj = value
            .as_object()
            .ok_or_else(|| invalid("control-plane log must be a JSON object"))?;
        let commit_index = req_u64(
            obj,
            "commit_index",
            "control-plane log missing commit_index",
        )?;
        let raw_entries = obj
            .get("entries")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| invalid("control-plane log missing entries array"))?;
        let mut entries = Vec::with_capacity(raw_entries.len());
        for raw in raw_entries {
            let e = raw
                .as_object()
                .ok_or_else(|| invalid("control-plane entry must be a JSON object"))?;
            let index = req_u64(e, "index", "control-plane entry missing index")?;
            let term = req_u64(e, "term", "control-plane entry missing term")?;
            let kind_u64 = req_u64(e, "kind", "control-plane entry missing kind")?;
            let kind = DurableControlPlaneKind::from_u8(u8::try_from(kind_u64).map_err(|_| {
                invalid(format!("control-plane entry kind out of range: {kind_u64}"))
            })?)?;
            let payload_hex = e
                .get("payload_hex")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| invalid("control-plane entry missing payload_hex"))?;
            let payload = hex::decode(payload_hex).map_err(|err| match err {
                hex::FromHexError::OddLength => {
                    invalid("control-plane payload_hex must have even length")
                }
                _ => invalid("invalid hex character in control-plane payload"),
            })?;
            entries.push(DurableControlPlaneEntry {
                index,
                term,
                kind,
                payload,
            });
        }
        Ok(Self {
            commit_index,
            entries,
        })
    }
}

/// Durable, crash-safe file-backed control-plane consensus log.
///
/// Every mutation serializes through a mutex and atomically writes
/// temp-file -> `sync_all` -> rename -> parent-dir sync, matching
/// [`FileTermStore`] and [`FileLastVoteStore`].
pub struct FileControlPlaneLog {
    path: PathBuf,
    lock: Mutex<()>,
}

impl FileControlPlaneLog {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            lock: Mutex::new(()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn load_state(&self) -> RdbFileResult<DurableControlPlaneLogState> {
        let _guard = lock_unpoisoned(&self.lock);
        self.load_unlocked()
    }

    fn load_unlocked(&self) -> RdbFileResult<DurableControlPlaneLogState> {
        read_or_default(
            &self.path,
            DurableControlPlaneLogState::decode,
            DurableControlPlaneLogState::default,
        )
    }

    fn persist_unlocked(&self, state: &DurableControlPlaneLogState) -> RdbFileResult<()> {
        write_bytes_atomically(
            &self.path,
            CONTROL_PLANE_LOG_TEMP_EXTENSION,
            &state.encode()?,
        )
    }

    /// Append a new entry with the next monotonic 1-based index and sync to disk.
    pub fn append(
        &self,
        term: u64,
        kind: DurableControlPlaneKind,
        payload: Vec<u8>,
    ) -> RdbFileResult<DurableControlPlaneEntry> {
        let _guard = lock_unpoisoned(&self.lock);
        let mut state = self.load_unlocked()?;
        let entry = DurableControlPlaneEntry {
            index: state.last_index().saturating_add(1),
            term,
            kind,
            payload,
        };
        state.entries.push(entry.clone());
        self.persist_unlocked(&state)?;
        Ok(entry)
    }

    /// Replicate entries from a leader starting after `prev_log_index` (idempotent
    /// on matching `(index, term)`, truncating any conflicting uncommitted suffix)
    /// and advance `commit_index` monotonically.
    pub fn replicate_entries(
        &self,
        incoming: &[DurableControlPlaneEntry],
        leader_commit: u64,
    ) -> RdbFileResult<DurableControlPlaneLogState> {
        let _guard = lock_unpoisoned(&self.lock);
        let mut state = self.load_unlocked()?;
        let mut changed = false;

        // Heartbeats replay the entire log. Check the dense, one-based
        // layout once instead of scanning from the start for each entry.
        // Preserve the index search for noncanonical snapshots on disk.
        let dense = state
            .entries
            .iter()
            .enumerate()
            .all(|(pos, entry)| entry.index == pos as u64 + 1);
        for entry in incoming {
            if entry.index == 0 {
                return Err(invalid("control-plane log indices are 1-based"));
            }
            let position = if dense {
                usize::try_from(entry.index - 1)
                    .ok()
                    .filter(|&pos| pos < state.entries.len())
            } else {
                state.entries.iter().position(|e| e.index == entry.index)
            };
            if let Some(pos) = position {
                let existing = &state.entries[pos];
                if existing.term != entry.term
                    || existing.kind != entry.kind
                    || existing.payload != entry.payload
                {
                    if entry.index <= state.commit_index {
                        return Err(invalid(format!(
                            "cannot overwrite committed control-plane entry at index {}",
                            entry.index
                        )));
                    }
                    state.entries.truncate(pos);
                    state.entries.push(entry.clone());
                    changed = true;
                }
            } else if entry.index == state.last_index().saturating_add(1) {
                state.entries.push(entry.clone());
                changed = true;
            }
        }

        let bounded_commit = leader_commit.min(state.last_index());
        if bounded_commit > state.commit_index {
            state.commit_index = bounded_commit;
            changed = true;
        }
        if changed {
            self.persist_unlocked(&state)?;
        }
        Ok(state)
    }

    /// Advance `commit_index` monotonically up to `target_index` (capped at `last_index`).
    pub fn advance_commit_index(&self, target_index: u64) -> RdbFileResult<u64> {
        let _guard = lock_unpoisoned(&self.lock);
        let mut state = self.load_unlocked()?;
        let bounded = target_index.min(state.last_index());
        if bounded > state.commit_index {
            state.commit_index = bounded;
            self.persist_unlocked(&state)?;
        }
        Ok(state.commit_index)
    }
}

static ATOMIC_TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DurableLastVote {
    pub term: u64,
    pub voted_for: Option<String>,
}

impl DurableLastVote {
    pub fn new(term: u64, voted_for: Option<String>) -> Self {
        Self { term, voted_for }
    }

    pub fn encode(&self) -> RdbFileResult<Vec<u8>> {
        encode_json(
            "last-vote",
            &json!({ "term": self.term, "voted_for": self.voted_for }),
        )
    }

    pub fn decode(bytes: &[u8]) -> RdbFileResult<Self> {
        let value = parse_json("last-vote", bytes)?;
        let obj = value
            .as_object()
            .ok_or_else(|| invalid("last-vote json is not an object"))?;
        let term = req_u64(obj, "term", "missing term")?;
        let voted_for = match obj.get("voted_for") {
            None | Some(JsonValue::Null) => None,
            Some(JsonValue::String(id)) => Some(id.clone()),
            Some(_) => return Err(invalid("voted_for must be a string or null")),
        };
        Ok(Self { term, voted_for })
    }
}

pub struct FileLastVoteStore {
    path: PathBuf,
    write_lock: Mutex<()>,
}

impl FileLastVoteStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            write_lock: Mutex::new(()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn load_file(&self) -> RdbFileResult<DurableLastVote> {
        let _guard = lock_unpoisoned(&self.write_lock);
        read_or_default(
            &self.path,
            DurableLastVote::decode,
            DurableLastVote::default,
        )
    }

    pub fn persist_file(&self, vote: &DurableLastVote) -> RdbFileResult<()> {
        let _guard = lock_unpoisoned(&self.write_lock);
        write_bytes_atomically(&self.path, LAST_VOTE_TEMP_EXTENSION, &vote.encode()?)
    }
}

pub struct FileTermStore {
    path: PathBuf,
    default_term: u64,
    write_lock: Mutex<()>,
}

impl FileTermStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self::with_default_term(path, DEFAULT_FILE_TERM)
    }

    pub fn with_default_term(path: impl Into<PathBuf>, default_term: u64) -> Self {
        Self {
            path: path.into(),
            default_term,
            write_lock: Mutex::new(()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn load_file(&self) -> RdbFileResult<u64> {
        let _guard = lock_unpoisoned(&self.write_lock);
        read_or_default(
            &self.path,
            |b| decode_u64_field("term", "term", b),
            || self.default_term,
        )
    }

    pub fn persist_file(&self, term: u64) -> RdbFileResult<()> {
        let _guard = lock_unpoisoned(&self.write_lock);
        write_bytes_atomically(
            &self.path,
            TERM_TEMP_EXTENSION,
            &encode_u64_field("term", "term", term)?,
        )
    }
}

/// Durable monotonic commit-watermark store (used by witness nodes and
/// supervisor voters to reject lagging candidates across restarts).
pub struct FileWatermarkStore {
    path: PathBuf,
    write_lock: Mutex<()>,
}

impl FileWatermarkStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            write_lock: Mutex::new(()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn load_file(&self) -> RdbFileResult<u64> {
        let _guard = lock_unpoisoned(&self.write_lock);
        self.load_unlocked()
    }

    /// Persist `watermark` only if it strictly advances the stored value.
    /// Returns the effective monotonic watermark on disk.
    pub fn persist_monotonic(&self, watermark: u64) -> RdbFileResult<u64> {
        let _guard = lock_unpoisoned(&self.write_lock);
        let current = self.load_unlocked()?;
        if watermark <= current {
            return Ok(current);
        }
        write_bytes_atomically(
            &self.path,
            WATERMARK_TEMP_EXTENSION,
            &encode_u64_field("watermark", "commit_watermark", watermark)?,
        )?;
        Ok(watermark)
    }

    fn load_unlocked(&self) -> RdbFileResult<u64> {
        read_or_default(
            &self.path,
            |b| decode_u64_field("watermark", "commit_watermark", b),
            || 0,
        )
    }
}

fn encode_u64_field(label: &str, key: &str, value: u64) -> RdbFileResult<Vec<u8>> {
    let mut obj = serde_json::Map::with_capacity(1);
    obj.insert(key.to_string(), JsonValue::from(value));
    encode_json(label, &JsonValue::Object(obj))
}

fn decode_u64_field(label: &str, key: &str, bytes: &[u8]) -> RdbFileResult<u64> {
    parse_json(label, bytes)?
        .get(key)
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| invalid(format!("missing {key}")))
}

fn write_bytes_atomically(path: &Path, temp_extension: &str, bytes: &[u8]) -> RdbFileResult<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let unique = ATOMIC_TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("{}.{unique}.{temp_extension}", std::process::id()));
    {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    #[cfg(not(windows))]
    if let Some(parent) = path.parent() {
        if let Ok(dir) = fs::File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn last_vote_round_trips_and_defaults() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("lastvote.json");
        let store = FileLastVoteStore::new(&path);
        assert_eq!(
            store.load_file().expect("default"),
            DurableLastVote::default()
        );
        let vote = DurableLastVote::new(9, Some("replica-a".into()));
        store.persist_file(&vote).expect("persist");
        assert_eq!(
            FileLastVoteStore::new(&path).load_file().expect("load"),
            vote
        );
    }

    #[test]
    fn term_round_trips_and_defaults() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("term.json");
        let store = FileTermStore::with_default_term(&path, 3);
        assert_eq!(store.load_file().expect("default"), 3);
        store.persist_file(12).expect("persist");
        assert_eq!(FileTermStore::new(&path).load_file().expect("load"), 12);
    }

    #[test]
    fn watermark_store_is_monotonic_across_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("watermark.json");
        let store = FileWatermarkStore::new(&path);
        assert_eq!(store.load_file().expect("default"), 0);
        assert_eq!(store.persist_monotonic(42).expect("advance"), 42);
        assert_eq!(store.persist_monotonic(17).expect("no regress"), 42);
        assert_eq!(
            FileWatermarkStore::new(&path).load_file().expect("reopen"),
            42
        );
    }

    #[test]
    fn concurrent_term_and_vote_persists_do_not_collide() {
        let dir = tempfile::tempdir().expect("tempdir");
        let term_store = Arc::new(FileTermStore::new(dir.path().join("term.json")));
        let vote_store = Arc::new(FileLastVoteStore::new(dir.path().join("vote.json")));
        let handles: Vec<_> = (0..4u64)
            .map(|worker| {
                let (ts, vs) = (Arc::clone(&term_store), Arc::clone(&vote_store));
                std::thread::spawn(move || {
                    for step in 1..=16u64 {
                        let term = worker * 100 + step;
                        ts.persist_file(term).expect("concurrent term persist");
                        let _ = ts.load_file().expect("concurrent term load");
                        vs.persist_file(&DurableLastVote::new(
                            term,
                            Some(format!("node-{worker}")),
                        ))
                        .expect("concurrent vote persist");
                        let _ = vs.load_file().expect("concurrent vote load");
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().expect("worker join");
        }
        assert!(term_store.load_file().expect("final term") > 0);
        assert!(vote_store.load_file().expect("final vote").term > 0);
    }

    #[test]
    fn control_plane_replays_full_heartbeats_and_replaces_only_uncommitted_suffixes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("control-replay.json");
        let log = FileControlPlaneLog::new(&path);
        let mut entries: Vec<_> = (1..=256)
            .map(|index| DurableControlPlaneEntry {
                index,
                term: 1,
                kind: DurableControlPlaneKind::OwnershipTransition,
                payload: index.to_le_bytes().to_vec(),
            })
            .collect();
        let first = log.replicate_entries(&entries, 250).expect("initial log");
        assert_eq!(first.entries, entries);
        assert_eq!(log.replicate_entries(&entries, 249).expect("replay"), first);

        entries[250].term = 2;
        entries.truncate(252);
        let replaced = log
            .replicate_entries(&entries[250..], 252)
            .expect("new suffix");
        assert_eq!(replaced.entries, entries);
        assert_eq!(replaced.commit_index, 252);
        let mut invalid = entries[251].clone();
        invalid.index = 0;
        assert!(log.replicate_entries(&[invalid], 252).is_err());
        entries[251].payload.clear();
        assert!(log.replicate_entries(&entries, 252).is_err());
        assert_eq!(log.load_state().expect("unchanged log"), replaced);
    }

    #[test]
    fn control_plane_log_appends_replicates_and_protects_committed_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("cplog.json");
        let log = FileControlPlaneLog::new(&path);
        assert_eq!(
            log.load_state().expect("empty state"),
            DurableControlPlaneLogState::default()
        );

        let e1 = log
            .append(
                1,
                DurableControlPlaneKind::LeaderConfiguration,
                b"leader=node-1".to_vec(),
            )
            .expect("e1");
        assert_eq!(e1.index, 1);
        let e2 = log
            .append(
                1,
                DurableControlPlaneKind::OwnershipTransition,
                b"range=0,owner=node-1".to_vec(),
            )
            .expect("e2");
        assert_eq!(e2.index, 2);
        assert_eq!(log.advance_commit_index(1).expect("commit 1"), 1);

        // Uncommitted entry at index 2 can be replaced by a higher-term leader.
        let replacement = DurableControlPlaneEntry {
            index: 2,
            term: 2,
            kind: DurableControlPlaneKind::MembershipChange,
            payload: b"admit=node-3".to_vec(),
        };
        let state = log
            .replicate_entries(&[e1.clone(), replacement.clone()], 2)
            .expect("replicate");
        assert_eq!(state.commit_index, 2);
        assert_eq!(state.entries, vec![e1, replacement]);

        // Committed entry at index 1 must never be overwritten.
        let conflicting = DurableControlPlaneEntry {
            index: 1,
            term: 9,
            kind: DurableControlPlaneKind::LeaderConfiguration,
            payload: b"evil".to_vec(),
        };
        assert!(log.replicate_entries(&[conflicting], 2).is_err());

        let reopened = FileControlPlaneLog::new(&path)
            .load_state()
            .expect("reopen");
        assert_eq!(reopened.commit_index, 2);
        assert_eq!(reopened.entries.len(), 2);
    }
}
