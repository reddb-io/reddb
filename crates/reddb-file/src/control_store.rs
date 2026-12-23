use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Mutex, RwLock};

use serde_json::Value as JsonValue;

use crate::embedded::{RdbFileError, RdbFileResult};
use crate::AtomicU64;

pub const DEFAULT_FILE_TERM: u64 = 1;
pub const LAST_VOTE_TEMP_EXTENSION: &str = "lastvote.tmp";
pub const TERM_TEMP_EXTENSION: &str = "term.tmp";
pub const WATERMARK_TEMP_EXTENSION: &str = "watermark.tmp";
pub const CONTROL_PLANE_LOG_TEMP_EXTENSION: &str = "cplog.tmp";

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
            other => Err(RdbFileError::InvalidOperation(format!(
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
        let mut entries_json = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            let mut obj = serde_json::Map::new();
            obj.insert("index".to_string(), JsonValue::Number(entry.index.into()));
            obj.insert("term".to_string(), JsonValue::Number(entry.term.into()));
            obj.insert(
                "kind".to_string(),
                JsonValue::Number((entry.kind.as_u8() as u64).into()),
            );
            obj.insert(
                "payload_hex".to_string(),
                JsonValue::String(reddb_types::encoding::hex::encode(&entry.payload)),
            );
            entries_json.push(JsonValue::Object(obj));
        }
        let mut root = serde_json::Map::new();
        root.insert(
            "commit_index".to_string(),
            JsonValue::Number(self.commit_index.into()),
        );
        root.insert("entries".to_string(), JsonValue::Array(entries_json));
        serde_json::to_vec(&JsonValue::Object(root)).map_err(|err| {
            RdbFileError::InvalidOperation(format!("serialize control-plane log: {err}"))
        })
    }

    pub fn decode(bytes: &[u8]) -> RdbFileResult<Self> {
        let value: JsonValue = serde_json::from_slice(bytes).map_err(|err| {
            RdbFileError::InvalidOperation(format!("parse control-plane log: {err}"))
        })?;
        let obj = value.as_object().ok_or_else(|| {
            RdbFileError::InvalidOperation("control-plane log must be a JSON object".into())
        })?;
        let commit_index = obj
            .get("commit_index")
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| {
                RdbFileError::InvalidOperation("control-plane log missing commit_index".into())
            })?;
        let raw_entries = obj
            .get("entries")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| {
                RdbFileError::InvalidOperation("control-plane log missing entries array".into())
            })?;
        let mut entries = Vec::with_capacity(raw_entries.len());
        for raw in raw_entries {
            let e = raw.as_object().ok_or_else(|| {
                RdbFileError::InvalidOperation("control-plane entry must be a JSON object".into())
            })?;
            let index = e.get("index").and_then(JsonValue::as_u64).ok_or_else(|| {
                RdbFileError::InvalidOperation("control-plane entry missing index".into())
            })?;
            let term = e.get("term").and_then(JsonValue::as_u64).ok_or_else(|| {
                RdbFileError::InvalidOperation("control-plane entry missing term".into())
            })?;
            let kind_u64 = e.get("kind").and_then(JsonValue::as_u64).ok_or_else(|| {
                RdbFileError::InvalidOperation("control-plane entry missing kind".into())
            })?;
            let kind = DurableControlPlaneKind::from_u8(u8::try_from(kind_u64).map_err(|_| {
                RdbFileError::InvalidOperation(format!(
                    "control-plane entry kind out of range: {kind_u64}"
                ))
            })?)?;
            let payload_hex = e
                .get("payload_hex")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| {
                    RdbFileError::InvalidOperation("control-plane entry missing payload_hex".into())
                })?;
            let payload = decode_hex(payload_hex)?;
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

#[derive(Debug, Clone)]
struct CachedControlPlaneLog {
    state: DurableControlPlaneLogState,
    dense: bool,
}

impl CachedControlPlaneLog {
    fn from_state(state: DurableControlPlaneLogState) -> Self {
        let dense = is_dense_entries(&state.entries);
        Self { state, dense }
    }

    fn contains_entry(&self, entry: &DurableControlPlaneEntry) -> bool {
        if self.dense {
            entry
                .index
                .checked_sub(1)
                .and_then(|idx| usize::try_from(idx).ok())
                .and_then(|pos| self.state.entries.get(pos))
                .is_some_and(|existing| existing == entry)
        } else {
            self.state.entries.contains(entry)
        }
    }
}

fn is_dense_entries(entries: &[DurableControlPlaneEntry]) -> bool {
    entries
        .iter()
        .enumerate()
        .all(|(pos, entry)| entry.index == pos as u64 + 1)
}

/// Durable, crash-safe file-backed control-plane consensus log.
///
/// Reads are served from an in-memory `RwLock` cache populated on first access
/// and updated atomically only after durable persistence succeeds. Every
/// mutation serializes through the write lock and atomically writes
/// temp-file -> `sync_all` -> rename -> parent-dir sync, matching
/// [`FileTermStore`] and [`FileLastVoteStore`].
pub struct FileControlPlaneLog {
    path: PathBuf,
    cache: RwLock<Option<CachedControlPlaneLog>>,
    disk_reads: AtomicU64,
    disk_writes: AtomicU64,
}

impl FileControlPlaneLog {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            cache: RwLock::new(None),
            disk_reads: AtomicU64::new(0),
            disk_writes: AtomicU64::new(0),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Number of full disk reads performed by this handle (1 on cold boot, 0
    /// on cached hot-path reads).
    pub fn disk_read_count(&self) -> u64 {
        self.disk_reads.load(Ordering::Relaxed)
    }

    /// Number of durable atomic disk writes (`sync_all` + rename) performed by
    /// this handle.
    pub fn disk_write_count(&self) -> u64 {
        self.disk_writes.load(Ordering::Relaxed)
    }

    fn with_cached<T>(&self, f: impl FnOnce(&CachedControlPlaneLog) -> T) -> RdbFileResult<T> {
        {
            let guard = self.cache.read().unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = guard.as_ref() {
                return Ok(f(cached));
            }
        }
        let mut guard = self.cache.write().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            let loaded = self.load_from_disk_unlocked()?;
            *guard = Some(CachedControlPlaneLog::from_state(loaded));
        }
        Ok(f(guard.as_ref().expect("control-plane cache initialized")))
    }

    pub fn load_state(&self) -> RdbFileResult<DurableControlPlaneLogState> {
        self.with_cached(|cached| cached.state.clone())
    }

    /// Return all entries in the control-plane log from the in-memory cache.
    pub fn entries(&self) -> RdbFileResult<Vec<DurableControlPlaneEntry>> {
        self.with_cached(|cached| cached.state.entries.clone())
    }

    /// Return `(commit_index, last_index, last_term)` in O(1) without cloning
    /// any entries or touching disk once cached.
    pub fn summary(&self) -> RdbFileResult<(u64, u64, u64)> {
        self.with_cached(|cached| {
            (
                cached.state.commit_index,
                cached.state.last_index(),
                cached.state.last_term(),
            )
        })
    }

    /// Return the highest entry index in the log in O(1) from cache.
    pub fn last_index(&self) -> RdbFileResult<u64> {
        self.with_cached(|cached| cached.state.last_index())
    }

    /// Return the term of the highest entry in the log in O(1) from cache.
    pub fn last_term(&self) -> RdbFileResult<u64> {
        self.with_cached(|cached| cached.state.last_term())
    }

    /// Return the committed entry index in O(1) from cache.
    pub fn commit_index(&self) -> RdbFileResult<u64> {
        self.with_cached(|cached| cached.state.commit_index)
    }

    /// Check whether `entry` is present identically in the log (O(1) for dense
    /// 1-based logs, zero disk I/O).
    pub fn contains_entry(&self, entry: &DurableControlPlaneEntry) -> RdbFileResult<bool> {
        self.with_cached(|cached| cached.contains_entry(entry))
    }

    /// Return `(commit_index, last_index, delta_entries)` containing only
    /// entries with `index > since_index`. When `since_index >= last_index`,
    /// returns an empty `Vec` in O(1) with zero entry allocations and zero disk
    /// I/O.
    pub fn entries_after(
        &self,
        since_index: u64,
    ) -> RdbFileResult<(u64, u64, Vec<DurableControlPlaneEntry>)> {
        self.with_cached(|cached| {
            let commit_index = cached.state.commit_index;
            let last_index = cached.state.last_index();
            if since_index >= last_index {
                return (commit_index, last_index, Vec::new());
            }
            let delta = if cached.dense {
                let start = usize::try_from(since_index)
                    .unwrap_or(cached.state.entries.len())
                    .min(cached.state.entries.len());
                cached.state.entries[start..].to_vec()
            } else {
                cached
                    .state
                    .entries
                    .iter()
                    .filter(|e| e.index > since_index)
                    .cloned()
                    .collect()
            };
            (commit_index, last_index, delta)
        })
    }

    fn load_from_disk_unlocked(&self) -> RdbFileResult<DurableControlPlaneLogState> {
        self.disk_reads.fetch_add(1, Ordering::Relaxed);
        match fs::read(&self.path) {
            Ok(bytes) => DurableControlPlaneLogState::decode(&bytes),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                Ok(DurableControlPlaneLogState::default())
            }
            Err(err) => Err(err.into()),
        }
    }

    fn persist_unlocked(&self, state: &DurableControlPlaneLogState) -> RdbFileResult<()> {
        let bytes = state.encode()?;
        write_bytes_atomically(&self.path, CONTROL_PLANE_LOG_TEMP_EXTENSION, &bytes)?;
        self.disk_writes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Append a new entry with the next monotonic 1-based index and sync to disk.
    pub fn append(
        &self,
        term: u64,
        kind: DurableControlPlaneKind,
        payload: Vec<u8>,
    ) -> RdbFileResult<DurableControlPlaneEntry> {
        let mut guard = self.cache.write().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            let loaded = self.load_from_disk_unlocked()?;
            *guard = Some(CachedControlPlaneLog::from_state(loaded));
        }
        let cached = guard.as_ref().expect("control-plane cache initialized");
        let mut next = cached.state.clone();
        let index = next.last_index().saturating_add(1);
        let entry = DurableControlPlaneEntry {
            index,
            term,
            kind,
            payload,
        };
        next.entries.push(entry.clone());
        self.persist_unlocked(&next)?;
        let dense = cached.dense && index == next.entries.len() as u64;
        *guard = Some(CachedControlPlaneLog { state: next, dense });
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
        if incoming.is_empty() {
            let read = self.cache.read().unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = read.as_ref() {
                let bounded_commit = leader_commit.min(cached.state.last_index());
                if bounded_commit <= cached.state.commit_index {
                    return Ok(cached.state.clone());
                }
            }
        }

        let mut guard = self.cache.write().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            let loaded = self.load_from_disk_unlocked()?;
            *guard = Some(CachedControlPlaneLog::from_state(loaded));
        }
        let cached = guard.as_ref().expect("control-plane cache initialized");

        // Fast-path no-op check without cloning the existing log when every
        // incoming entry already matches and commit_index will not advance.
        let mut needs_mutation =
            leader_commit.min(cached.state.last_index()) > cached.state.commit_index;
        if !needs_mutation {
            for entry in incoming {
                if entry.index == 0 {
                    return Err(RdbFileError::InvalidOperation(
                        "control-plane log indices are 1-based".into(),
                    ));
                }
                let position = if cached.dense {
                    usize::try_from(entry.index - 1)
                        .ok()
                        .filter(|&pos| pos < cached.state.entries.len())
                } else {
                    cached
                        .state
                        .entries
                        .iter()
                        .position(|e| e.index == entry.index)
                };
                match position {
                    Some(pos) if cached.state.entries[pos] == *entry => {}
                    _ => {
                        needs_mutation = true;
                        break;
                    }
                }
            }
        }
        if !needs_mutation {
            return Ok(cached.state.clone());
        }

        let mut state = cached.state.clone();
        let dense = cached.dense;
        let mut changed = false;

        for entry in incoming {
            if entry.index == 0 {
                return Err(RdbFileError::InvalidOperation(
                    "control-plane log indices are 1-based".into(),
                ));
            }
            let position = if dense {
                usize::try_from(entry.index - 1)
                    .ok()
                    .filter(|&pos| pos < state.entries.len())
            } else {
                state.entries.iter().position(|e| e.index == entry.index)
            };
            if let Some(pos) = position {
                if state.entries[pos].term != entry.term
                    || state.entries[pos].kind != entry.kind
                    || state.entries[pos].payload != entry.payload
                {
                    if entry.index <= state.commit_index {
                        return Err(RdbFileError::InvalidOperation(format!(
                            "cannot overwrite committed control-plane entry at index {}",
                            entry.index
                        )));
                    }
                    state.entries.truncate(pos);
                    state.entries.push(entry.clone());
                    changed = true;
                }
            } else {
                let expected = state.last_index().saturating_add(1);
                if entry.index == expected {
                    state.entries.push(entry.clone());
                    changed = true;
                }
            }
        }

        let bounded_commit = leader_commit.min(state.last_index());
        if bounded_commit > state.commit_index {
            state.commit_index = bounded_commit;
            changed = true;
        }

        if changed {
            self.persist_unlocked(&state)?;
            let next_dense = if dense {
                true
            } else {
                is_dense_entries(&state.entries)
            };
            *guard = Some(CachedControlPlaneLog {
                state: state.clone(),
                dense: next_dense,
            });
        }
        Ok(state)
    }

    /// Advance `commit_index` monotonically up to `target_index` (capped at `last_index`).
    pub fn advance_commit_index(&self, target_index: u64) -> RdbFileResult<u64> {
        Ok(self.commit(target_index, None)?.commit_index)
    }

    /// A concurrent leader may have replaced the uncommitted suffix while the
    /// proposal awaited quorum. Check the exact entry under the persistence lock.
    pub fn commit_entry(
        &self,
        entry: &DurableControlPlaneEntry,
    ) -> RdbFileResult<DurableControlPlaneLogState> {
        self.commit(entry.index, Some(entry))
    }

    fn commit(
        &self,
        target_index: u64,
        expected: Option<&DurableControlPlaneEntry>,
    ) -> RdbFileResult<DurableControlPlaneLogState> {
        let mut guard = self.cache.write().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            let loaded = self.load_from_disk_unlocked()?;
            *guard = Some(CachedControlPlaneLog::from_state(loaded));
        }
        let cached = guard.as_ref().expect("control-plane cache initialized");
        if expected.is_some_and(|entry| !cached.contains_entry(entry)) {
            return Err(RdbFileError::InvalidOperation(format!(
                "control-plane proposal changed at index {target_index}"
            )));
        }
        let bounded = target_index.min(cached.state.last_index());
        if bounded > cached.state.commit_index {
            let mut next = cached.state.clone();
            next.commit_index = bounded;
            self.persist_unlocked(&next)?;
            *guard = Some(CachedControlPlaneLog {
                state: next.clone(),
                dense: cached.dense,
            });
            return Ok(next);
        }
        Ok(cached.state.clone())
    }
}

fn decode_hex(raw: &str) -> RdbFileResult<Vec<u8>> {
    use reddb_types::encoding::hex;
    hex::decode(raw).map_err(|error| {
        let message = match error {
            hex::DecodeError::OddLength => "control-plane payload_hex must have even length",
            _ => "invalid hex character in control-plane payload",
        };
        RdbFileError::InvalidOperation(message.into())
    })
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
        let mut obj = serde_json::Map::new();
        obj.insert("term".to_string(), JsonValue::Number(self.term.into()));
        obj.insert(
            "voted_for".to_string(),
            match &self.voted_for {
                Some(id) => JsonValue::String(id.clone()),
                None => JsonValue::Null,
            },
        );
        serde_json::to_vec(&JsonValue::Object(obj))
            .map_err(|err| RdbFileError::InvalidOperation(format!("serialize last-vote: {err}")))
    }

    pub fn decode(bytes: &[u8]) -> RdbFileResult<Self> {
        let value: JsonValue = serde_json::from_slice(bytes)
            .map_err(|err| RdbFileError::InvalidOperation(format!("parse last-vote: {err}")))?;
        let obj = value.as_object().ok_or_else(|| {
            RdbFileError::InvalidOperation("last-vote json is not an object".into())
        })?;
        let term = obj
            .get("term")
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| RdbFileError::InvalidOperation("missing term".into()))?;
        let voted_for = match obj.get("voted_for") {
            None | Some(JsonValue::Null) => None,
            Some(JsonValue::String(id)) => Some(id.clone()),
            Some(_) => {
                return Err(RdbFileError::InvalidOperation(
                    "voted_for must be a string or null".into(),
                ))
            }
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
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        match fs::read(&self.path) {
            Ok(bytes) => DurableLastVote::decode(&bytes),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                Ok(DurableLastVote::default())
            }
            Err(err) => Err(err.into()),
        }
    }

    pub fn persist_file(&self, vote: &DurableLastVote) -> RdbFileResult<()> {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|err| err.into_inner());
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
        Self {
            path: path.into(),
            default_term: DEFAULT_FILE_TERM,
            write_lock: Mutex::new(()),
        }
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
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        match fs::read(&self.path) {
            Ok(bytes) => decode_term(&bytes),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(self.default_term),
            Err(err) => Err(err.into()),
        }
    }

    pub fn persist_file(&self, term: u64) -> RdbFileResult<()> {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        write_bytes_atomically(&self.path, TERM_TEMP_EXTENSION, &encode_term(term)?)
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
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        self.load_unlocked()
    }

    /// Persist `watermark` only if it strictly advances the stored value.
    /// Returns the effective monotonic watermark on disk.
    pub fn persist_monotonic(&self, watermark: u64) -> RdbFileResult<u64> {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let current = self.load_unlocked()?;
        if watermark <= current {
            return Ok(current);
        }
        write_bytes_atomically(
            &self.path,
            WATERMARK_TEMP_EXTENSION,
            &encode_watermark(watermark)?,
        )?;
        Ok(watermark)
    }

    fn load_unlocked(&self) -> RdbFileResult<u64> {
        match fs::read(&self.path) {
            Ok(bytes) => decode_watermark(&bytes),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(err) => Err(err.into()),
        }
    }
}

fn encode_term(term: u64) -> RdbFileResult<Vec<u8>> {
    let mut obj = serde_json::Map::new();
    obj.insert("term".to_string(), JsonValue::Number(term.into()));
    serde_json::to_vec(&JsonValue::Object(obj))
        .map_err(|err| RdbFileError::InvalidOperation(format!("serialize term: {err}")))
}

fn decode_term(bytes: &[u8]) -> RdbFileResult<u64> {
    let value: JsonValue = serde_json::from_slice(bytes)
        .map_err(|err| RdbFileError::InvalidOperation(format!("parse term: {err}")))?;
    value
        .get("term")
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| RdbFileError::InvalidOperation("missing term".into()))
}

fn encode_watermark(watermark: u64) -> RdbFileResult<Vec<u8>> {
    let mut obj = serde_json::Map::new();
    obj.insert(
        "commit_watermark".to_string(),
        JsonValue::Number(watermark.into()),
    );
    serde_json::to_vec(&JsonValue::Object(obj))
        .map_err(|err| RdbFileError::InvalidOperation(format!("serialize watermark: {err}")))
}

fn decode_watermark(bytes: &[u8]) -> RdbFileResult<u64> {
    let value: JsonValue = serde_json::from_slice(bytes)
        .map_err(|err| RdbFileError::InvalidOperation(format!("parse watermark: {err}")))?;
    value
        .get("commit_watermark")
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| RdbFileError::InvalidOperation("missing commit_watermark".into()))
}

fn write_bytes_atomically(path: &Path, temp_extension: &str, bytes: &[u8]) -> RdbFileResult<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let unique = ATOMIC_TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!(
        "{}.{}.{}",
        std::process::id(),
        unique,
        temp_extension
    ));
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

/// Local snapshot installs, keyed by collection and range. The upper slot
/// bound identifies children that inherit the fence on control-log replay.
pub type PendingRangeInstalls =
    std::collections::BTreeMap<String, std::collections::BTreeMap<u64, u16>>;

pub fn load_range_installs(data_path: &Path) -> RdbFileResult<PendingRangeInstalls> {
    load_range_fences(data_path, "range-installs.json")
}

/// Highest placement version fenced by each local owner before requesting
/// a transfer. A later committed version supersedes the marker.
pub type PendingRangeHandoffs =
    std::collections::BTreeMap<String, std::collections::BTreeMap<u64, u64>>;

pub fn load_range_handoffs(data_path: &Path) -> RdbFileResult<PendingRangeHandoffs> {
    load_range_fences(data_path, "range-handoffs.json")
}

/// Tables that a cluster member is creating from the cluster log. One that is
/// still listed at a start may be incomplete.
pub type UnfinishedDefinitions = std::collections::BTreeSet<String>;

pub fn load_definition_installs(data_path: &Path) -> RdbFileResult<UnfinishedDefinitions> {
    load_range_fences(data_path, "definition-installs.json")
}

pub fn persist_definition_installs(
    data_path: &Path,
    unfinished: &UnfinishedDefinitions,
) -> RdbFileResult<()> {
    persist_range_fences(data_path, "definition-installs.json", unfinished)
}

fn load_range_fences<T: serde::de::DeserializeOwned + Default>(
    data_path: &Path,
    name: &str,
) -> RdbFileResult<T> {
    let root = crate::primary_replica_root(data_path);
    match fs::read(root.join(name)) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|err| {
            RdbFileError::InvalidOperation(format!("invalid range state {name}: {err}"))
        }),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            // Windows also reports NotFound for a path through a regular file.
            // Only an absent state directory or a missing marker is a clean boot.
            match fs::metadata(root) {
                Ok(meta) if meta.is_dir() => Ok(Default::default()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Default::default()),
                Ok(_) => Err(RdbFileError::InvalidOperation(
                    "invalid range install state directory".into(),
                )),
                Err(e) => Err(e.into()),
            }
        }
        Err(err) => Err(err.into()),
    }
}

pub fn persist_range_installs(
    data_path: &Path,
    pending: &PendingRangeInstalls,
) -> RdbFileResult<()> {
    persist_range_fences(data_path, "range-installs.json", pending)
}

pub fn persist_range_handoffs(
    data_path: &Path,
    pending: &PendingRangeHandoffs,
) -> RdbFileResult<()> {
    persist_range_fences(data_path, "range-handoffs.json", pending)
}

fn persist_range_fences(
    data_path: &Path,
    name: &str,
    pending: &impl serde::Serialize,
) -> RdbFileResult<()> {
    let root = crate::primary_replica_root(data_path);
    let bytes = serde_json::to_vec(pending)
        .map_err(|err| RdbFileError::InvalidOperation(err.to_string()))?;
    write_bytes_atomically(&root.join(name), "install.tmp", &bytes)?;
    // An eviction must never follow an unconfirmed directory publication.
    #[cfg(unix)]
    {
        fs::File::open(&root)?.sync_all()?;
        if let Some(parent) = root.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::File::open(parent)?.sync_all()?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_path(name: &str) -> PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!("reddb-file-control-{name}-{suffix}.json"))
    }

    #[test]
    fn last_vote_round_trips_and_defaults() {
        let path = temp_path("lastvote");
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

        let _ = fs::remove_file(path);
    }

    #[test]
    fn term_round_trips_and_defaults() {
        let path = temp_path("term");
        let store = FileTermStore::with_default_term(&path, 3);
        assert_eq!(store.load_file().expect("default"), 3);

        store.persist_file(12).expect("persist");
        assert_eq!(FileTermStore::new(&path).load_file().expect("load"), 12);

        let _ = fs::remove_file(path);
    }

    #[test]
    fn watermark_store_is_monotonic_across_reopen() {
        let path = temp_path("watermark");
        let store = FileWatermarkStore::new(&path);
        assert_eq!(store.load_file().expect("default"), 0);
        assert_eq!(store.persist_monotonic(42).expect("advance"), 42);
        assert_eq!(store.persist_monotonic(17).expect("no regress"), 42);
        assert_eq!(
            FileWatermarkStore::new(&path).load_file().expect("reopen"),
            42
        );
        let _ = fs::remove_file(path);
    }

    #[test]
    fn concurrent_term_and_vote_persists_do_not_collide() {
        let term_path = temp_path("term-concurrent");
        let vote_path = temp_path("vote-concurrent");
        let term_store = Arc::new(FileTermStore::new(&term_path));
        let vote_store = Arc::new(FileLastVoteStore::new(&vote_path));

        let mut handles = Vec::new();
        for worker in 0..4u64 {
            let term_store = Arc::clone(&term_store);
            let vote_store = Arc::clone(&vote_store);
            handles.push(std::thread::spawn(move || {
                for step in 1..=16u64 {
                    let term = worker * 100 + step;
                    term_store
                        .persist_file(term)
                        .expect("concurrent term persist");
                    let _ = term_store.load_file().expect("concurrent term load");
                    vote_store
                        .persist_file(&DurableLastVote::new(term, Some(format!("node-{worker}"))))
                        .expect("concurrent vote persist");
                    let _ = vote_store.load_file().expect("concurrent vote load");
                }
            }));
        }
        for handle in handles {
            handle.join().expect("worker join");
        }
        assert!(term_store.load_file().expect("final term") > 0);
        assert!(vote_store.load_file().expect("final vote").term > 0);

        let _ = fs::remove_file(term_path);
        let _ = fs::remove_file(vote_path);
    }

    #[test]
    fn control_plane_replays_full_heartbeats_and_replaces_only_uncommitted_suffixes() {
        let path = temp_path("control-replay");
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
        let _ = fs::remove_file(path);
    }

    #[test]
    fn control_plane_log_appends_replicates_and_protects_committed_entries() {
        let path = temp_path("cplog");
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
            .expect("append e1");
        assert_eq!(e1.index, 1);
        let e2 = log
            .append(
                1,
                DurableControlPlaneKind::OwnershipTransition,
                b"range=0,owner=node-1".to_vec(),
            )
            .expect("append e2");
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
            .expect("replicate higher term suffix");
        assert_eq!(state.commit_index, 2);
        assert!(log.commit_entry(&e2).is_err());
        let missing = DurableControlPlaneEntry { index: 3, ..e2 };
        assert!(log.commit_entry(&missing).is_err());
        assert_eq!(log.commit_entry(&replacement).unwrap(), state);
        assert_eq!(state.entries, vec![e1.clone(), replacement]);

        // Committed entry at index 1 must never be overwritten.
        let conflicting_committed = DurableControlPlaneEntry {
            index: 1,
            term: 9,
            kind: DurableControlPlaneKind::LeaderConfiguration,
            payload: b"evil".to_vec(),
        };
        assert!(log.replicate_entries(&[conflicting_committed], 2).is_err());

        // Survives reopen cleanly.
        let reopened = FileControlPlaneLog::new(&path)
            .load_state()
            .expect("reopen");
        assert_eq!(reopened.commit_index, 2);
        assert_eq!(reopened.entries.len(), 2);

        let _ = fs::remove_file(path);
    }

    #[test]
    fn control_plane_log_caches_reads_serves_deltas_and_skips_noop_disk_io() {
        let path = temp_path("cplog-cache");
        let log = FileControlPlaneLog::new(&path);

        // Initial cold read hits disk once.
        assert_eq!(log.last_index().expect("cold last_index"), 0);
        assert_eq!(log.disk_read_count(), 1);
        assert_eq!(log.disk_write_count(), 0);

        // Appends update the cache atomically after fsync without re-reading disk.
        let e1 = log
            .append(
                1,
                DurableControlPlaneKind::LeaderConfiguration,
                b"e1".to_vec(),
            )
            .expect("append e1");
        let e2 = log
            .append(
                1,
                DurableControlPlaneKind::OwnershipTransition,
                b"e2".to_vec(),
            )
            .expect("append e2");
        let e3 = log
            .append(2, DurableControlPlaneKind::MembershipChange, b"e3".to_vec())
            .expect("append e3");
        assert_eq!(log.disk_read_count(), 1);
        assert_eq!(log.disk_write_count(), 3);

        assert_eq!(log.advance_commit_index(2).expect("commit 2"), 2);
        assert_eq!(log.disk_write_count(), 4);
        // Repeating the same commit index performs 0 disk writes and 0 disk reads.
        assert_eq!(log.advance_commit_index(2).expect("noop commit"), 2);
        assert_eq!(log.disk_read_count(), 1);
        assert_eq!(log.disk_write_count(), 4);

        // Cached read helpers perform 0 additional disk reads.
        assert_eq!(log.summary().expect("summary"), (2, 3, 2));
        assert_eq!(log.commit_index().expect("commit_index"), 2);
        assert_eq!(log.last_index().expect("last_index"), 3);
        assert_eq!(log.last_term().expect("last_term"), 2);
        assert!(log.contains_entry(&e2).expect("contains e2"));
        assert_eq!(
            log.entries().expect("entries"),
            vec![e1.clone(), e2.clone(), e3.clone()]
        );

        // Delta slices return only entries strictly after `since_index`.
        assert_eq!(
            log.entries_after(0).expect("full"),
            (2, 3, vec![e1.clone(), e2.clone(), e3.clone()])
        );
        assert_eq!(
            log.entries_after(1).expect("delta after 1"),
            (2, 3, vec![e2.clone(), e3.clone()])
        );
        assert_eq!(
            log.entries_after(2).expect("delta after 2"),
            (2, 3, vec![e3.clone()])
        );
        assert_eq!(
            log.entries_after(3).expect("empty delta"),
            (2, 3, Vec::new())
        );
        assert_eq!(
            log.entries_after(99).expect("beyond tail"),
            (2, 3, Vec::new())
        );

        // No-op empty or replay replicate_entries performs 0 disk reads and 0 disk writes.
        let writes_before = log.disk_write_count();
        assert_eq!(
            log.replicate_entries(&[], 2)
                .expect("noop empty")
                .last_index(),
            3
        );
        assert_eq!(
            log.replicate_entries(&[e1.clone(), e2.clone(), e3.clone()], 2)
                .expect("noop replay")
                .last_index(),
            3
        );
        assert_eq!(log.disk_read_count(), 1);
        assert_eq!(log.disk_write_count(), writes_before);

        // Delta append via replicate_entries appends cleanly in O(1).
        let e4 = DurableControlPlaneEntry {
            index: 4,
            term: 2,
            kind: DurableControlPlaneKind::OwnershipTransition,
            payload: b"e4".to_vec(),
        };
        let state = log
            .replicate_entries(&[e4.clone()], 3)
            .expect("delta append");
        assert_eq!(state.last_index(), 4);
        assert_eq!(state.commit_index, 3);
        assert_eq!(log.disk_read_count(), 1);
        assert_eq!(log.disk_write_count(), writes_before + 1);

        // Reopen from disk confirms durability of cached updates.
        let reopened = FileControlPlaneLog::new(&path);
        assert_eq!(reopened.summary().expect("reopened summary"), (3, 4, 2));
        assert_eq!(
            reopened.entries().expect("reopened entries"),
            vec![e1, e2, e3, e4]
        );
        assert_eq!(reopened.disk_read_count(), 1);

        let _ = fs::remove_file(path);
    }

    #[test]
    fn control_plane_log_cache_is_not_corrupted_when_persist_fails() {
        let path = temp_path("cplog-persist-fail");
        let log = FileControlPlaneLog::new(&path);
        assert_eq!(log.last_index().expect("warm empty cache"), 0);

        // Block atomic rename by placing a directory at the target file path.
        fs::create_dir(&path).expect("create blocking dir");
        assert!(log
            .append(
                1,
                DurableControlPlaneKind::LeaderConfiguration,
                b"blocked".to_vec()
            )
            .is_err());
        assert_eq!(log.last_index().expect("cache stays clean"), 0);
        assert_eq!(log.disk_write_count(), 0);

        fs::remove_dir(&path).expect("remove blocking dir");
        let persisted = log
            .append(
                1,
                DurableControlPlaneKind::LeaderConfiguration,
                b"ok".to_vec(),
            )
            .expect("append succeeds once unblocked");
        assert_eq!(persisted.index, 1);
        assert_eq!(log.last_index().expect("updated cache"), 1);
        assert_eq!(log.disk_write_count(), 1);

        let _ = fs::remove_file(path);
    }
}
