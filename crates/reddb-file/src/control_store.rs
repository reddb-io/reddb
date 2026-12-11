use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use serde_json::Value as JsonValue;

use crate::embedded::{RdbFileError, RdbFileResult};

pub const DEFAULT_FILE_TERM: u64 = 1;
pub const LAST_VOTE_TEMP_EXTENSION: &str = "lastvote.tmp";
pub const TERM_TEMP_EXTENSION: &str = "term.tmp";
pub const WATERMARK_TEMP_EXTENSION: &str = "watermark.tmp";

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
}
