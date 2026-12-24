//! Authoritative live credentials per database and principal. Remote workers
//! share this state independently of the snapshot they booted from.
use super::UserId;
use crate::api::RedDBOptions;
use crate::storage::backend::{
    local::local_control_record_stamp, AtomicRemoteBackend, BackendError, ConditionalDelete,
    ConditionalPut, LocalBackend,
};
use reddb_types::encoding::hex;

use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// Cap on cached local owner records so memory stays strictly bounded.
const LOCAL_CACHE_MAX_OWNERS: usize = 1_024;
/// Minimum mtime age before trusting `(mtime, len)` without re-reading bytes.
/// Exceeds Windows' 15.6 ms NTFS coarse clock tick so rapid external-handle
/// revocations can never collide with a cached stamp.
const MTIME_FRESHNESS_GUARD: Duration = Duration::from_millis(50);

pub(crate) struct CachedLocalGrants {
    modified: Option<SystemTime>,
    len: u64,
    hash: blake3::Hash,
    grants: Arc<Grants>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Grant {
    pub account: Option<String>,
    pub username: String,
    pub tenant: Option<String>,
    pub role: String,
    pub expires_ms: u128,
}

type Grants = BTreeMap<String, Grant>;

// One memo belongs to one verified login. Its fingerprint is taken over all
// bytes freshly read from the authoritative backend, including the revision.
#[derive(Default)]
pub(super) struct LoginGrantMemo(Mutex<Option<(blake3::Hash, Arc<Grant>)>>);

// Local and S3 versions can be content hashes. Keep versions distinct even
// when issuing and then revoking a token restores the previous set of grants.
#[derive(Default, Serialize, Deserialize)]
struct RemoteRecord {
    revision: u64,
    grants: Grants,
}

pub(crate) fn owner_key(id: &UserId) -> String {
    let bytes = ::serde_json::to_vec(&(&id.tenant, &id.username)).expect("serializing strings");
    hex::encode(crate::crypto::sha256::sha256(&bytes))
}

pub(crate) fn session_keys(token: &str) -> Option<(&str, String)> {
    let (secret, owner) = token.rsplit_once('.')?;
    if !secret.starts_with("rs_")
        || owner.len() != 64
        || !owner.bytes().all(|c| c.is_ascii_hexdigit())
    {
        return None;
    }
    Some((
        owner,
        hex::encode(crate::crypto::sha256::sha256(token.as_bytes())),
    ))
}

pub(crate) enum CredentialRegistry {
    Memory(Mutex<BTreeMap<String, Grants>>),
    /// Local filesystem registry backed by `LocalBackend` with a bounded
    /// metadata + blake3-validated in-memory cache to avoid re-opening and
    /// re-parsing credential JSON on every authenticated request.
    Local {
        backend: Arc<dyn AtomicRemoteBackend>,
        root: String,
        cache: RwLock<HashMap<String, CachedLocalGrants>>,
    },
    Shared(Arc<dyn AtomicRemoteBackend>, String),
    Unsupported,
}

impl CredentialRegistry {
    pub fn memory() -> Self {
        Self::Memory(Mutex::default())
    }

    pub fn persistent(opts: &RedDBOptions, path: Option<&std::path::Path>) -> Option<Self> {
        if opts.remote_backend.is_some() {
            return Some(match (&opts.remote_backend_atomic, &opts.remote_key) {
                (Some(backend), Some(key)) => {
                    Self::Shared(backend.clone(), format!("{key}.credentials.v1"))
                }
                _ => Self::Unsupported,
            });
        }
        if !opts.mode.is_persistent() {
            return None;
        }
        Some(path.map_or(Self::Unsupported, Self::local))
    }

    pub(crate) fn local(path: &std::path::Path) -> Self {
        match reddb_file::layout::credential_registry_path(path).to_str() {
            Some(key) => Self::Local {
                backend: Arc::new(LocalBackend),
                root: key.to_owned(),
                cache: RwLock::new(HashMap::new()),
            },
            None => Self::Unsupported,
        }
    }

    pub(super) fn refresh_count(&self) -> Result<usize, String> {
        let count = |g: &Grants| g.keys().filter(|k| k.starts_with("r:")).count();
        match self {
            Self::Memory(all) => Ok(all.lock().values().map(count).sum()),
            Self::Local { backend, root, .. } | Self::Shared(backend, root) => {
                let prefix = format!("{root}/");
                let mut total = 0;
                for key in backend.list(&prefix).map_err(|e| e.to_string())? {
                    if key
                        .rsplit(['/', '\\'])
                        .next()
                        .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                    {
                        total += count(&Self::remote_read(&**backend, &key)?.grants);
                    }
                }
                Ok(total)
            }
            Self::Unsupported => Err("shared credentials require a CAS-capable backend".into()),
        }
    }

    fn remote_read(backend: &dyn AtomicRemoteBackend, key: &str) -> Result<RemoteRecord, String> {
        match backend
            .read_control_record(key)
            .map_err(|e| e.to_string())?
        {
            Some(bytes) => ::serde_json::from_slice(&bytes).map_err(|e| e.to_string()),
            None => Ok(RemoteRecord::default()),
        }
    }

    fn read_local_grants(
        backend: &dyn AtomicRemoteBackend,
        root: &str,
        cache: &RwLock<HashMap<String, CachedLocalGrants>>,
        owner: &str,
    ) -> Result<Option<Arc<Grants>>, String> {
        let key = format!("{root}/{owner}");
        let stamp = local_control_record_stamp(&key).map_err(|e| e.to_string())?;
        let Some((modified, len)) = stamp else {
            // File disappeared / never existed: purge any stale cache entry.
            if cache.read().contains_key(owner) {
                cache.write().remove(owner);
            }
            return Ok(None);
        };

        // Fast path: stat stamp matches and file is older than the OS clock
        // granularity guard, so no external write could have collided.
        let mtime_is_stable = modified
            .and_then(|m| SystemTime::now().duration_since(m).ok())
            .is_some_and(|age| age >= MTIME_FRESHNESS_GUARD);
        if mtime_is_stable {
            if let Some(entry) = cache.read().get(owner) {
                if entry.modified == modified && entry.len == len {
                    return Ok(Some(Arc::clone(&entry.grants)));
                }
            }
        }

        // Slow/freshness path: read raw bytes and validate blake3 hash before
        // paying for JSON deserialization.
        let Some(bytes) = backend
            .read_control_record(&key)
            .map_err(|e| e.to_string())?
        else {
            if cache.read().contains_key(owner) {
                cache.write().remove(owner);
            }
            return Ok(None);
        };
        let hash = blake3::hash(&bytes);
        {
            let guard = cache.read();
            if let Some(entry) = guard.get(owner) {
                if entry.hash == hash {
                    let grants = Arc::clone(&entry.grants);
                    if entry.modified != modified || entry.len != len {
                        drop(guard);
                        if let Some(slot) = cache.write().get_mut(owner) {
                            slot.modified = modified;
                            slot.len = len;
                        }
                    }
                    return Ok(Some(grants));
                }
            }
        }

        let record: RemoteRecord = ::serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        let grants = Arc::new(record.grants);
        let mut guard = cache.write();
        if guard.len() >= LOCAL_CACHE_MAX_OWNERS && !guard.contains_key(owner) {
            guard.clear();
        }
        guard.insert(
            owner.to_owned(),
            CachedLocalGrants {
                modified,
                len,
                hash,
                grants: Arc::clone(&grants),
            },
        );
        Ok(Some(grants))
    }

    fn read_grant(
        &self,
        owner: &str,
        select: impl FnOnce(&Grants) -> Option<Grant>,
    ) -> Result<Option<Grant>, String> {
        match self {
            Self::Memory(all) => Ok(all.lock().get(owner).and_then(select)),
            Self::Local {
                backend,
                root,
                cache,
            } => Ok(Self::read_local_grants(&**backend, root, cache, owner)?
                .and_then(|grants| select(&grants))),
            Self::Shared(backend, root) => {
                let record = Self::remote_read(&**backend, &format!("{root}/{owner}"))?;
                Ok(select(&record.grants))
            }
            Self::Unsupported => Err("shared credentials require a CAS-capable backend".into()),
        }
    }

    pub(super) fn get(&self, owner: &str, id: &str) -> Result<Option<Grant>, String> {
        self.read_grant(owner, |grants| grants.get(id).cloned())
    }

    /// Exactly one refresh grant per live family, including during rotation.
    pub(super) fn refresh_family(
        &self,
        owner: &str,
        sid: &str,
        memo: &LoginGrantMemo,
    ) -> Result<Option<Arc<Grant>>, String> {
        let select = |grants: &Grants| {
            let prefix = format!("r:{sid}.");
            let (key, grant) = grants.range(prefix.clone()..).next()?;
            key.starts_with(&prefix).then(|| grant.clone())
        };
        let (backend, root) = match self {
            Self::Local { backend, root, .. } | Self::Shared(backend, root) => (backend, root),
            _ => {
                return self
                    .read_grant(owner, select)
                    .map(|grant| grant.map(Arc::new));
            }
        };
        let Some(bytes) = backend
            .read_control_record(&format!("{root}/{owner}"))
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        let hash = blake3::hash(&bytes);
        let mut saved = memo.0.lock();
        if let Some((_, grant)) = saved.as_ref().filter(|(h, _)| *h == hash) {
            return Ok(Some(Arc::clone(grant)));
        }
        let record: RemoteRecord = ::serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        let grant = select(&record.grants).map(Arc::new);
        *saved = grant.clone().map(|g| (hash, g));
        Ok(grant)
    }

    /// Whether logins belong to this server alone.
    pub(super) fn is_local(&self) -> bool {
        matches!(self, Self::Local { .. })
    }

    /// End every login of `owner`. On a full disk the file cannot be written
    /// again, but it can still be deleted.
    pub(super) fn clear(&self, owner: &str) -> Result<(), String> {
        let cleared = self.update(owner, |grants| {
            let changed = !grants.is_empty();
            grants.clear();
            changed
        });
        match (cleared, self) {
            (Ok(_), _) => Ok(()),
            (
                Err(error),
                Self::Local {
                    backend,
                    root,
                    cache,
                },
            ) => {
                let key = format!("{root}/{owner}");
                for _ in 0..32 {
                    let deleted = match backend.object_version(&key) {
                        Ok(None) => Ok(()),
                        Ok(Some(version)) => {
                            backend.delete_conditional(&key, ConditionalDelete::IfVersion(version))
                        }
                        Err(error) => Err(error),
                    };
                    match deleted {
                        Ok(()) => {
                            cache.write().remove(owner);
                            return Ok(());
                        }
                        Err(BackendError::PreconditionFailed(_)) => continue,
                        Err(_) => return Err(error),
                    }
                }
                Err(error)
            }
            (Err(error), _) => Err(error),
        }
    }

    /// Retry only on CAS contention. The closure is pure and may run again.
    pub(super) fn update(
        &self,
        owner: &str,
        apply: impl Fn(&mut Grants) -> bool,
    ) -> Result<bool, String> {
        match self {
            Self::Memory(all) => Ok(apply(all.lock().entry(owner.to_owned()).or_default())),
            Self::Local {
                backend,
                root,
                cache,
            } => {
                let key = format!("{root}/{owner}");
                for _ in 0..32 {
                    let version = backend.object_version(&key).map_err(|e| e.to_string())?;
                    let mut record = Self::remote_read(&**backend, &key)?;
                    if !apply(&mut record.grants) {
                        return Ok(false);
                    }
                    record.revision = record
                        .revision
                        .checked_add(1)
                        .ok_or("credential revision exhausted")?;
                    let bytes = ::serde_json::to_vec(&record).map_err(|e| e.to_string())?;
                    let hash = blake3::hash(&bytes);
                    let mut tmp = tempfile::Builder::new()
                        .prefix("reddb-credential-")
                        .tempfile_in(reddb_file::host::scratch_dir())
                        .map_err(|e| e.to_string())?;
                    std::io::Write::write_all(&mut tmp, &bytes).map_err(|e| e.to_string())?;
                    let cond = version.map_or(ConditionalPut::IfAbsent, ConditionalPut::IfVersion);
                    match backend.upload_conditional(tmp.path(), &key, cond) {
                        Ok(_) => {
                            let (modified, len) = local_control_record_stamp(&key)
                                .ok()
                                .flatten()
                                .unwrap_or((None, bytes.len() as u64));
                            let mut guard = cache.write();
                            if guard.len() >= LOCAL_CACHE_MAX_OWNERS && !guard.contains_key(owner) {
                                guard.clear();
                            }
                            guard.insert(
                                owner.to_owned(),
                                CachedLocalGrants {
                                    modified,
                                    len,
                                    hash,
                                    grants: Arc::new(record.grants),
                                },
                            );
                            return Ok(true);
                        }
                        Err(BackendError::PreconditionFailed(_)) => continue,
                        Err(e) => return Err(e.to_string()),
                    }
                }
                Err("credential registry is busy".into())
            }
            Self::Shared(backend, root) => {
                let key = format!("{root}/{owner}");
                for _ in 0..32 {
                    let version = backend.object_version(&key).map_err(|e| e.to_string())?;
                    let mut record = Self::remote_read(&**backend, &key)?;
                    if !apply(&mut record.grants) {
                        return Ok(false);
                    }
                    record.revision = record
                        .revision
                        .checked_add(1)
                        .ok_or("credential revision exhausted")?;
                    // Serialize in memory and write once: `to_writer` on the
                    // bare file issued one write(2) per JSON token, ~40 per
                    // live grant, on every login.
                    let bytes = ::serde_json::to_vec(&record).map_err(|e| e.to_string())?;
                    let mut tmp = tempfile::Builder::new()
                        .prefix("reddb-credential-")
                        .tempfile_in(reddb_file::host::scratch_dir())
                        .map_err(|e| e.to_string())?;
                    std::io::Write::write_all(&mut tmp, &bytes).map_err(|e| e.to_string())?;
                    let cond = version.map_or(ConditionalPut::IfAbsent, ConditionalPut::IfVersion);
                    match backend.upload_conditional(tmp.path(), &key, cond) {
                        Ok(_) => return Ok(true),
                        Err(BackendError::PreconditionFailed(_)) => continue,
                        Err(e) => return Err(e.to_string()),
                    }
                }
                Err("credential registry is busy".into())
            }
            Self::Unsupported => Err("shared credentials require a CAS-capable backend".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_registry_cache_hits_and_reflects_external_revocation_immediately() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("auth.rdb");
        let reg1 = CredentialRegistry::local(&db_path);
        let reg2 = CredentialRegistry::local(&db_path);

        let owner = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let grant = Grant {
            account: Some("acct1".into()),
            username: "alice".into(),
            tenant: None,
            role: "admin".into(),
            expires_ms: u128::MAX,
        };

        assert!(reg1
            .update(owner, |g| {
                g.insert("tok1".into(), grant.clone());
                true
            })
            .expect("insert grant"));
        assert_eq!(
            reg1.get(owner, "tok1").expect("get1").map(|g| g.username),
            Some("alice".into())
        );

        // External handle revokes immediately (< 50 ms): freshness guard must
        // observe the revocation with zero staleness.
        assert!(reg2
            .update(owner, |g| g.remove("tok1").is_some())
            .expect("external revoke"));
        assert!(
            reg1.get(owner, "tok1").expect("get after revoke").is_none(),
            "revocation from sibling handle must be visible immediately"
        );

        // Re-insert and sleep past the 50 ms mtime stability guard so the
        // stat-only fast path is exercised and verified too.
        assert!(reg1
            .update(owner, |g| {
                g.insert("tok2".into(), grant.clone());
                true
            })
            .expect("re-insert grant"));
        std::thread::sleep(Duration::from_millis(65));
        assert_eq!(
            reg1.get(owner, "tok2")
                .expect("get stable")
                .map(|g| g.username),
            Some("alice".into())
        );
        // External revocation AFTER the stable window must still invalidate via
        // mtime/len change.
        assert!(reg2
            .update(owner, |g| g.remove("tok2").is_some())
            .expect("external revoke after stable"));
        assert!(
            reg1.get(owner, "tok2")
                .expect("get after stable revoke")
                .is_none(),
            "post-stability revocation must invalidate cached stamp"
        );
    }
}
