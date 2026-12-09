//! Authoritative live credentials per database and principal. Remote workers
//! share this state independently of the snapshot they booted from.
use super::UserId;
use crate::api::RedDBOptions;
use crate::storage::backend::{AtomicRemoteBackend, BackendError, ConditionalPut, LocalBackend};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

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
            Some(key) => Self::Shared(Arc::new(LocalBackend), key.to_owned()),
            None => Self::Unsupported,
        }
    }

    pub(super) fn refresh_count(&self) -> Result<usize, String> {
        let count = |g: &Grants| g.keys().filter(|k| k.starts_with("r:")).count();
        match self {
            Self::Memory(all) => Ok(all.lock().values().map(count).sum()),
            Self::Shared(backend, root) => {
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

    fn read_grant(
        &self,
        owner: &str,
        select: impl FnOnce(&Grants) -> Option<Grant>,
    ) -> Result<Option<Grant>, String> {
        match self {
            Self::Memory(all) => Ok(all.lock().get(owner).and_then(select)),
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
        let Self::Shared(backend, root) = self else {
            return self
                .read_grant(owner, select)
                .map(|grant| grant.map(Arc::new));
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

    /// Retry only on CAS contention. The closure is pure and may run again.
    pub(super) fn update(
        &self,
        owner: &str,
        apply: impl Fn(&mut Grants) -> bool,
    ) -> Result<bool, String> {
        match self {
            Self::Memory(all) => Ok(apply(all.lock().entry(owner.to_owned()).or_default())),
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
