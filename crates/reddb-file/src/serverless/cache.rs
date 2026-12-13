use super::*;
use std::time::UNIX_EPOCH;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessCachePolicy {
    pub keep_boot_index_local: bool,
    pub keep_hot_snapshot_local: bool,
    pub max_hot_bytes: u64,
}

impl Default for ServerlessCachePolicy {
    fn default() -> Self {
        Self {
            keep_boot_index_local: true,
            keep_hot_snapshot_local: true,
            max_hot_bytes: 256 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessCacheEntry {
    pub relative_path: PathBuf,
    pub bytes: u64,
    pub hot: bool,
    pub last_access_unix_ms: u64,
}

impl ServerlessCacheEntry {
    pub fn new(
        relative_path: impl Into<PathBuf>,
        bytes: u64,
        hot: bool,
        last_access_unix_ms: u64,
    ) -> Self {
        Self {
            relative_path: relative_path.into(),
            bytes,
            hot,
            last_access_unix_ms,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessCacheEvictionPlan {
    pub evict: Vec<PathBuf>,
    pub bytes_after_eviction: u64,
}

impl ServerlessCacheEvictionPlan {
    pub fn plan(entries: &[ServerlessCacheEntry], max_bytes: u64) -> Self {
        let mut total: u64 = entries.iter().map(|entry| entry.bytes).sum();
        let mut candidates: Vec<_> = entries.iter().collect();
        candidates.sort_by_key(|entry| (entry.hot, entry.last_access_unix_ms));
        let mut evict = Vec::new();
        for entry in candidates {
            if total <= max_bytes {
                break;
            }
            evict.push(entry.relative_path.clone());
            total = total.saturating_sub(entry.bytes);
        }
        Self {
            evict,
            bytes_after_eviction: total,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessLocalCache {
    pub root: PathBuf,
    pub generation: u64,
}

impl ServerlessLocalCache {
    pub fn new(root: impl Into<PathBuf>, generation: u64) -> Self {
        Self {
            root: root.into(),
            generation,
        }
    }

    pub fn cache_dir(&self) -> PathBuf {
        self.root.join(format!("g{:020}", self.generation))
    }

    pub fn path_for_request(&self, request: &ServerlessHydrationRequest) -> PathBuf {
        self.cache_dir()
            .join(format!("{}.redcache", hydration_cache_key(request)))
    }

    pub fn write_hydrated_range(&self, range: &ServerlessHydratedRange) -> RdbFileResult<PathBuf> {
        range.request.validate_payload(&range.payload)?;
        let path = self.path_for_request(&range.request);
        write_bytes(&path, &range.payload)?;
        Ok(path)
    }

    pub fn read_hydrated_range(
        &self,
        request: &ServerlessHydrationRequest,
    ) -> RdbFileResult<ServerlessHydratedRange> {
        let path = self.path_for_request(request);
        let payload = fs::read(&path)?;
        request.validate_payload(&payload)?;
        write_bytes(&path, &payload)?;
        Ok(ServerlessHydratedRange {
            request: request.clone(),
            payload,
        })
    }

    pub fn remove_hydrated_range(&self, request: &ServerlessHydrationRequest) -> RdbFileResult<()> {
        remove_file_if_exists(self.path_for_request(request))
    }

    pub fn cached_entries(&self) -> RdbFileResult<Vec<ServerlessCacheEntry>> {
        let entries = match fs::read_dir(self.cache_dir()) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(err.into()),
        };
        let mut cached = Vec::new();
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            if !path.is_file() || path.extension().and_then(|ext| ext.to_str()) != Some("redcache")
            {
                continue;
            }
            let Some(file_name) = path.file_name() else {
                continue;
            };
            let metadata = entry.metadata()?;
            let modified_ms = metadata
                .modified()
                .ok()
                .and_then(|t| u64::try_from(t.duration_since(UNIX_EPOCH).ok()?.as_millis()).ok())
                .unwrap_or(0);
            cached.push(ServerlessCacheEntry::new(
                PathBuf::from(file_name),
                metadata.len(),
                true,
                modified_ms,
            ));
        }
        Ok(cached)
    }

    pub fn enforce_max_bytes(&self, max_bytes: u64) -> RdbFileResult<ServerlessCacheEvictionPlan> {
        let plan = ServerlessCacheEvictionPlan::plan(&self.cached_entries()?, max_bytes);
        for relative_path in &plan.evict {
            validate_cache_relative_path(relative_path)?;
            remove_file_if_exists(self.cache_dir().join(relative_path))?;
        }
        Ok(plan)
    }
}

fn validate_cache_relative_path(path: &Path) -> RdbFileResult<()> {
    invalid_if!(path.is_absolute(), "serverless cache path must be relative");
    let mut components = path.components();
    invalid_if!(
        !matches!(components.next(), Some(std::path::Component::Normal(_)))
            || components.next().is_some(),
        "serverless cache path must be a file name"
    );
    Ok(())
}

fn hydration_cache_key(request: &ServerlessHydrationRequest) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(request.relative_path.to_string_lossy().as_bytes());
    hasher.update(&[0]);
    hasher.update(&request.offset.to_le_bytes());
    hasher.update(&request.bytes.to_le_bytes());
    hasher.update(&request.checksum.to_le_bytes());
    hasher.update(&request.content_hash.0);
    hex::encode(hasher.finalize().as_bytes())
}
