use super::*;
use std::io::{Read, Seek, SeekFrom};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessHydrationRequest {
    pub relative_path: PathBuf,
    pub offset: u64,
    pub bytes: u64,
    pub checksum: u32,
    pub content_hash: ServerlessContentHash,
}

impl ServerlessHydrationRequest {
    pub fn from_extent(extent: &ServerlessExtentRef) -> Self {
        Self {
            relative_path: extent.relative_path.clone(),
            offset: extent.offset,
            bytes: extent.bytes,
            checksum: extent.checksum,
            content_hash: extent.content_hash,
        }
    }

    pub fn validate_payload(&self, payload: &[u8]) -> RdbFileResult<()> {
        let label = format!(
            "serverless hydration range {}",
            self.relative_path.display()
        );
        validate_payload_integrity(
            &label,
            payload,
            self.bytes,
            self.checksum,
            self.content_hash,
            true,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessHydrationPlan {
    pub generation: u64,
    pub requests: Vec<ServerlessHydrationRequest>,
}

impl ServerlessHydrationPlan {
    pub fn total_bytes(&self) -> u64 {
        self.requests.iter().map(|request| request.bytes).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessHydratedRange {
    pub request: ServerlessHydrationRequest,
    pub payload: Vec<u8>,
}

impl ServerlessFilePlan {
    fn hydrate_plan_with(
        &self,
        plan: &ServerlessHydrationPlan,
        mut fetch: impl FnMut(&ServerlessHydrationRequest) -> RdbFileResult<ServerlessHydratedRange>,
    ) -> RdbFileResult<Vec<ServerlessHydratedRange>> {
        if plan.generation != self.generation {
            return Err(invalid(format!(
                "hydration plan generation {} does not match file plan generation {}",
                plan.generation, self.generation
            )));
        }
        plan.requests.iter().map(&mut fetch).collect()
    }

    pub fn hydrate_local_plan(
        &self,
        plan: &ServerlessHydrationPlan,
    ) -> RdbFileResult<Vec<ServerlessHydratedRange>> {
        self.hydrate_plan_with(plan, |r| self.hydrate_local_request(r))
    }

    pub fn hydrate_local_plan_cached(
        &self,
        plan: &ServerlessHydrationPlan,
        cache: &ServerlessLocalCache,
    ) -> RdbFileResult<Vec<ServerlessHydratedRange>> {
        self.hydrate_plan_with(plan, |r| self.hydrate_local_request_cached(r, cache))
    }

    pub fn hydrate_local_request(
        &self,
        request: &ServerlessHydrationRequest,
    ) -> RdbFileResult<ServerlessHydratedRange> {
        validate_relative_path(&request.relative_path, "serverless hydration path")?;
        let end = request
            .offset
            .checked_add(request.bytes)
            .ok_or_else(|| invalid("hydration range overflow"))?;
        let len = usize::try_from(request.bytes)
            .map_err(|_| invalid("hydration range too large for local memory"))?;
        let mut file = File::open(self.generation_dir().join(&request.relative_path))?;
        let file_len = file.metadata()?.len();
        if end > file_len {
            return Err(invalid(format!(
                "hydration range {}..{} exceeds pack {} length {file_len}",
                request.offset,
                end,
                request.relative_path.display()
            )));
        }
        file.seek(SeekFrom::Start(request.offset))?;
        let mut payload = vec![0u8; len];
        file.read_exact(&mut payload)?;
        request.validate_payload(&payload)?;
        Ok(ServerlessHydratedRange {
            request: request.clone(),
            payload,
        })
    }

    pub fn hydrate_local_request_cached(
        &self,
        request: &ServerlessHydrationRequest,
        cache: &ServerlessLocalCache,
    ) -> RdbFileResult<ServerlessHydratedRange> {
        if cache.generation != self.generation {
            return Err(invalid(format!(
                "serverless cache generation {} does not match file plan generation {}",
                cache.generation, self.generation
            )));
        }
        if let Ok(range) = cache.read_hydrated_range(request) {
            return Ok(range);
        }
        let range = self.hydrate_local_request(request)?;
        cache.write_hydrated_range(&range)?;
        cache.enforce_max_bytes(self.cache_policy.max_hot_bytes)?;
        Ok(range)
    }

    pub fn prefetch_hot_extents(
        &self,
        index: &ServerlessExtentIndex,
    ) -> RdbFileResult<Vec<ServerlessHydratedRange>> {
        self.hydrate_local_plan(&index.hot_hydration_plan())
    }

    pub fn prefetch_hot_extents_cached(
        &self,
        index: &ServerlessExtentIndex,
        cache: &ServerlessLocalCache,
    ) -> RdbFileResult<Vec<ServerlessHydratedRange>> {
        self.hydrate_local_plan_cached(&index.hot_hydration_plan(), cache)
    }
}
