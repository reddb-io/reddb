use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessExtentRef {
    pub collection: String,
    pub range_start: Vec<u8>,
    pub range_end: Vec<u8>,
    pub relative_path: PathBuf,
    pub offset: u64,
    pub bytes: u64,
    pub checksum: u32,
    pub content_hash: ServerlessContentHash,
    pub hot: bool,
}

impl ServerlessExtentRef {
    pub fn new(
        collection: impl Into<String>,
        range_start: impl Into<Vec<u8>>,
        range_end: impl Into<Vec<u8>>,
        relative_path: impl Into<PathBuf>,
        offset: u64,
        payload: &[u8],
        hot: bool,
    ) -> RdbFileResult<Self> {
        let (range_start, range_end) = (range_start.into(), range_end.into());
        if !range_end.is_empty() && range_start >= range_end {
            return Err(invalid(
                "serverless extent range_start must be before range_end",
            ));
        }
        Ok(Self {
            collection: collection.into(),
            range_start,
            range_end,
            relative_path: relative_path.into(),
            offset,
            bytes: payload.len() as u64,
            checksum: crc32(payload),
            content_hash: ServerlessContentHash::from_bytes(payload),
            hot,
        })
    }

    pub fn contains_key(&self, collection: &str, key: &[u8]) -> bool {
        self.collection == collection
            && key >= self.range_start.as_slice()
            && (self.range_end.is_empty() || key < self.range_end.as_slice())
    }

    pub fn overlaps_range(&self, collection: &str, range_start: &[u8], range_end: &[u8]) -> bool {
        self.collection == collection
            && (self.range_end.is_empty() || self.range_end.as_slice() > range_start)
            && (range_end.is_empty() || self.range_start.as_slice() < range_end)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessExtentIndex {
    pub generation: u64,
    pub extents: Vec<ServerlessExtentRef>,
}

impl ServerlessExtentIndex {
    pub fn new(generation: u64) -> Self {
        Self {
            generation,
            extents: Vec::new(),
        }
    }

    pub fn push(&mut self, extent: ServerlessExtentRef) {
        self.extents.push(extent);
        self.extents.sort_by(|l, r| {
            (
                l.collection.as_str(),
                l.range_start.as_slice(),
                l.relative_path.to_string_lossy(),
                l.offset,
            )
                .cmp(&(
                    r.collection.as_str(),
                    r.range_start.as_slice(),
                    r.relative_path.to_string_lossy(),
                    r.offset,
                ))
        });
    }

    pub fn extents_for_key(&self, collection: &str, key: &[u8]) -> Vec<&ServerlessExtentRef> {
        self.extents
            .iter()
            .filter(|e| e.contains_key(collection, key))
            .collect()
    }

    pub fn extents_for_range(
        &self,
        collection: &str,
        range_start: &[u8],
        range_end: &[u8],
    ) -> RdbFileResult<Vec<&ServerlessExtentRef>> {
        if !range_end.is_empty() && range_start >= range_end {
            return Err(invalid(
                "serverless hydration range_start must be before range_end",
            ));
        }
        Ok(self
            .extents
            .iter()
            .filter(|e| e.overlaps_range(collection, range_start, range_end))
            .collect())
    }

    pub fn hot_prefetch_paths(&self) -> Vec<PathBuf> {
        let mut paths: Vec<_> = self
            .extents
            .iter()
            .filter(|e| e.hot)
            .map(|e| e.relative_path.clone())
            .collect();
        paths.sort();
        paths.dedup();
        paths
    }

    pub fn hydration_plan_for_key(&self, collection: &str, key: &[u8]) -> ServerlessHydrationPlan {
        ServerlessHydrationPlan {
            generation: self.generation,
            requests: self
                .extents_for_key(collection, key)
                .into_iter()
                .map(ServerlessHydrationRequest::from_extent)
                .collect(),
        }
    }

    pub fn hydration_plan_for_range(
        &self,
        collection: &str,
        range_start: &[u8],
        range_end: &[u8],
    ) -> RdbFileResult<ServerlessHydrationPlan> {
        Ok(ServerlessHydrationPlan {
            generation: self.generation,
            requests: self
                .extents_for_range(collection, range_start, range_end)?
                .into_iter()
                .map(ServerlessHydrationRequest::from_extent)
                .collect(),
        })
    }

    pub fn hot_hydration_plan(&self) -> ServerlessHydrationPlan {
        ServerlessHydrationPlan {
            generation: self.generation,
            requests: self
                .extents
                .iter()
                .filter(|e| e.hot)
                .map(ServerlessHydrationRequest::from_extent)
                .collect(),
        }
    }

    pub fn write_to_path(&self, path: impl AsRef<Path>) -> RdbFileResult<()> {
        write_bytes(path, &self.encode())
    }

    pub fn read_from_path(path: impl AsRef<Path>) -> RdbFileResult<Self> {
        Self::decode(&fs::read(path)?)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = begin_frame(SERVERLESS_EXTENT_INDEX_MAGIC);
        put_u64(&mut out, self.generation);
        put_u32(&mut out, self.extents.len() as u32);
        for extent in &self.extents {
            encode_extent_ref(&mut out, extent);
        }
        finish_frame(out)
    }

    pub fn decode(bytes: &[u8]) -> RdbFileResult<Self> {
        let mut cursor = decode_frame_header(
            bytes,
            SERVERLESS_EXTENT_INDEX_MAGIC,
            "serverless extent index",
        )?;
        let generation = take_u64(bytes, &mut cursor)?;
        let count = take_u32(bytes, &mut cursor)? as usize;
        let mut index = Self::new(generation);
        for _ in 0..count {
            index.push(decode_extent_ref(bytes, &mut cursor, "serverless extent")?);
        }
        reject_trailing_bytes(bytes, cursor)?;
        Ok(index)
    }
}

pub(super) fn encode_extent_ref(out: &mut Vec<u8>, e: &ServerlessExtentRef) {
    put_string(out, &e.collection);
    put_bytes(out, &e.range_start);
    put_bytes(out, &e.range_end);
    put_string(out, &e.relative_path.to_string_lossy());
    put_u64(out, e.offset);
    put_u64(out, e.bytes);
    put_u32(out, e.checksum);
    put_content_hash(out, e.content_hash);
    out.push(u8::from(e.hot));
}

pub(super) fn decode_extent_ref(
    bytes: &[u8],
    cursor: &mut usize,
    label: &str,
) -> RdbFileResult<ServerlessExtentRef> {
    let collection = take_string(bytes, cursor)?;
    let range_start = take_vec_bytes(bytes, cursor)?;
    let range_end = take_vec_bytes(bytes, cursor)?;
    let relative_path = PathBuf::from(take_string(bytes, cursor)?);
    let offset = take_u64(bytes, cursor)?;
    let bytes_len = take_u64(bytes, cursor)?;
    let checksum = take_u32(bytes, cursor)?;
    let content_hash = take_content_hash(bytes, cursor)?;
    let hot = take_u8(bytes, cursor)? != 0;
    if !range_end.is_empty() && range_start >= range_end {
        return Err(invalid(format!(
            "{label} range_start must be before range_end"
        )));
    }
    Ok(ServerlessExtentRef {
        collection,
        range_start,
        range_end,
        relative_path,
        offset,
        bytes: bytes_len,
        checksum,
        content_hash,
        hot,
    })
}
