use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessSecondaryIndexEntry {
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

impl From<&ServerlessExtentRef> for ServerlessSecondaryIndexEntry {
    fn from(extent: &ServerlessExtentRef) -> Self {
        Self {
            collection: extent.collection.clone(),
            range_start: extent.range_start.clone(),
            range_end: extent.range_end.clone(),
            relative_path: extent.relative_path.clone(),
            offset: extent.offset,
            bytes: extent.bytes,
            checksum: extent.checksum,
            content_hash: extent.content_hash,
            hot: extent.hot,
        }
    }
}

impl ServerlessSecondaryIndexEntry {
    pub fn hydration_request(&self) -> ServerlessHydrationRequest {
        ServerlessHydrationRequest {
            relative_path: self.relative_path.clone(),
            offset: self.offset,
            bytes: self.bytes,
            checksum: self.checksum,
            content_hash: self.content_hash,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessSecondaryIndex {
    pub generation: u64,
    pub entries: Vec<ServerlessSecondaryIndexEntry>,
}

impl ServerlessSecondaryIndex {
    pub fn new(generation: u64) -> Self {
        Self {
            generation,
            entries: Vec::new(),
        }
    }

    pub fn from_extent_index(index: &ServerlessExtentIndex) -> Self {
        let mut secondary = Self::new(index.generation);
        for extent in &index.extents {
            secondary.push(ServerlessSecondaryIndexEntry::from(extent));
        }
        secondary
    }

    pub fn push(&mut self, entry: ServerlessSecondaryIndexEntry) {
        self.entries.push(entry);
        self.entries.sort_by(|l, r| {
            (
                l.collection.as_str(),
                l.range_start.as_slice(),
                l.range_end.as_slice(),
                l.relative_path.to_string_lossy(),
                l.offset,
            )
                .cmp(&(
                    r.collection.as_str(),
                    r.range_start.as_slice(),
                    r.range_end.as_slice(),
                    r.relative_path.to_string_lossy(),
                    r.offset,
                ))
        });
    }

    pub fn entries_for_collection(&self, collection: &str) -> Vec<&ServerlessSecondaryIndexEntry> {
        self.entries
            .iter()
            .filter(|e| e.collection == collection)
            .collect()
    }

    pub fn hydration_plan_for_collection(&self, collection: &str) -> ServerlessHydrationPlan {
        ServerlessHydrationPlan {
            generation: self.generation,
            requests: self
                .entries_for_collection(collection)
                .into_iter()
                .map(ServerlessSecondaryIndexEntry::hydration_request)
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
        let mut out = begin_frame(SERVERLESS_SECONDARY_INDEX_MAGIC);
        put_u64(&mut out, self.generation);
        put_u32(&mut out, self.entries.len() as u32);
        for entry in &self.entries {
            put_string(&mut out, &entry.collection);
            put_bytes(&mut out, &entry.range_start);
            put_bytes(&mut out, &entry.range_end);
            put_string(&mut out, &entry.relative_path.to_string_lossy());
            put_u64(&mut out, entry.offset);
            put_u64(&mut out, entry.bytes);
            put_u32(&mut out, entry.checksum);
            put_content_hash(&mut out, entry.content_hash);
            out.push(u8::from(entry.hot));
        }
        finish_frame(out)
    }

    pub fn decode(bytes: &[u8]) -> RdbFileResult<Self> {
        let mut cursor = decode_frame_header(
            bytes,
            SERVERLESS_SECONDARY_INDEX_MAGIC,
            "serverless secondary index",
        )?;
        let generation = take_u64(bytes, &mut cursor)?;
        let count = take_u32(bytes, &mut cursor)? as usize;
        let mut index = Self::new(generation);
        for _ in 0..count {
            let ext =
                super::extent::decode_extent_ref(bytes, &mut cursor, "serverless secondary index")?;
            index.push(ServerlessSecondaryIndexEntry::from(&ext));
        }
        reject_trailing_bytes(bytes, cursor)?;
        Ok(index)
    }
}
