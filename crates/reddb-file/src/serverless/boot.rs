use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessBootIndexEntry {
    pub kind: ServerlessPackKind,
    pub relative_path: PathBuf,
    pub required_first: bool,
}

impl ServerlessBootIndexEntry {
    pub fn new(
        kind: ServerlessPackKind,
        relative_path: impl Into<PathBuf>,
        required_first: bool,
    ) -> Self {
        Self {
            kind,
            relative_path: relative_path.into(),
            required_first,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessBootIndex {
    pub generation: u64,
    pub entries: Vec<ServerlessBootIndexEntry>,
}

impl ServerlessBootIndex {
    pub fn from_plan(plan: &ServerlessFilePlan) -> Self {
        let entries = plan
            .cold_start_order()
            .into_iter()
            .map(|p| (p, true))
            .chain(
                ServerlessBootPlan::cold(plan)
                    .lazy_after_open
                    .into_iter()
                    .map(|p| (p, false)),
            )
            .map(|(path, required_first)| {
                ServerlessBootIndexEntry::new(
                    kind_for_artifact_path(&path),
                    relative_to_generation_dir(&path),
                    required_first,
                )
            })
            .collect();
        Self {
            generation: plan.generation,
            entries,
        }
    }

    pub fn required_first(&self) -> Vec<PathBuf> {
        self.entries
            .iter()
            .filter(|e| e.required_first)
            .map(|e| e.relative_path.clone())
            .collect()
    }

    pub fn lazy_after_open(&self) -> Vec<PathBuf> {
        self.entries
            .iter()
            .filter(|e| !e.required_first)
            .map(|e| e.relative_path.clone())
            .collect()
    }

    pub fn write_to_path(&self, path: impl AsRef<Path>) -> RdbFileResult<()> {
        write_bytes(path, &self.encode())
    }

    pub fn read_from_path(path: impl AsRef<Path>) -> RdbFileResult<Self> {
        Self::decode(&fs::read(path)?)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = begin_frame(SERVERLESS_BOOT_INDEX_MAGIC);
        put_u64(&mut out, self.generation);
        put_u32(&mut out, self.entries.len() as u32);
        for entry in &self.entries {
            out.push(u8::from(entry.kind));
            out.push(u8::from(entry.required_first));
            put_string(&mut out, &entry.relative_path.to_string_lossy());
        }
        finish_frame(out)
    }

    pub fn decode(bytes: &[u8]) -> RdbFileResult<Self> {
        let mut cursor =
            decode_frame_header(bytes, SERVERLESS_BOOT_INDEX_MAGIC, "serverless boot-index")?;
        let generation = take_u64(bytes, &mut cursor)?;
        let count = take_u32(bytes, &mut cursor)? as usize;
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            entries.push(ServerlessBootIndexEntry {
                kind: ServerlessPackKind::try_from(take_u8(bytes, &mut cursor)?)?,
                required_first: take_u8(bytes, &mut cursor)? != 0,
                relative_path: PathBuf::from(take_string(bytes, &mut cursor)?),
            });
        }
        reject_trailing_bytes(bytes, cursor)?;
        Ok(Self {
            generation,
            entries,
        })
    }
}
