use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessFilePlan {
    pub root: PathBuf,
    pub namespace: String,
    pub generation: u64,
    pub cache_policy: ServerlessCachePolicy,
}

impl ServerlessFilePlan {
    pub fn new(root: impl Into<PathBuf>, namespace: impl Into<String>, generation: u64) -> Self {
        Self {
            root: root.into(),
            namespace: namespace.into(),
            generation,
            cache_policy: ServerlessCachePolicy::default(),
        }
    }

    pub fn for_data_path(data_path: impl AsRef<Path>, generation: u64) -> Self {
        let data_path = data_path.as_ref();
        Self::new(
            crate::layout::serverless_root(data_path),
            crate::layout::serverless_namespace(data_path),
            generation,
        )
    }

    pub fn with_cache_policy(mut self, policy: ServerlessCachePolicy) -> Self {
        self.cache_policy = policy;
        self
    }

    pub fn for_generation(&self, generation: u64) -> Self {
        Self::new(self.root.clone(), self.namespace.clone(), generation)
            .with_cache_policy(self.cache_policy.clone())
    }

    pub fn local_cache(&self) -> ServerlessLocalCache {
        ServerlessLocalCache::new(
            crate::layout::serverless_cache_root(&self.root, &self.namespace),
            self.generation,
        )
    }

    pub fn generation_dir(&self) -> PathBuf {
        self.root
            .join(&self.namespace)
            .join(format!("g{:020}", self.generation))
    }

    pub fn artifact_path(&self, kind: ServerlessPackKind) -> PathBuf {
        self.generation_dir()
            .join(format!("{}.redpack", kind.as_str()))
    }

    pub fn manifest_path(&self) -> PathBuf {
        self.artifact_path(ServerlessPackKind::Manifest)
    }

    pub fn boot_index_path(&self) -> PathBuf {
        self.artifact_path(ServerlessPackKind::BootIndex)
    }

    pub fn extent_index_path(&self) -> PathBuf {
        self.artifact_path(ServerlessPackKind::ExtentIndex)
    }

    pub fn collection_data_path(&self) -> PathBuf {
        self.artifact_path(ServerlessPackKind::CollectionData)
    }

    pub fn secondary_index_path(&self) -> PathBuf {
        self.artifact_path(ServerlessPackKind::SecondaryIndex)
    }

    pub fn wal_tail_path(&self) -> PathBuf {
        self.artifact_path(ServerlessPackKind::WalTail)
    }

    pub fn hot_snapshot_path(&self) -> PathBuf {
        self.artifact_path(ServerlessPackKind::HotSnapshot)
    }

    pub fn current_pointer_path(&self) -> PathBuf {
        self.root.join(&self.namespace).join("CURRENT.redptr")
    }

    pub fn collection_data_extent_ref(
        &self,
        collection: impl Into<String>,
        offset: u64,
        payload: &[u8],
        hot: bool,
    ) -> RdbFileResult<ServerlessExtentRef> {
        ServerlessExtentRef::new(
            collection,
            Vec::<u8>::new(),
            Vec::<u8>::new(),
            relative_to_generation_dir(&self.collection_data_path()),
            offset,
            payload,
            hot,
        )
    }

    pub fn publish_generation_pointer(
        &self,
        manifest: &ServerlessManifest,
    ) -> RdbFileResult<ServerlessGenerationPointer> {
        if manifest.namespace != self.namespace {
            return Err(invalid(format!(
                "manifest namespace {} does not match plan namespace {}",
                manifest.namespace, self.namespace
            )));
        }
        if manifest.generation != self.generation {
            return Err(invalid(format!(
                "manifest generation {} does not match plan generation {}",
                manifest.generation, self.generation
            )));
        }
        self.validate_complete_generation(manifest)?;
        let pointer = ServerlessGenerationPointer::from_manifest(self, manifest);
        pointer.write_to_path(self.current_pointer_path())?;
        Ok(pointer)
    }

    pub fn read_current_pointer(&self) -> RdbFileResult<ServerlessGenerationPointer> {
        ServerlessGenerationPointer::read_from_path(self.current_pointer_path())
    }

    pub fn read_current_pointer_verified(&self) -> RdbFileResult<ServerlessGenerationPointer> {
        let pointer = self.read_current_pointer()?;
        if pointer.namespace != self.namespace {
            return Err(invalid(format!(
                "current pointer namespace {} does not match plan namespace {}",
                pointer.namespace, self.namespace
            )));
        }
        let expected_rel = PathBuf::from(format!("g{:020}/manifest.redpack", pointer.generation));
        validate_relative_path(&pointer.manifest_relative_path, "serverless pack path")?;
        if pointer.manifest_relative_path != expected_rel {
            return Err(invalid(format!(
                "current pointer manifest path {} does not match expected {}",
                pointer.manifest_relative_path.display(),
                expected_rel.display()
            )));
        }
        let generation_plan = self.for_generation(pointer.generation);
        let manifest_path = self
            .root
            .join(&self.namespace)
            .join(&pointer.manifest_relative_path);
        let manifest_bytes = fs::read(&manifest_path)?;
        validate_payload_integrity(
            "current pointer manifest",
            &manifest_bytes,
            pointer.manifest_bytes,
            pointer.manifest_checksum,
            pointer.manifest_content_hash,
            false,
        )?;
        let manifest = ServerlessManifest::decode(&manifest_bytes)?;
        if manifest.namespace != pointer.namespace {
            return Err(invalid(format!(
                "current pointer namespace {} does not match manifest namespace {}",
                pointer.namespace, manifest.namespace
            )));
        }
        if manifest.generation != pointer.generation {
            return Err(invalid(format!(
                "current pointer generation {} does not match manifest generation {}",
                pointer.generation, manifest.generation
            )));
        }
        generation_plan.validate_complete_generation(&manifest)?;
        Ok(pointer)
    }

    pub fn publish_core_generation(
        &self,
        extent_index: &ServerlessExtentIndex,
        collection_data: &[u8],
        secondary_index: &[u8],
    ) -> RdbFileResult<ServerlessGenerationPointer> {
        if extent_index.generation != self.generation {
            return Err(invalid(format!(
                "extent index generation {} does not match plan generation {}",
                extent_index.generation, self.generation
            )));
        }
        let mut manifest = ServerlessManifest::new(&self.namespace, self.generation);
        let boot_bytes = ServerlessBootIndex::from_plan(self).encode();
        let extent_bytes = extent_index.encode();
        let packs: [(ServerlessPackKind, &[u8]); 7] = [
            (ServerlessPackKind::BootIndex, &boot_bytes),
            (ServerlessPackKind::ExtentIndex, &extent_bytes),
            (ServerlessPackKind::HotSnapshot, &[]),
            (ServerlessPackKind::WalTail, &[]),
            (ServerlessPackKind::CollectionData, collection_data),
            (ServerlessPackKind::SecondaryIndex, secondary_index),
            (ServerlessPackKind::ColdArchive, &[]),
        ];
        for (kind, payload) in packs {
            let relative_path = relative_to_generation_dir(&self.artifact_path(kind));
            write_bytes(self.generation_dir().join(&relative_path), payload)?;
            manifest.push(ServerlessManifestEntry::from_bytes(
                kind,
                relative_path,
                payload,
            ));
        }
        manifest.write_to_path(self.manifest_path())?;
        self.publish_generation_pointer(&manifest)
    }

    pub fn validate_complete_generation(&self, manifest: &ServerlessManifest) -> RdbFileResult<()> {
        for required_kind in [
            ServerlessPackKind::BootIndex,
            ServerlessPackKind::ExtentIndex,
            ServerlessPackKind::HotSnapshot,
            ServerlessPackKind::WalTail,
            ServerlessPackKind::CollectionData,
            ServerlessPackKind::SecondaryIndex,
        ] {
            if !manifest
                .entries
                .iter()
                .any(|entry| entry.kind == required_kind)
            {
                return Err(invalid(format!(
                    "serverless generation {} is missing required {} pack",
                    self.generation,
                    required_kind.as_str()
                )));
            }
        }
        for entry in &manifest.entries {
            validate_relative_path(&entry.relative_path, "serverless pack path")?;
            let payload = fs::read(self.generation_dir().join(&entry.relative_path))?;
            let label = format!("serverless pack {}", entry.relative_path.display());
            validate_payload_integrity(
                &label,
                &payload,
                entry.bytes,
                entry.checksum,
                entry.content_hash,
                true,
            )?;
        }
        if fs::read(self.manifest_path())? != manifest.encode() {
            return Err(invalid(
                "serverless manifest on disk does not match publish manifest",
            ));
        }
        Ok(())
    }

    pub fn cold_start_order(&self) -> Vec<PathBuf> {
        let mut order = vec![
            self.manifest_path(),
            self.boot_index_path(),
            self.extent_index_path(),
        ];
        if self.cache_policy.keep_hot_snapshot_local {
            order.push(self.hot_snapshot_path());
        }
        order.push(self.wal_tail_path());
        order
    }

    pub fn hot_start_order(&self) -> Vec<PathBuf> {
        let mut order = Vec::new();
        if self.cache_policy.keep_boot_index_local {
            order.push(self.boot_index_path());
        }
        if self.cache_policy.keep_hot_snapshot_local {
            order.push(self.hot_snapshot_path());
        }
        order.push(self.wal_tail_path());
        order
    }

    pub fn is_generation_dir(path: &Path) -> bool {
        path.file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                name.len() == 21
                    && name.starts_with('g')
                    && name[1..].chars().all(|c| c.is_ascii_digit())
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessBootPlan {
    pub required_first: Vec<PathBuf>,
    pub lazy_after_open: Vec<PathBuf>,
}

impl ServerlessBootPlan {
    pub fn cold(plan: &ServerlessFilePlan) -> Self {
        Self {
            required_first: plan.cold_start_order(),
            lazy_after_open: vec![
                plan.artifact_path(ServerlessPackKind::CollectionData),
                plan.artifact_path(ServerlessPackKind::SecondaryIndex),
                plan.artifact_path(ServerlessPackKind::ColdArchive),
            ],
        }
    }

    pub fn hot(plan: &ServerlessFilePlan) -> Self {
        Self {
            required_first: plan.hot_start_order(),
            lazy_after_open: vec![
                plan.artifact_path(ServerlessPackKind::Manifest),
                plan.artifact_path(ServerlessPackKind::CollectionData),
                plan.artifact_path(ServerlessPackKind::SecondaryIndex),
            ],
        }
    }
}
