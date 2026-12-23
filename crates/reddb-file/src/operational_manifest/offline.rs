use super::*;

impl<V: Vfs> OperationalManifest<V> {
    /// Verify ownership before copying the complete operational directory.
    /// Both historical JSON and journal generations use the same checks.
    pub fn verify_owned_for_copy(&self) -> io::Result<()> {
        if self.vfs.exists(&self.root.join(FORKS_DIR)) {
            return Err(invalid_data(
                "store forks require separate compaction qualification",
            ));
        }
        let manifest = self
            .load_current()?
            .ok_or_else(|| invalid_data("missing operational manifest"))?;
        if manifest.fork_origin.is_some()
            || manifest
                .collections
                .values()
                .any(|entry| entry.source.is_some())
        {
            return Err(invalid_data(
                "external operational owners require separate qualification",
            ));
        }
        for path in manifest
            .collections
            .values()
            .map(|entry| &entry.path)
            .chain(
                manifest
                    .append_only_segments
                    .iter()
                    .map(|entry| &entry.path),
            )
        {
            if Path::new(path).is_absolute()
                || !Path::new(path)
                    .components()
                    .all(|part| matches!(part, std::path::Component::Normal(_)))
            {
                return Err(invalid_data("operational path escapes its directory"));
            }
        }
        Ok(())
    }

    /// Remove the segments and the quarantined files of an offline copy.
    ///
    /// Up to v1.28.25, each checkpoint wrote new append-only rows and queue
    /// messages a second time, into a compressed segment. No later version
    /// reads these segments, but they keep the rows as they were then.
    pub fn remove_old_row_copies(&self) -> io::Result<()> {
        let Some(mut manifest) = self.load_current()? else {
            return Ok(());
        };
        let segments = std::mem::take(&mut manifest.append_only_segments);
        if !segments.is_empty() {
            for segment in &segments {
                record_retired_append_only_segment(&mut manifest, segment);
            }
            manifest.generation += 1;
            self.publish(&manifest)?;
        }
        for dir in [self.append_only_segments_dir(), self.quarantine_dir()] {
            if !self.vfs.exists(&dir) {
                continue;
            }
            for entry in self.vfs.read_dir(&dir)? {
                if entry.is_file {
                    self.vfs.remove_file(&entry.path)?;
                }
            }
            self.vfs.sync_dir(&dir)?;
        }
        Ok(())
    }

    /// Qualify the marker-only layout for a read-only recovery copy. Segment,
    /// shared-fork and pending-operation recovery require separate handling.
    pub fn verify_marker_only_for_recovery(&self) -> io::Result<()> {
        if self.vfs.exists(&self.root.join(NEXT_MANIFEST_FILE)) {
            return Err(invalid_data("pending operational manifest"));
        }
        let manifest = self
            .load_current()?
            .ok_or_else(|| invalid_data("missing operational manifest"))?;
        if manifest.fork_origin.is_some() || !manifest.append_only_segments.is_empty() {
            return Err(invalid_data(
                "operational segments or forks require separate recovery",
            ));
        }
        for entry in manifest.collections.values() {
            if entry.state != CollectionState::Active || entry.source.is_some() {
                return Err(invalid_data("pending or shared operational collection"));
            }
            let mut components = Path::new(&entry.path).components();
            if !matches!(components.next(), Some(std::path::Component::Normal(_)))
                || components.next().is_some()
            {
                return Err(invalid_data("invalid operational collection path"));
            }
            let path = self.collections_dir().join(&entry.path);
            let mut file = self.vfs.open(&path, OpenMode::read_only())?;
            if file.read(&mut [0u8; 1])? != 0 {
                return Err(invalid_data(
                    "nonempty operational collection requires separate recovery",
                ));
            }
        }
        Ok(())
    }
}
