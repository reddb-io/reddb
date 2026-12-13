use super::*;

impl<V: Vfs> OperationalManifest<V> {
    /// Verify ownership before copying the complete operational directory.
    /// Both historical JSON and journal generations use the same checks.
    pub fn verify_owned_for_copy(&self) -> io::Result<()> {
        invalid_data_if!(
            self.vfs.exists(&self.root.join(FORKS_DIR)),
            "store forks require separate compaction qualification"
        );
        let manifest = self
            .load_current()?
            .ok_or_else(|| invalid_data("missing operational manifest"))?;
        invalid_data_if!(
            manifest.fork_origin.is_some()
                || manifest
                    .collections
                    .values()
                    .any(|entry| entry.source.is_some()),
            "external operational owners require separate qualification"
        );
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
            invalid_data_if!(
                Path::new(path).is_absolute()
                    || !Path::new(path)
                        .components()
                        .all(|part| matches!(part, std::path::Component::Normal(_))),
                "operational path escapes its directory"
            );
        }
        Ok(())
    }

    /// Qualify the marker-only layout for a read-only recovery copy. Segment,
    /// shared-fork and pending-operation recovery require separate handling.
    pub fn verify_marker_only_for_recovery(&self) -> io::Result<()> {
        invalid_data_if!(
            self.vfs.exists(&self.root.join(NEXT_MANIFEST_FILE)),
            "pending operational manifest"
        );
        let manifest = self
            .load_current()?
            .ok_or_else(|| invalid_data("missing operational manifest"))?;
        invalid_data_if!(
            manifest.fork_origin.is_some() || !manifest.append_only_segments.is_empty(),
            "operational segments or forks require separate recovery"
        );
        for entry in manifest.collections.values() {
            invalid_data_if!(
                entry.state != CollectionState::Active || entry.source.is_some(),
                "pending or shared operational collection"
            );
            let mut components = Path::new(&entry.path).components();
            invalid_data_if!(
                !matches!(components.next(), Some(std::path::Component::Normal(_)))
                    || components.next().is_some(),
                "invalid operational collection path"
            );
            let path = self.collections_dir().join(&entry.path);
            let mut file = self.vfs.open(&path, OpenMode::read_only())?;
            invalid_data_if!(
                file.read(&mut [0u8; 1])? != 0,
                "nonempty operational collection requires separate recovery"
            );
        }
        Ok(())
    }
}
