"""why.py: print for every save whether it could release the writers before the catalog, and what refused it."""
def edit(path, pairs):
    s = open(path, newline="").read().replace("\r\n", "\n")
    for old, new in pairs:
        assert s.count(old) == 1, (path, s.count(old), old)
        s = s.replace(old, new)
    open(path, "w", newline="").write(s)


edit("crates/reddb-server/src/storage/unified/store/impl_pages.rs", [(
    "        let release = release.filter(|_| {\n",
    '''        let asked = release.is_some();
        let open: Vec<usize> = checkpoint_versions
            .values()
            .filter(|version| version.has_unprojected_rows)
            .map(|version| version.deferred_rows.as_ref().map_or(usize::MAX, |rows| rows.len()))
            .collect();
        let replaced_tables = replaced.len();
        let (deferred_tables, whole_log) = (deferred_for_readers.len(), truncate_wal && checkpoint.is_some());
        let release = release.filter(|_| {
'''), (
    '        let timing = CheckpointPhase::start("publish", "");\n        let mut unpublished = Some(',
    '''        tracing::info!(
            asked,
            released = release.is_some(),
            whole_log,
            deferred_tables,
            open_tables = open.len(),
            open_rows_max = open.iter().copied().max().unwrap_or(0),
            replaced_tables,
            "WHY early release"
        );
        let timing = CheckpointPhase::start("publish", "");
        let mut unpublished = Some(''')])
edit("crates/reddb-server/src/runtime/impl_catalog_accessors.rs", [(
    '        let started = std::time::Instant::now();\n        if !is_volume_delta {\n            checkpoint_phase(started, "seal_hypertable_chunks");\n',
    '''        let started = std::time::Instant::now();
        tracing::info!(
            is_volume_delta,
            owned = self.inner.db.snapshot().store().vault_publication_lock.is_owned_by_current_thread(),
            thread = std::thread::current().name().unwrap_or("?"),
            "WHY save begins"
        );
        if !is_volume_delta {
            checkpoint_phase(started, "seal_hypertable_chunks");
''')])
print("reasons are printed")
