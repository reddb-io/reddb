import sys
S = sys.argv[1] + "/crates/reddb-server/src/"


def once(path, old, new, count=1):
    text = open(S + path).read()
    assert text.count(old) == count, (path, text.count(old), old[:80])
    open(S + path, "w").write(text.replace(old, new))


once("storage/unified/store/commit.rs", "    pub(super) fn next_page_ownership_epoch(&self", """    pub(super) fn page_journal_bytes(&self) -> u64 {
        self.ownership_bytes.load(Ordering::Relaxed)
    }

    pub(super) fn next_page_ownership_epoch(&self""")
once("storage/unified/store/impl_pages.rs", "        let held = std::time::Instant::now();\n        let mut lap = held;\n", """        let held = std::time::Instant::now();
        let journal_before = self.commit.as_ref().map_or(0, |c| c.page_journal_bytes());
        let mut lap = held;
""")
once("storage/unified/store/impl_pages.rs", "        let held_ms = held.elapsed().as_millis() as u64;\n        self.volume_deltas.record_checkpoint_phases(", """        let held_ms = held.elapsed().as_millis() as u64;
        let journal_kb =
            (self.commit.as_ref().map_or(0, |c| c.page_journal_bytes()) - journal_before) / 1024;
        self.volume_deltas.record_checkpoint_phases(""")
once("storage/unified/store/impl_pages.rs", "                held_ms,\n                wal_sync_ms,\n", "                held_ms,\n                journal_kb,\n                wal_sync_ms,\n", 2)
once("runtime/impl_catalog_accessors.rs", """        checkpoint_phase(started, "complete");
        Ok(())""", """        checkpoint_phase(started, "complete");
        tracing::info!(whole_ms = started.elapsed().as_millis() as u64, "a whole save");
        Ok(())""")
