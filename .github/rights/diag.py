"""Print why a pass of slices keeps its references, and why a save begins by itself."""
S = "crates/reddb-server/src/storage/unified/store/"
def edit(name, pairs):
    s = open(S + name, newline="").read()
    for old, new in pairs:
        assert s.count(old) == 1, (s.count(old), old)
        s = s.replace(old, new)
    open(S + name, "w", newline="").write(s)
edit("checkpoint_slices.rs", [
    ("        if changed < SLICED_FROM_ROWS || self.delta_not_ready(name, manager, &rows).is_some() {",
     '        eprintln!("DIAG list {name}: {} rows, {changed} up to the last of the base, not ready {:?}, open {}", rows.len(), self.delta_not_ready(name, manager, &rows), previous_deferred.len());\n'
     "        if changed < SLICED_FROM_ROWS || self.delta_not_ready(name, manager, &rows).is_some() {"),
    ("        if !self.record_sliced_delta(name, manager, &delta, deferred) {\n            return Ok(None);",
     '        eprintln!("DIAG pass written: {} rows, {} kept, {} changed", delta.rows.len(), kept.len(), changed.rows.len());\n'
     '        if !self.record_sliced_delta(name, manager, &delta, deferred) {\n            eprintln!("DIAG the version is another one");\n            return Ok(None);'),
    ("            let Some(newer) = manager.checkpoint_mutations_since(&changed.revisions) else {\n                return;\n            };\n            changed.rows.extend(newer);\n            changed.revisions = manager.checkpoint_revisions();\n            self.forget_row_references(",
     '            let Some(newer) = manager.checkpoint_mutations_since(&changed.revisions) else {\n                eprintln!("DIAG the journal does not reach back");\n                return;\n            };\n            changed.rows.extend(newer);\n            changed.revisions = manager.checkpoint_revisions();\n'
     '            #[cfg(test)]\n            eprintln!("DIAG forget {} rows, {} of them changed, references {}", rows.len(), rows.iter().filter(|id| changed.rows.contains(id)).count(), self.row_references_for_test());\n'
     "            self.forget_row_references("),
    ('"a reader ends the slices of a delta");', '"a reader ends the slices of a delta");\n                    eprintln!("DIAG a reader ends the slices at {next}");'),
    ('reason, "the slices of a delta end early");', 'reason, "the slices of a delta end early");\n                    eprintln!("DIAG the slices end early at {next}: {reason}");'),
])
edit("checkpoint_delta.rs", [
    ("        self.log_checkpoint_wal_bytes\n            .store(wal_bytes, Ordering::Relaxed);",
     '        eprintln!("DIAG a save because of the log: {wal_bytes} bytes, limit {}", self.reader_deferral_wal_bytes_max() / 2);\n        self.log_checkpoint_wal_bytes\n            .store(wal_bytes, Ordering::Relaxed);'),
    ("            if pending_rows < due {\n                return None;\n            }\n            if !manager.backing_is_free() {",
     '            if pending_rows < due {\n                return None;\n            }\n            eprintln!("DIAG {name} is due: known {known_rows:?}, unknown_is_due {unknown_is_due}, {mutations} mutations, {wal_bytes} bytes of log");\n            if !manager.backing_is_free() {'),
])
