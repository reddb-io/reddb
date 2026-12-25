"""Only for a check: the program says who asks for a save that copies a whole table, and what the memory check compared."""
R = "crates/reddb-server/src/"


def change(path, old, new):
    t = open(R + path, encoding="utf-8").read()
    assert t.count(old) == 1, (path, t.count(old))
    open(R + path, "w", encoding="utf-8").write(t.replace(old, new))


change("storage/unified/store/impl_pages.rs", '''                    reason,
                    "checkpoint republishes a whole collection"
                );
''', '''                    reason,
                    "checkpoint republishes a whole collection"
                );
                eprintln!("TRACE thread {:?}", std::thread::current().name());
                for line in std::backtrace::Backtrace::force_capture().to_string().lines() {
                    if line.contains("reddb") && !line.contains(" at ") {
                        eprintln!("TRACE {}", line.trim());
                    }
                }
''')
change("runtime/allocator_pressure.rs", '''        let before_pool_bytes = segment_used.saturating_add(index_used);
        match level {
''', '''        eprintln!(
            "TRACE level {level:?}: rows {} of share {} target {}, index {} target {}, all {} of {}, outside {external:?}",
            segment_used >> 20, segment_share >> 20, segment_target >> 20, index_used >> 20,
            index_target >> 20, total_used >> 20, total_budget >> 20
        );
        let before_pool_bytes = segment_used.saturating_add(index_used);
        match level {
''')
print("trace added")
