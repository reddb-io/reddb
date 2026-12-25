"""Print who cuts the log, and each change of the memory level."""
import sys

root = "crates/reddb-server/src/"


def edit(path, old, new):
    text = open(root + path, newline="").read().replace("\r\n", "\n")
    assert text.count(old) == 1, (path, text.count(old))
    open(root + path, "w", newline="").write(text.replace(old, new))


edit(
    "storage/unified/store/commit.rs",
    """        self.check_write_error()?;
        // Exclusive epoch write locks in strict ascending lane order `0..K`.
""",
    """        self.check_write_error()?;
        let trace = std::backtrace::Backtrace::force_capture().to_string();
        let calls: Vec<&str> = trace
            .lines()
            .map(str::trim)
            .filter(|line| line.contains("reddb_server::"))
            .filter_map(|line| line.rsplit("reddb_server::").next())
            .take(14)
            .collect();
        eprintln!(
            "LOG cut on {:?} at {}: {}",
            std::thread::current().name(),
            self.wal_len(),
            calls.join(" < ")
        );
        // Exclusive epoch write locks in strict ascending lane order `0..K`.
""",
)
edit(
    "storage/memory_pools.rs",
    """        assert!((1..=4).contains(&quarters));
""",
    """        assert!((1..=4).contains(&quarters));
        eprintln!(
            "LOG level {quarters} on {:?}",
            std::thread::current().name()
        );
""",
)
