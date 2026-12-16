use std::process::Command;

/// A process-wide series limit also affects unrelated remote writes. Only the
/// child running this exact test may inherit the override.
pub fn with_metrics_budget(limit: &str, check: fn()) {
    const KEY: &str = "REDDB_METRICS_MAX_SERIES_PER_METRIC";
    if std::env::var(KEY).as_deref() == Ok(limit) {
        check();
        return;
    }
    let thread = std::thread::current();
    let name = thread.name().expect("named test thread");
    let output = Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", name, "--nocapture"])
        .env(KEY, limit)
        .output()
        .expect("run isolated metrics test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{name} with {KEY}={limit} failed: {stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
