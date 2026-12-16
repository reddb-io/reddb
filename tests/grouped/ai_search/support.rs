use std::sync::{Mutex, OnceLock};

#[path = "../../support/mod.rs"]
mod root_support;

pub(crate) use root_support::{mock_ai_provider, persistent_test_runtime, PersistentRuntime};

pub(crate) fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

pub(crate) fn backend_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

type MockProvider = fn() -> (String, std::thread::JoinHandle<()>);

/// Configure the provider before the runtime or any of its workers start.
/// A failed request cannot change the environment or poison a sibling's lock.
pub(crate) fn with_provider_process(mock: Option<MockProvider>, check: fn()) {
    const CHILD: &str = "REDDB_PROVIDER_TEST_CHILD";
    let thread = std::thread::current();
    let name = thread.name().expect("named test thread");
    if std::env::var(CHILD).as_deref() == Ok(name) {
        check();
        return;
    }

    let mut child = std::process::Command::new(std::env::current_exe().expect("test executable"));
    child
        .args(["--exact", name])
        .env(CHILD, name)
        .env_remove("REDDB_AI_PROVIDER")
        .env_remove("REDDB_OPENAI_API_KEY")
        .env_remove("OPENAI_API_KEY")
        .env_remove("REDDB_OPENAI_API_BASE")
        .env_remove("REDDB_OPENAI_EMBEDDING_MODEL")
        .env_remove("REDDB_OPENAI_PROMPT_MODEL");
    let provider = mock.map(|start| {
        let (base, handle) = start();
        child
            .env("REDDB_AI_PROVIDER", "openai")
            .env("REDDB_OPENAI_API_BASE", base)
            .env("REDDB_OPENAI_API_KEY", "test-key")
            .env("REDDB_OPENAI_EMBEDDING_MODEL", "text-embedding-3-small")
            .env("REDDB_OPENAI_PROMPT_MODEL", "gpt-4.1-mini");
        handle
    });
    let output = child.output().expect("run isolated provider test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{name}: {stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    if let Some(handle) = provider {
        handle
            .join()
            .expect("mock provider must serve every request");
    }
}
