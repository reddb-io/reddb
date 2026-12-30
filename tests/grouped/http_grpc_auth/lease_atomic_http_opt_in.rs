use reddb::storage::backend::{AtomicHttpBackend, BackendError, HttpBackendConfig};

fn base_config() -> HttpBackendConfig {
    HttpBackendConfig::new("https://storage.example.com").with_prefix("databases/")
}

#[test]
fn try_new_rejects_config_without_conditional_writes() {
    let cfg = base_config();
    assert!(!cfg.conditional_writes);

    let err = AtomicHttpBackend::try_new(cfg).err().expect("");

    match err {
        BackendError::Config(msg) => assert!(msg.contains("conditional_writes")),
        other => panic!("{other:?}"),
    }
}

#[test]
fn try_new_rejects_explicit_false_opt_out() {
    let cfg = base_config()
        .with_conditional_writes(true)
        .with_conditional_writes(false);
    assert!(AtomicHttpBackend::try_new(cfg).is_err());
}

#[test]
fn try_new_succeeds_when_conditional_writes_enabled() {
    let cfg = base_config().with_conditional_writes(true);
    let backend = AtomicHttpBackend::try_new(cfg).expect("");
    let _ = backend.inner();
}
