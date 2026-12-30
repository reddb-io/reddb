use reddb::storage::backend::{AtomicHttpBackend, BackendError, HttpBackendConfig};

fn base_config() -> HttpBackendConfig {
    HttpBackendConfig::new("https://storage.example.com").with_prefix("databases/")
}

#[test]
fn try_new_rejects_config_without_conditional_writes() {
    let cfg = base_config();
    assert!(
        !cfg.conditional_writes,
        "default config must have conditional_writes=false"
    );

    let err = AtomicHttpBackend::try_new(cfg)
        .err()
        .expect("try_new must fail when conditional_writes is false");

    match err {
        BackendError::Config(msg) => assert!(
            msg.contains("conditional_writes"),
            "error must mention the missing opt-in: got {msg:?}"
        ),
        other => panic!("expected BackendError::Config, got {other:?}"),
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
    let backend =
        AtomicHttpBackend::try_new(cfg).expect("try_new must succeed once the operator opts in");
    let _ = backend.inner();
}
