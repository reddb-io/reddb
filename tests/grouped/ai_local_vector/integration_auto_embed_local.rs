use std::sync::{Arc, Mutex};

use reddb::application::ExecuteQueryInput;
use reddb::runtime::ai::cdc_enrichment::{CdcEnrichmentConsumer, EnrichmentConfig};
use reddb::runtime::ai::local_embedding::{
    clear_local_embedding_backend_for_tests, install_local_embedding_backend,
    LocalEmbeddingBackend, LocalEmbeddingRequest,
};
use reddb::{RedDBError, RedDBResult, RedDBRuntime};
use reddb_types::Value;

use super::support::backend_lock;

fn rt() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("in-memory runtime")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> reddb::runtime::RuntimeQueryResult {
    rt.execute(ExecuteQueryInput {
        query: sql.to_string(),
    })
    .unwrap_or_else(|err| panic!("query should succeed: {sql}\nerror: {err:?}"))
}

fn exec_err(rt: &RedDBRuntime, sql: &str) -> RedDBError {
    rt.execute(ExecuteQueryInput {
        query: sql.to_string(),
    })
    .err()
    .unwrap_or_else(|| panic!("query should fail: {sql}"))
}

fn register_installed_local_model(rt: &RedDBRuntime, name: &str, dimensions: u32) {
    let key = format!("ai.models.{name}");
    let payload = format!(
        r#"{{"name":"{name}","provider":"local","source":"sentence-transformers/all-MiniLM-L6-v2","task":"embedding","revision":"main","engine":"candle","dimensions":{dimensions},"status":"installed","pull_policy":"if_missing"}}"#
    );
    rt.db()
        .store()
        .try_set_config_tree(&key, &reddb::json::Value::String(payload))
        .expect("register model entry");
}

struct FixedBackend {
    vector: Vec<f32>,
    calls: Arc<Mutex<Vec<Vec<String>>>>,
}

impl LocalEmbeddingBackend for FixedBackend {
    fn embed(&self, request: &LocalEmbeddingRequest) -> RedDBResult<Vec<Vec<f32>>> {
        self.calls.lock().unwrap().push(request.inputs.clone());
        Ok(request.inputs.iter().map(|_| self.vector.clone()).collect())
    }
}

struct FailingBackend {
    fail_remaining: Arc<Mutex<u32>>,
    vector: Vec<f32>,
}

impl LocalEmbeddingBackend for FailingBackend {
    fn embed(&self, request: &LocalEmbeddingRequest) -> RedDBResult<Vec<Vec<f32>>> {
        let mut remaining = self.fail_remaining.lock().unwrap();
        if *remaining > 0 {
            *remaining -= 1;
            return Err(RedDBError::Query(
                "mock embedding provider is down".to_string(),
            ));
        }
        Ok(request.inputs.iter().map(|_| self.vector.clone()).collect())
    }
}

fn search_hits(rt: &RedDBRuntime, sql: &str) -> usize {
    rt.execute(ExecuteQueryInput {
        query: sql.to_string(),
    })
    .map(|result| result.result.records.len())
    .unwrap_or(0)
}

fn create_docs_with_embed_policy(rt: &RedDBRuntime) {
    exec(
        rt,
        "CREATE TABLE docs (id INT, body TEXT) WITH ( \
           EMBED (fields = ('body'), provider = 'local', model = 'mini') \
         )",
    );
}

#[test]
fn auto_embed_insert_with_local_provider_persists_backend_vectors() {
    let _bg = backend_lock().lock().unwrap_or_else(|p| p.into_inner());
    let calls = Arc::new(Mutex::new(Vec::new()));
    install_local_embedding_backend(Arc::new(FixedBackend {
        vector: vec![1.0, 0.0],
        calls: Arc::clone(&calls),
    }));

    let rt = rt();
    register_installed_local_model(&rt, "mini", 2);

    exec(
        &rt,
        "INSERT INTO docs (id, body) VALUES (1, 'alpha') \
         WITH AUTO EMBED (body) USING local MODEL 'mini'",
    );

    let observed = calls.lock().unwrap().clone();
    assert_eq!(observed.len(), 1, "expected one batched local call");
    assert_eq!(observed[0], vec!["alpha".to_string()]);

    let result = exec(&rt, "VECTOR SEARCH docs SIMILAR TO [1.0, 0.0] LIMIT 5");
    assert_eq!(
        result.result.records.len(),
        1,
        "auto-embedded vector should be searchable"
    );

    clear_local_embedding_backend_for_tests();
}

#[test]
fn auto_embed_insert_with_local_provider_fails_before_writing_when_model_missing() {
    let _bg = backend_lock().lock().unwrap_or_else(|p| p.into_inner());
    install_local_embedding_backend(Arc::new(FixedBackend {
        vector: vec![1.0, 0.0],
        calls: Arc::new(Mutex::new(Vec::new())),
    }));

    let rt = rt();

    let err = exec_err(
        &rt,
        "INSERT INTO docs (id, body) VALUES (1, 'x') \
         WITH AUTO EMBED (body) USING local MODEL 'nope'",
    );
    let message = format!("{err:?}");
    assert!(
        matches!(err, RedDBError::NotFound(_)),
        "expected NotFound, got: {message}"
    );
    assert!(
        message.contains("nope") && message.contains("not registered"),
        "error should name missing model and mention registration: {message}"
    );

    let select_err = exec_err(&rt, "SELECT * FROM docs");
    assert!(
        matches!(select_err, RedDBError::NotFound(_)),
        "no rows must be written when local pre-flight fails: {select_err:?}"
    );

    clear_local_embedding_backend_for_tests();
}

#[test]
fn auto_embed_insert_with_local_provider_fails_on_backend_dimension_mismatch() {
    let _bg = backend_lock().lock().unwrap_or_else(|p| p.into_inner());
    install_local_embedding_backend(Arc::new(FixedBackend {
        vector: vec![1.0, 0.0, 0.0, 0.0],
        calls: Arc::new(Mutex::new(Vec::new())),
    }));

    let rt = rt();
    register_installed_local_model(&rt, "narrow", 2);

    let err = exec_err(
        &rt,
        "INSERT INTO docs (id, body) VALUES (1, 'x') \
         WITH AUTO EMBED (body) USING local MODEL 'narrow'",
    );
    let message = format!("{err:?}");
    assert!(
        matches!(err, RedDBError::Query(_)),
        "expected Query error, got: {message}"
    );
    assert!(
        message.contains("registered with dimensions=2"),
        "error should call out the dimension contract: {message}"
    );

    clear_local_embedding_backend_for_tests();
}

#[test]
fn auto_embed_insert_with_local_provider_requires_model_clause() {
    let _bg = backend_lock().lock().unwrap_or_else(|p| p.into_inner());
    install_local_embedding_backend(Arc::new(FixedBackend {
        vector: vec![1.0, 0.0],
        calls: Arc::new(Mutex::new(Vec::new())),
    }));

    let rt = rt();
    let err = exec_err(
        &rt,
        "INSERT INTO docs (id, body) VALUES (1, 'x') \
         WITH AUTO EMBED (body) USING local",
    );
    let message = format!("{err:?}");
    assert!(
        matches!(err, RedDBError::Query(_)),
        "expected Query error, got: {message}"
    );
    assert!(
        message.contains("MODEL") && message.contains("local"),
        "error should explain the local provider needs MODEL '<name>': {message}"
    );

    let select_err = exec_err(&rt, "SELECT * FROM docs");
    assert!(
        matches!(select_err, RedDBError::NotFound(_)),
        "no rows must be written when MODEL clause is missing: {select_err:?}"
    );

    clear_local_embedding_backend_for_tests();
}

#[test]
fn auto_embed_over_cdc_attaches_after_commit_and_excludes_pending() {
    let _bg = backend_lock().lock().unwrap_or_else(|p| p.into_inner());
    install_local_embedding_backend(Arc::new(FixedBackend {
        vector: vec![1.0, 0.0],
        calls: Arc::new(Mutex::new(Vec::new())),
    }));

    let rt = rt();
    register_installed_local_model(&rt, "mini", 2);
    create_docs_with_embed_policy(&rt);

    exec(&rt, "INSERT INTO docs (id, body) VALUES (1, 'alpha')");

    assert_eq!(
        search_hits(&rt, "VECTOR SEARCH docs SIMILAR TO [1.0, 0.0] LIMIT 5"),
        0,
        "row must be excluded from vector search while enrichment is pending"
    );

    let mut consumer = CdcEnrichmentConsumer::with_defaults();
    let stats = consumer.tick(&rt, 0).expect("enrichment tick");
    assert!(stats.ingested >= 1, "insert event should be ingested");
    assert_eq!(stats.attached, 1, "one vector should be attached");

    let result = exec(&rt, "VECTOR SEARCH docs SIMILAR TO [1.0, 0.0] LIMIT 5");
    assert_eq!(
        result.result.records.len(),
        1,
        "row must be included in vector search once enrichment attaches"
    );

    clear_local_embedding_backend_for_tests();
}

#[test]
fn auto_embed_over_cdc_revectorizes_on_update() {
    let _bg = backend_lock().lock().unwrap_or_else(|p| p.into_inner());
    let calls = Arc::new(Mutex::new(Vec::new()));
    install_local_embedding_backend(Arc::new(FixedBackend {
        vector: vec![1.0, 0.0],
        calls: Arc::clone(&calls),
    }));

    let rt = rt();
    register_installed_local_model(&rt, "mini", 2);
    create_docs_with_embed_policy(&rt);

    exec(&rt, "INSERT INTO docs (id, body) VALUES (1, 'alpha')");
    let mut consumer = CdcEnrichmentConsumer::with_defaults();
    consumer.tick(&rt, 0).expect("initial enrichment tick");
    let calls_after_insert = calls.lock().unwrap().len();
    assert!(calls_after_insert >= 1, "insert should embed the row");

    exec(&rt, "UPDATE docs SET body = 'beta' WHERE id = 1");
    let stats = consumer.tick(&rt, 1).expect("update enrichment tick");
    assert!(
        stats.attached >= 1,
        "update to an embedded field should re-vectorise: {stats:?}"
    );
    let observed: Vec<Vec<String>> = calls.lock().unwrap().clone();
    assert!(
        observed
            .iter()
            .any(|inputs| inputs == &vec!["beta".to_string()]),
        "the updated field text must be re-embedded: {observed:?}"
    );

    clear_local_embedding_backend_for_tests();
}

#[test]
fn auto_embed_over_cdc_retries_then_dead_letters_then_redrives() {
    let _bg = backend_lock().lock().unwrap_or_else(|p| p.into_inner());
    install_local_embedding_backend(Arc::new(FailingBackend {
        fail_remaining: Arc::new(Mutex::new(1_000)),
        vector: vec![1.0, 0.0],
    }));

    let rt = rt();
    register_installed_local_model(&rt, "mini", 2);
    create_docs_with_embed_policy(&rt);

    exec(&rt, "INSERT INTO docs (id, body) VALUES (1, 'alpha')");

    let mut consumer = CdcEnrichmentConsumer::new(EnrichmentConfig {
        max_attempts: 3,
        base_backoff_ms: 10,
        poll_max: 1024,
    });

    let s1 = consumer.tick(&rt, 0).expect("tick 1");
    assert_eq!(s1.retried, 1, "first failure retries: {s1:?}");
    assert_eq!(consumer.pending_len(), 1, "row stays pending after retry");
    assert!(consumer.dead_letters().is_empty());

    let s_early = consumer.tick(&rt, 5).expect("early tick");
    assert_eq!(
        s_early,
        Default::default(),
        "backoff must defer the retry: {s_early:?}"
    );
    assert_eq!(consumer.pending_len(), 1);

    let s2 = consumer.tick(&rt, 10).expect("tick 2");
    assert_eq!(s2.retried, 1, "second failure retries: {s2:?}");

    let s3 = consumer.tick(&rt, 30).expect("tick 3");
    assert_eq!(s3.dead_lettered, 1, "third failure dead-letters: {s3:?}");
    assert_eq!(
        consumer.pending_len(),
        0,
        "dead-lettered work leaves pending"
    );
    assert_eq!(consumer.dead_letters().len(), 1);
    assert_eq!(consumer.dead_letters()[0].collection, "docs");
    assert_eq!(consumer.dead_letters()[0].attempts, 3);
    assert_eq!(
        search_hits(&rt, "VECTOR SEARCH docs SIMILAR TO [1.0, 0.0] LIMIT 5"),
        0,
        "a dead-lettered row never enters vector search"
    );

    install_local_embedding_backend(Arc::new(FixedBackend {
        vector: vec![1.0, 0.0],
        calls: Arc::new(Mutex::new(Vec::new())),
    }));
    let redriven = consumer.redrive();
    assert_eq!(redriven, 1, "re-drive returns the dead-letter to pending");
    assert!(consumer.dead_letters().is_empty());
    assert_eq!(consumer.pending_len(), 1);

    let s4 = consumer.tick(&rt, 40).expect("tick after redrive");
    assert_eq!(
        s4.attached, 1,
        "healthy provider completes the work: {s4:?}"
    );
    assert_eq!(
        search_hits(&rt, "VECTOR SEARCH docs SIMILAR TO [1.0, 0.0] LIMIT 5"),
        1,
        "re-driven row is searchable once enriched"
    );

    clear_local_embedding_backend_for_tests();
}

#[test]
fn auto_embed_uses_only_inserted_rows_and_skips_conflicts() {
    let _bg = backend_lock().lock().unwrap_or_else(|p| p.into_inner());
    let calls = Arc::new(Mutex::new(Vec::new()));
    install_local_embedding_backend(Arc::new(FixedBackend {
        vector: vec![1.0, 0.0],
        calls: Arc::clone(&calls),
    }));
    let rt = rt();
    register_installed_local_model(&rt, "mini", 2);
    exec(&rt, "INSERT INTO docs (id,body) VALUES (1,'existing')");
    exec(&rt, "INSERT INTO docs (id,body) VALUES (2,'alpha'),(3,'beta') WITH AUTO EMBED (body) USING local MODEL 'mini'");
    exec(
        &rt,
        "CREATE TABLE skipped_docs (id INT PRIMARY KEY, body TEXT)",
    );
    exec(
        &rt,
        "INSERT INTO skipped_docs (id,body) VALUES (1,'existing')",
    );
    exec(&rt, "INSERT INTO skipped_docs (id,body) VALUES (1,'skipped') WITH AUTO EMBED (body) USING local MODEL 'mini' ON CONFLICT DO NOTHING");
    assert_eq!(
        *calls.lock().expect("calls"),
        vec![vec!["alpha".to_string(), "beta".to_string()]]
    );
    let result = exec(&rt, "VECTOR SEARCH docs SIMILAR TO [1.0,0.0] LIMIT 5");
    assert_eq!(result.result.records.len(), 2);
    clear_local_embedding_backend_for_tests();
}
