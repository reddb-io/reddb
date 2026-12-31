pub mod answer_cache_key;
pub mod ask_planner;
pub mod ask_response_envelope;
pub mod ask_rql_planner;
pub mod audit_record_builder;
pub mod batch_client;
pub mod cdc_enrichment;
pub mod citation_parser;
pub mod cost_guard;
pub mod dedup_cache;
pub mod determinism_decider;
pub mod explain_plan_builder;
pub mod grpc_ask_message;
pub mod local_embedding;
pub mod mcp_ask_tool;
pub mod metrics;
pub mod moderation;
pub mod ner;
#[cfg(not(target_family = "wasm"))]
pub mod pg_wire_ask_row_encoder;
pub mod prompt_assembler;
pub mod prompt_template;
pub mod provider_capabilities;
pub mod provider_failover;
pub mod provider_gate;
pub mod rrf_fuser;
pub mod sources_fingerprint;
pub mod sse_frame_encoder;
pub mod strict_validator;
pub mod text_chunker;
pub mod transport;
pub mod urn_codec;
pub mod vision;

#[cfg(target_os = "wasi")]
pub(super) fn block_on_provider<F: std::future::Future>(future: F) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    match future.as_mut().poll(&mut context) {
        std::task::Poll::Ready(value) => Some(value),
        std::task::Poll::Pending => None,
    }
}

#[cfg(not(target_os = "wasi"))]
pub(super) fn block_on_provider<F: std::future::Future>(future: F) -> Option<F::Output> {
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    {
        let handle = tokio::runtime::Handle::try_current().ok()?;
        if matches!(
            handle.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        ) {
            return Some(tokio::task::block_in_place(|| handle.block_on(future)));
        }
    }
    drop(future);
    None
}

pub(crate) fn block_on_ai<F, T>(future: F) -> crate::RedDBResult<T>
where
    F: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        if matches!(
            handle.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        ) {
            return Ok(tokio::task::block_in_place(|| handle.block_on(future)));
        }
        return std::thread::Builder::new()
            .name("reddb-ai-blocking".to_string())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|err| crate::err!(Query, "failed to start AI runtime: {err}"))?;
                Ok(runtime.block_on(future))
            })
            .map_err(|err| crate::err!(Query, "failed to spawn AI runtime thread: {err}"))?
            .join()
            .map_err(|_| crate::RedDBError::query("AI runtime thread panicked"))?;
    }
    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(crate::RedDBError::query(
            "cannot block an active single-threaded AI runtime",
        ));
    }
    let mut builder = tokio::runtime::Builder::new_current_thread();
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    builder.enable_all();
    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
    builder.enable_time();
    let runtime = builder
        .build()
        .map_err(|err| crate::err!(Query, "failed to start AI runtime: {err}"))?;
    Ok(runtime.block_on(future))
}
